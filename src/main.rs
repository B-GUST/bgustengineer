use polars::prelude::*;
use anyhow::{Result, anyhow};
use rdkafka::consumer::{Consumer as KafkaConsumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;
use std::time::Duration;
use tokenizers::Tokenizer;
use serde::{Serialize, Deserialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;

/// Per-tenant ETL tuning rules resolved from SurrealDB (`project_rules`).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ProjectRules {
    /// Owning tenant/project this rule set applies to.
    pub project_id: String,
    /// Lines shorter than this (in bytes) are dropped during cleaning.
    pub min_line_length: usize,
    /// Substrings (case-insensitive) whose lines are dropped.
    pub exclude_terms: Vec<String>,
    /// Tokenizer model name used to tokenize the cleaned text.
    pub tokenizer_model: String,
}

/// Shared, async-safe cache of loaded tokenizers keyed by model name.
type TokenizerCache = Arc<Mutex<HashMap<String, Tokenizer>>>;

/// Service entry point: connects to SurrealDB and Redpanda, then loops
/// consuming `crawl_results` and forwarding processed training tasks.
#[tokio::main]
async fn main() -> Result<()> {
    println!("🏛️ BGUST Engineer - Dynamic Multi-Tenant ETL Service Starting...");

    // 0. Externalized configuration (no hardcoded credentials or endpoints)
    let surrealdb_endpoint = std::env::var("SURREALDB_ENDPOINT")
        .unwrap_or_else(|_| "127.0.0.1:8001".to_string());
    let surrealdb_user = std::env::var("SURREALDB_USER")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("SURREALDB_USER is not set or empty"))?;
    let surrealdb_pass = std::env::var("SURREALDB_PASS")
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| anyhow!("SURREALDB_PASS is not set or empty"))?;
    let surrealdb_ns = std::env::var("SURREALDB_NAMESPACE")
        .unwrap_or_else(|_| "bgust".to_string());
    let surrealdb_db = std::env::var("SURREALDB_DATABASE")
        .unwrap_or_else(|_| "ecosystem".to_string());
    let redpanda_endpoint = std::env::var("REDPANDA_ENDPOINT")
        .unwrap_or_else(|_| "localhost:9094".to_string());
    let engineer_group_id = std::env::var("ENGINEER_GROUP_ID")
        .unwrap_or_else(|_| "engineer_group".to_string());
    let tokenizer_path = std::env::var("TOKENIZER_PATH")
        .unwrap_or_else(|_| "models/SmolLM2/tokenizer.json".to_string());
    let output_dir = std::env::var("OUTPUT_DIR")
        .unwrap_or_else(|_| "downloads/processed".to_string());

    // 1. Connect to SurrealDB
    let db = Surreal::new::<surrealdb::engine::remote::http::Http>(surrealdb_endpoint.as_str()).await?;
    db.signin(surrealdb::opt::auth::Root {
        username: surrealdb_user,
        password: surrealdb_pass,
    }).await?;
    db.use_ns(surrealdb_ns.as_str()).use_db(surrealdb_db.as_str()).await?;
    println!("🏛️ Connected to SurrealDB.");

    // 2. Initialize Tokenizer Cache
    let cache: TokenizerCache = Arc::new(Mutex::new(HashMap::new()));

    // 3. Configure Redpanda Consumer and Producer
    let brokers: &str = &redpanda_endpoint;
    let group_id: &str = &engineer_group_id;
    let topics = &["crawl_results"];

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", group_id)
        .set("bootstrap.servers", brokers)
        .set("enable.auto.commit", "false")
        .create()?;

    consumer.subscribe(topics)?;

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("message.timeout.ms", "5000")
        .create()?;

    println!("Listening for crawl results on Redpanda...");

    loop {
        match consumer.recv().await {
            Err(e) => eprintln!("Kafka error: {}", e),
            Ok(m) => {
                if let Some(payload) = m.payload_view::<str>() {
                    match payload {
                        Ok(s) => {
                            println!("Received data for processing...");
                            match process_and_forward(s, &db, &cache, &producer, &tokenizer_path, &output_dir).await {
                                Ok(()) => {
                                    // Manual commit: only after successful processing
                                    if let Err(e) = consumer.commit_message(&m, rdkafka::consumer::CommitMode::Async) {
                                        eprintln!("Kafka commit error: {}", e);
                                    }
                                }
                                Err(e) => eprintln!("Error processing message: {:?}", e),
                            }
                        }
                        Err(e) => eprintln!("Error decoding payload: {}", e),
                    }
                }
            }
        }
    }
}

/// Validates a document id: 1-64 chars of [A-Za-z0-9_-] only (anti
/// path-traversal) before it is ever used on the filesystem.
fn validate_doc_id(id: &str) -> Result<()> {
    if !id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        Ok(())
    } else {
        Err(anyhow!(
            "Invalid document id: must be 1-64 chars of [A-Za-z0-9_-] (anti path-traversal)"
        ))
    }
}

/// Loads the project's rules from SurrealDB, falling back to seeded
/// defaults when no row exists for `project_id`.
async fn fetch_project_rules(db: &Surreal<Client>, project_id: &str) -> Result<ProjectRules> {
    let mut query_res = db.query("SELECT * FROM project_rules WHERE project_id = $project_id")
        .bind(("project_id", project_id.to_string()))
        .await?;

    let rows: Vec<serde_json::Value> = query_res.take(0)?;

    if let Some(val) = rows.into_iter().next() {
        if let Ok(rules) = serde_json::from_value::<ProjectRules>(val) {
            return Ok(rules);
        }
    }

    // Seed default project rules if not found
    let default_rules = ProjectRules {
        project_id: project_id.to_string(),
        min_line_length: 3,
        exclude_terms: vec!["accept cookies".to_string(), "cookie policy".to_string()],
        tokenizer_model: "HuggingFaceTB/SmolLM2-135M-Instruct".to_string(),
    };

    Ok(default_rules)
}

/// Returns the project tokenizer from the cache, loading it from
/// `tokenizer_path` off the async runtime on a cache miss.
async fn get_or_load_tokenizer(
    cache: &TokenizerCache,
    model_name: &str,
    tokenizer_path: &str,
) -> Result<Tokenizer> {
    if let Some(tok) = cache.lock().await.get(model_name) {
        return Ok(tok.clone());
    }

    println!("🏛️ [ETL] Tokenizer cache miss. Loading model tokenizer '{}'...", model_name);
    let load_path = tokenizer_path.to_string();

    // Load from disk off the async runtime, without holding the cache lock
    let tok = tokio::task::spawn_blocking(move || {
        Tokenizer::from_file(load_path.as_str())
            .map_err(|e| anyhow!("Error loading local tokenizer ({}): {}", load_path, e))
    })
    .await
    .map_err(|e| anyhow!("Tokenizer loading task failed: {}", e))??;

    cache.lock().await.insert(model_name.to_string(), tok.clone());
    Ok(tok)
}

/// Full ETL pipeline for one crawl payload: validate id, fetch rules,
/// clean text, tokenize, persist to Parquet and publish `training_tasks`.
async fn process_and_forward(
    payload: &str,
    db: &Surreal<Client>,
    cache: &TokenizerCache,
    producer: &FutureProducer,
    tokenizer_path: &str,
    output_dir: &str,
) -> Result<()> {
    // 1. Parse JSON payload
    let req: serde_json::Value = serde_json::from_str(payload)?;
    let id = req["id"].as_str().ok_or_else(|| anyhow!("Missing field 'id'"))?;
    let client_id = req["client_id"].as_str().unwrap_or("client_default");
    let project_id = req["project_id"].as_str().unwrap_or("project_default");
    let domain = req["domain"].as_str().unwrap_or("general");
    let url = req["url"].as_str().ok_or_else(|| anyhow!("Missing field 'url'"))?;
    let pointer = req["pointer"].as_str().ok_or_else(|| anyhow!("Missing field 'pointer'"))?;
    let sha256_hash = req["sha256"].as_str().ok_or_else(|| anyhow!("Missing field 'sha256'"))?;
    let content = req["content"].as_str().ok_or_else(|| anyhow!("Missing field 'content'"))?;

    // Anti path-traversal: reject unsafe document ids before any filesystem use
    validate_doc_id(id)?;

    println!("🏛️ [ETL] Processing doc id: {}, client: {}, project: {}, domain: {}", id, client_id, project_id, domain);

    // 2. Fetch project configuration rules
    let rules = fetch_project_rules(db, project_id).await?;

    // 3. Polars data cleaning using dynamic rules (off the Tokio runtime)
    let content_owned = content.to_string();
    let rules_owned = rules.clone();
    let cleaned_text = tokio::task::spawn_blocking(move || clean_text_with_polars(&content_owned, &rules_owned))
        .await
        .map_err(|e| anyhow!("Text cleaning task failed: {}", e))??;
    println!("🏛️ [ETL] Text cleaned. Raw size: {}, Cleaned size: {}", content.len(), cleaned_text.len());

    // 4. Tokenize using project-specific tokenizer (off the Tokio runtime)
    let tokenizer = get_or_load_tokenizer(cache, &rules.tokenizer_model, tokenizer_path).await?;
    let (tokens, token_count) = tokio::task::spawn_blocking(move || {
        let encoding = tokenizer.encode(cleaned_text, true)
            .map_err(|e| anyhow!("Tokenization error: {}", e))?;
        let ids = encoding.get_ids().to_vec();
        let count = ids.len();
        Ok::<(Vec<u32>, usize), anyhow::Error>((ids, count))
    })
    .await
    .map_err(|e| anyhow!("Tokenization task failed: {}", e))??;
    println!("🏛️ [ETL] Tokenization complete: {} tokens generated via model '{}'.", token_count, rules.tokenizer_model);

    // 5. Save tokenized output as binary Parquet including tenant metadata (off the Tokio runtime)
    let id_owned = id.to_string();
    let client_owned = client_id.to_string();
    let project_owned = project_id.to_string();
    let domain_owned = domain.to_string();
    let url_owned = url.to_string();
    let sha_owned = sha256_hash.to_string();
    let output_dir_owned = output_dir.to_string();
    let parquet_path = tokio::task::spawn_blocking(move || {
        save_to_parquet(
            &id_owned,
            &client_owned,
            &project_owned,
            &domain_owned,
            &url_owned,
            &sha_owned,
            &tokens,
            &output_dir_owned,
        )
    })
    .await
    .map_err(|e| anyhow!("Parquet save task failed: {}", e))??;
    println!("🏛️ [ETL] Dataset saved to Parquet: {}", parquet_path);

    // 6. Forward training task to Redpanda under "training_tasks"
    let task_payload = json!({
        "id": id,
        "client_id": client_id,
        "project_id": project_id,
        "domain": domain,
        "parquet_path": parquet_path,
        "sha256": sha256_hash,
        "url": url,
        "pointer": pointer
    });

    let payload_str = task_payload.to_string();
    let record = FutureRecord::to("training_tasks")
        .key(id)
        .payload(&payload_str);

    producer.send(record, Duration::from_secs(5))
        .await
        .map_err(|(e, _)| anyhow!("Failed to publish to training_tasks: {:?}", e))?;

    println!("📢 [ETL] Published training task to Redpanda for doc id: {}", id);

    Ok(())
}

/// Cleans raw text with Polars: trims, drops short/empty lines and any
/// line containing an excluded term (case-insensitive).
fn clean_text_with_polars(content: &str, rules: &ProjectRules) -> Result<String> {
    let lines: Vec<&str> = content.lines()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();

    if lines.is_empty() {
        return Ok(String::new());
    }

    let s = Series::new("line".into(), lines);
    let df = DataFrame::new(vec![s])?;

    // Filter using LazyFrame: keep lines with length > min_line_length
    let lf = df.lazy()
        .filter(
            col("line").str().len_bytes().gt(lit(rules.min_line_length as u32))
        );

    let cleaned_df = lf.collect()?;
    let line_series = cleaned_df.column("line")?;

    let cleaned_lines: Vec<String> = line_series
        .str()?
        .into_iter()
        .flatten()
        .map(|s| s.to_string())
        .filter(|s| {
            let lower = s.to_lowercase();
            !rules.exclude_terms.iter().any(|term| lower.contains(&term.to_lowercase()))
        })
        .collect();

    Ok(cleaned_lines.join("\n"))
}

/// Writes the tokenized document to `{output_dir}/{id}.parquet` with
/// tenant metadata columns and returns the written path.
fn save_to_parquet(
    id: &str,
    client_id: &str,
    project_id: &str,
    domain: &str,
    url: &str,
    sha256: &str,
    tokens: &[u32],
    output_dir: &str,
) -> Result<String> {
    // Anti path-traversal: sanitize before any filesystem use
    validate_doc_id(id)?;

    std::fs::create_dir_all(output_dir)?;
    let out_path = std::path::PathBuf::from(output_dir).join(format!("{}.parquet", id));

    let s_id = Series::new("id".into(), &[id]);
    let s_client = Series::new("client_id".into(), &[client_id]);
    let s_project = Series::new("project_id".into(), &[project_id]);
    let s_domain = Series::new("domain".into(), &[domain]);
    let s_url = Series::new("url".into(), &[url]);
    let s_sha256 = Series::new("sha256".into(), &[sha256]);

    let s_tokens = Series::new("tokens".into(), vec![Series::new("tokens".into(), tokens)]);

    let mut df = DataFrame::new(vec![
        s_id,
        s_client,
        s_project,
        s_domain,
        s_url,
        s_sha256,
        s_tokens
    ])?;

    let file = std::fs::File::create(&out_path)?;
    ParquetWriter::new(file).finish(&mut df)?;

    Ok(out_path.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_doc_id_accepts_valid_ids() {
        assert!(validate_doc_id("doc-123_abc").is_ok());
        let id_64 = "a".repeat(64);
        assert!(validate_doc_id(&id_64).is_ok());
    }

    #[test]
    fn test_validate_doc_id_rejects_invalid_ids() {
        assert!(validate_doc_id("").is_err());
        assert!(validate_doc_id("../etc/passwd").is_err());
        assert!(validate_doc_id("..").is_err());
        assert!(validate_doc_id("a/b").is_err());
        assert!(validate_doc_id("a\\b").is_err());
        assert!(validate_doc_id("id con espacio").is_err());
        let id_65 = "a".repeat(65);
        assert!(validate_doc_id(&id_65).is_err());
    }

    #[test]
    fn test_clean_text_with_polars_filters_by_min_line_length() {
        let rules = ProjectRules {
            project_id: "project_test".to_string(),
            min_line_length: 5,
            exclude_terms: vec![],
            tokenizer_model: "test-model".to_string(),
        };
        // "short" (5 bytes) and "ok" (2 bytes) are filtered out (strictly > 5 kept)
        let cleaned = clean_text_with_polars("short\nlong enough line\nok", &rules).unwrap();
        assert_eq!(cleaned, "long enough line");
    }

    #[test]
    fn test_clean_text_with_polars_excludes_terms() {
        let rules = ProjectRules {
            project_id: "project_test".to_string(),
            min_line_length: 0,
            exclude_terms: vec!["cookie policy".to_string()],
            tokenizer_model: "test-model".to_string(),
        };
        let cleaned = clean_text_with_polars(
            "welcome\nPlease read our COOKIE POLICY here\nkeep me",
            &rules,
        ).unwrap();
        assert_eq!(cleaned, "welcome\nkeep me");
    }
}
