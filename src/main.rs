use polars::prelude::*;
use anyhow::{Result, anyhow};
use rdkafka::consumer::{Consumer as KafkaConsumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;
use std::time::Duration;
use tokenizers::Tokenizer;
use hf_hub::api::sync::Api;
use serde::{Serialize, Deserialize};
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use surrealdb::engine::remote::http::Client;
use surrealdb::Surreal;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ProjectRules {
    pub project_id: String,
    pub min_line_length: usize,
    pub exclude_terms: Vec<String>,
    pub tokenizer_model: String,
}

type TokenizerCache = Arc<Mutex<HashMap<String, Tokenizer>>>;

#[tokio::main]
async fn main() -> Result<()> {
    println!("🏛️ BGUST Engineer - Dynamic Multi-Tenant ETL Service Starting...");
    
    // 1. Connect to SurrealDB
    let db = Surreal::new::<surrealdb::engine::remote::http::Http>("localhost:8000").await?;
    db.signin(surrealdb::opt::auth::Root {
        username: "root".into(),
        password: "root".into(),
    }).await?;
    db.use_ns("bgust").use_db("ecosystem").await?;
    println!("🏛️ Connected to SurrealDB.");

    // 2. Initialize Tokenizer Cache
    let cache: TokenizerCache = Arc::new(Mutex::new(HashMap::new()));

    // 3. Configure Redpanda Consumer and Producer
    let brokers = "localhost:9094";
    let group_id = "engineer_group";
    let topics = &["crawl_results"];

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", group_id)
        .set("bootstrap.servers", brokers)
        .set("enable.auto.commit", "true")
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
                            if let Err(e) = process_and_forward(s, &db, &cache, &producer).await {
                                eprintln!("Error processing message: {:?}", e);
                            }
                        }
                        Err(e) => eprintln!("Error decoding payload: {}", e),
                    }
                }
            }
        }
    }
}

async fn fetch_project_rules(db: &Surreal<Client>, project_id: &str) -> Result<ProjectRules> {
    let mut query_res = db.query("SELECT * FROM project_rules WHERE project_id = $project_id")
        .bind(("project_id", project_id))
        .await?;
    
    let rules_val: Option<serde_json::Value> = query_res.take(0)?;
    
    if let Some(val) = rules_val {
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

async fn get_or_load_tokenizer(
    cache: &TokenizerCache,
    model_name: &str,
) -> Result<Tokenizer> {
    let mut guard = cache.lock().await;
    if let Some(tok) = guard.get(model_name) {
        return Ok(tok.clone());
    }

    println!("🏛️ [ETL] Tokenizer cache miss. Loading model tokenizer '{}'...", model_name);
    let tok = if model_name == "HuggingFaceTB/SmolLM2-135M-Instruct" {
        let local_path = std::path::Path::new("models/nlp-core/tokenizer.json");
        if local_path.exists() {
            Tokenizer::from_file(local_path)
                .map_err(|e| anyhow!("Error loading local tokenizer: {}", e))?
        } else {
            let api = Api::new()?;
            let repo = api.model(model_name.to_string());
            let path = repo.get("tokenizer.json")?;
            Tokenizer::from_file(path).map_err(|e| anyhow!("Error loading fetched tokenizer: {}", e))?
        }
    } else {
        // Fetch any other Hugging Face tokenizer dynamically
        let api = Api::new()?;
        let repo = api.model(model_name.to_string());
        let path = repo.get("tokenizer.json")?;
        Tokenizer::from_file(path).map_err(|e| anyhow!("Error loading fetched tokenizer: {}", e))?
    };

    guard.insert(model_name.to_string(), tok.clone());
    Ok(tok)
}

async fn process_and_forward(
    payload: &str,
    db: &Surreal<Client>,
    cache: &TokenizerCache,
    producer: &FutureProducer,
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

    println!("🏛️ [ETL] Processing doc id: {}, client: {}, project: {}, domain: {}", id, client_id, project_id, domain);

    // 2. Fetch project configuration rules
    let rules = fetch_project_rules(db, project_id).await?;

    // 3. Polars data cleaning using dynamic rules
    let cleaned_text = clean_text_with_polars(content, &rules)?;
    println!("🏛️ [ETL] Text cleaned. Raw size: {}, Cleaned size: {}", content.len(), cleaned_text.len());

    // 4. Tokenize using project-specific tokenizer
    let tokenizer = get_or_load_tokenizer(cache, &rules.tokenizer_model).await?;
    let encoding = tokenizer.encode(cleaned_text.clone(), true)
        .map_err(|e| anyhow!("Tokenization error: {}", e))?;
    let tokens = encoding.get_ids();
    println!("🏛️ [ETL] Tokenization complete: {} tokens generated via model '{}'.", tokens.len(), rules.tokenizer_model);

    // 5. Save tokenized output as binary Parquet including tenant metadata
    let parquet_path = save_to_parquet(id, client_id, project_id, domain, url, sha256_hash, tokens)?;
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

fn save_to_parquet(
    id: &str,
    client_id: &str,
    project_id: &str,
    domain: &str,
    url: &str,
    sha256: &str,
    tokens: &[u32],
) -> Result<String> {
    std::fs::create_dir_all("downloads/processed")?;
    let out_path = format!("downloads/processed/{}.parquet", id);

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

    Ok(out_path)
}
