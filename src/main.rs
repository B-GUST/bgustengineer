use polars::prelude::*;
use anyhow::{Result, anyhow};
use rdkafka::consumer::{Consumer as KafkaConsumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;
use std::time::Duration;
use tokenizers::Tokenizer;
use hf_hub::api::sync::Api;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<()> {
    println!("🏛️ BGUST Engineer - Data Engineering & ETL Service Starting...");
    
    // 1. Load Tokenizer
    let tokenizer = load_tokenizer()?;
    println!("🏛️ Tokenizer loaded successfully.");

    // 2. Configure Redpanda Consumer and Producer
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
                            if let Err(e) = process_and_forward(s, &tokenizer, &producer).await {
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

fn load_tokenizer() -> Result<Tokenizer> {
    let model_dir = std::path::Path::new("models/nlp-core");
    let tokenizer_path = model_dir.join("tokenizer.json");

    if tokenizer_path.exists() {
        Tokenizer::from_file(&tokenizer_path)
            .map_err(|e| anyhow!("Error loading tokenizer from local path: {}", e))
    } else {
        println!("⚠️ Tokenizer not found in {:?}. Fetching SmolLM2-135M from Hugging Face...", tokenizer_path);
        let api = Api::new()?;
        let repo = api.model("HuggingFaceTB/SmolLM2-135M-Instruct".to_string());
        let path = repo.get("tokenizer.json")?;
        Tokenizer::from_file(path).map_err(|e| anyhow!("Error loading fetched tokenizer: {}", e))
    }
}

async fn process_and_forward(
    payload: &str,
    tokenizer: &Tokenizer,
    producer: &FutureProducer,
) -> Result<()> {
    // 1. Parse JSON payload
    let req: serde_json::Value = serde_json::from_str(payload)?;
    let id = req["id"].as_str().ok_or_else(|| anyhow!("Missing field 'id'"))?;
    let url = req["url"].as_str().ok_or_else(|| anyhow!("Missing field 'url'"))?;
    let pointer = req["pointer"].as_str().ok_or_else(|| anyhow!("Missing field 'pointer'"))?;
    let sha256_hash = req["sha256"].as_str().ok_or_else(|| anyhow!("Missing field 'sha256'"))?;
    let content = req["content"].as_str().ok_or_else(|| anyhow!("Missing field 'content'"))?;

    println!("🏛️ [ETL] Processing doc id: {}, hash: {}", id, sha256_hash);

    // 2. Polars data cleaning: Filter empty, short, or cookie boilerplate lines
    let cleaned_text = clean_text_with_polars(content)?;
    println!("🏛️ [ETL] Text cleaned. Raw size: {}, Cleaned size: {}", content.len(), cleaned_text.len());

    // 3. Tokenize cleaned text
    let encoding = tokenizer.encode(cleaned_text.clone(), true)
        .map_err(|e| anyhow!("Tokenization error: {}", e))?;
    let tokens = encoding.get_ids();
    println!("🏛️ [ETL] Tokenization complete: {} tokens generated.", tokens.len());

    // 4. Save tokenized output as binary Parquet
    let parquet_path = save_to_parquet(id, url, sha256_hash, tokens)?;
    println!("🏛️ [ETL] Tokenized dataset saved to Parquet: {}", parquet_path);

    // 5. Forward training task to Redpanda under "training_tasks"
    let task_payload = json!({
        "id": id,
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

fn clean_text_with_polars(content: &str) -> Result<String> {
    let lines: Vec<&str> = content.lines()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();

    if lines.is_empty() {
        return Ok(String::new());
    }

    let s = Series::new("line".into(), lines);
    let df = DataFrame::new(vec![s])?;

    // Filter using LazyFrame: keep lines with length > 3
    let lf = df.lazy()
        .filter(
            col("line").str().len_bytes().gt(lit(3))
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
            !lower.contains("accept cookies") && !lower.contains("cookie policy")
        })
        .collect();

    Ok(cleaned_lines.join("\n"))
}

fn save_to_parquet(
    id: &str,
    url: &str,
    sha256: &str,
    tokens: &[u32],
) -> Result<String> {
    std::fs::create_dir_all("downloads/processed")?;
    let out_path = format!("downloads/processed/{}.parquet", id);

    let s_id = Series::new("id".into(), &[id]);
    let s_url = Series::new("url".into(), &[url]);
    let s_sha256 = Series::new("sha256".into(), &[sha256]);
    
    let s_tokens = Series::new("tokens".into(), vec![Series::new("tokens".into(), tokens)]);

    let mut df = DataFrame::new(vec![s_id, s_url, s_sha256, s_tokens])?;

    let file = std::fs::File::create(&out_path)?;
    ParquetWriter::new(file).finish(&mut df)?;

    Ok(out_path)
}
