use polars::prelude::*;
use anyhow::Result;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::config::ClientConfig;
use rdkafka::message::Message;

#[tokio::main]
async fn main() -> Result<()> {
    println!("🏛️ BGUST Engineer - Data Engineering Service Starting...");
    
    // 1. Configurar Consumidor de Redpanda
    let brokers = "localhost:9094";
    let group_id = "engineer_group";
    let topics = &["crawl_results"];

    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", group_id)
        .set("bootstrap.servers", brokers)
        .set("enable.auto.commit", "true")
        .create()?;

    consumer.subscribe(topics)?;

    println!("Listening for crawl results on Redpanda...");

    loop {
        match consumer.recv().await {
            Err(e) => eprintln!("Kafka error: {}", e),
            Ok(m) => {
                if let Some(payload) = m.payload_view::<str>() {
                    match payload {
                        Ok(s) => {
                            println!("Received data for processing: {}", s);
                            process_data(s).await?;
                        }
                        Err(e) => eprintln!("Error decoding payload: {}", e),
                    }
                }
            }
        }
    }
}

async fn process_data(payload: &str) -> Result<()> {
    // Aquí iría la lógica de Polars para limpiar y transformar
    println!("Processing payload with Polars...");
    Ok(())
}
