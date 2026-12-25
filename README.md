# `bgustengineer`

[![Crates.io](https://img.shields.io/crates/v/bgustengineer.svg)](https://crates.io/crates/bgustengineer) [![Docs.rs](https://docs.rs/bgustengineer/badge.svg)](https://docs.rs/bgustengineer) [![License](https://img.shields.io/badge/license-AGPL--3.0%20%7C%20Commercial-orange.svg)](./LICENSE) [![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org) [![GitHub](https://img.shields.io/badge/github-B--GUST%2Fbgustengineer-181717.svg)](https://github.com/B-GUST/bgustengineer) [![Docs](https://img.shields.io/badge/docs-mdBook-blue.svg)](https://bgustops.com/docs)

**High-Throughput Native Rust ETL, Polars Zero-Copy Normalization, and BPE Tokenization Pipeline for the B-GUST Ecosystem.**

---

## Features

- **Lazy Zero-Copy DataFrames (`Polars`)** — Ingests, cleans, deduplicates, and transforms Parquet, JSON, and CSV corpora at native Rust speed.
- **Streaming Ingestion (`rdkafka` / Redpanda)** — Consumes document streams asynchronously and persists curated dataset metadata in SurrealDB.
- **Native Tokenization** — Pre-tokenizes training and distillation corpora via Hugging Face `tokenizers` ready for `bgusttrainer`.

## Installation & Quickstart

```bash
cargo install bgustengineer
bgustengineer
```

## Configuration (Environment Variables)

| Variable | Default | Description |
|---|---|---|
| `SURREALDB_ENDPOINT` | `127.0.0.1:8000` | SurrealDB host and port |
| `SURREALDB_NS` / `SURREALDB_DB` | `bgust` / `engineer` | Namespace and database |
| `REDPANDA_ENDPOINT` | `localhost:9094` | Kafka/Redpanda broker endpoint |
| `MODELS_DIR` / `DATA_DIR` | `./models` / `./data` | Local tokenizer and corpus directories |
| `RUST_LOG` | `info,bgustengineer=debug` | Structured log filter |

## Attributions & Credits

- [`Polars`](https://github.com/pola-rs/polars) (MIT) — Blazingly fast Rust DataFrame engine
- [`huggingface/tokenizers`](https://github.com/huggingface/tokenizers) (Apache-2.0) — Fast Rust BPE/WordPiece tokenizers
- [`rust-rdkafka`](https://github.com/fede1024/rust-rdkafka) (MIT) & [`surrealdb`](https://github.com/surrealdb/surrealdb)

---

## Contributing

Contributions from the open-source community are warmly welcome!

1. Fork this repository and create a branch (`git checkout -b feat/your-improvement`).
2. Run formatting, linting, and tests before opening a PR:
   ```bash
   cargo fmt --check
   CARGO_BUILD_JOBS=2 cargo clippy -j 2 --all-targets
   CARGO_BUILD_JOBS=2 cargo test -j 2
   ```
3. Follow the guidelines in [`CONTRIBUTING.md`](./CONTRIBUTING.md) and never commit `.env` files, credentials, or binary model weights.
4. Open a Pull Request describing **why** the change matters, **what** changed, and **how** it was tested.

---

## License

Dual-licensed under **AGPL-3.0-only** ([`LICENSE`](./LICENSE)) and the optional **B-GUST Commercial License** ([`COMMERCIAL_LICENSE.md`](./COMMERCIAL_LICENSE.md)).
