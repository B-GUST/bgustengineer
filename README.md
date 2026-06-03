# bgustengineer ⚙️

**Motor de Ingeniería, Transformación y Normalización de Datos Masivos a Velocidad Nativa.**

`bgustengineer` es el corazón del pipeline de procesamiento de datos del ecosistema **bgust**. Este microservicio de alto rendimiento se encarga de la ingesta y preparación de grandes volúmenes de datos procedentes de raspadores y colas de mensajería, aplicando técnicas de normalización, limpieza y transformación "zero-copy" mediante procesamiento lazy nativo en Rust.

---

## 🌟 Características Clave

*   **Procesamiento Ultrarrápido con Polars:**
    *   Usa **Polars** como motor de manipulación de datos en memoria para lograr procesamiento a velocidad de C++ con hilos nativos.
    *   Operaciones estructuradas tipo Dataframe bajo evaluación diferida (LazyFrames), optimizando planes de consulta en memoria.
*   **Motor SQL Extensible con Apache Arrow / DataFusion:**
    *   Ejecuta consultas analíticas SQL complejas directamente sobre fuentes de datos vectorizadas usando **Apache DataFusion**.
    *   Interoperabilidad mediante el formato en memoria de estándar industrial **Apache Arrow**.
*   **Ingesta Distribuida de Streams (Kafka):**
    *   Consumo de eventos de datos crudos estructurados o semiestructurados en tiempo real vía **rdkafka**.
*   **Versionamiento y Persistencia en SurrealDB & S3:**
    *   Validación, versionado y almacenamiento de datos transformados en **SurrealDB** y almacenamiento de batches Parquet/JSON en **AWS S3 / MinIO**.

---

## 🏗️ Arquitectura de Datos

```
           [ Ingesta Cruda (bgustcrawler / API) ]
                             │
                             ▼
              [ Cola de Eventos (Kafka / S3) ]
                             │
                             ▼
                    [ bgustengineer ]
        ┌────────────────────┴────────────────────┐
        ▼                                         ▼
 [ Polars Dataframes (Lazy) ]            [ DataFusion SQL Engine ]
  - Limpieza de HTML/Markdown             - Consultas analíticas SQL
  - Normalización sintáctica               - Agregaciones vectorizadas
                             │
                             ▼
             [ Formatos de Salida Optimizados ]
          - SurrealDB (Grafos de Conocimiento)
          - Parquet/Delta Lake en S3 (Zero-Copy)
```

---

## 🚀 Requisitos e Instalación

### Requisitos Previos

*   [Rust](https://rustup.rs/) (Edición 2021, v1.75+)
*   Instalación local o remota de Kafka (ej. Redpanda) y SurrealDB.

### Pasos

1.  **Clonar el repositorio:**
    ```bash
    git clone https://github.com/B-GUST/bgustengineer.git
    cd bgustengineer
    ```

2.  **Compilar el motor:**
    ```bash
    cargo build --release
    ```

---

## 🛠️ Modos de Uso

### 1. Iniciar el Bucle de Procesamiento Directo
Escucha la cola de Kafka y procesa eventos de forma continua:
```bash
cargo run --release -- --topic raw-pages-v1
```

### 2. Procesar un Archivo Local de Forma Asíncrona
Ejecuta la limpieza analítica sobre un archivo JSON o CSV local y exporta a formato Parquet:
```bash
cargo run --release -- --input ./raw_data.json --output ./clean_data.parquet
```

---

## 🐳 Dockerización

El proyecto cuenta con una receta de compilación en múltiples etapas (**Dockerfile**) para generar imágenes ultra-ligeras de producción:

```bash
docker build -t bgust/bgustengineer:latest .
```

---

## 📜 Licencia y Créditos

Este proyecto se distribuye bajo la licencia MIT. Consulta el archivo `CREDITS.md` en el repositorio para ver los detalles sobre las bibliotecas de terceros integradas (Polars, DataFusion, Tokio, Kafka).
