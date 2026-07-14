# Real-Time Order Analytics — Kafka + Databricks Streaming POC

A hands-on proof of concept that streams simulated e-commerce order events through **Confluent Cloud (Kafka)** into a **Databricks Structured Streaming** medallion pipeline — Bronze → Silver → Gold — landing in Unity Catalog Delta tables.

Built to get hands-on with event streaming concepts using the same Bronze/Silver/Gold pattern already used for batch pipelines in production.

---

## Architecture

```
Producer (Databricks notebook)
    │  simulated order events, keyed by customer_id
    ▼
Confluent Cloud — Kafka topic: orders (3 partitions)
    │
    ▼
Databricks Structured Streaming (readStream, SASL_SSL auth)
    │
    ▼
Bronze  →  KAFKA.BRONZE.BRONZE_ORDERS_RAW
    │        raw payload + Kafka metadata (partition, offset, produced_at), zero transformation
    ▼
Silver  →  KAFKA.SILVER.SILVER_ORDERS
    │        parsed JSON, deduplicated on order_id, derived total_amount, watermarked
    ▼
Gold    →  KAFKA.GOLD.gold_revenue_by_product_5min
             30-minute windowed revenue & order count, grouped by product
```

## Kafka cluster (Confluent Cloud)

| Setting | Value |
|---|---|
| Cluster type | Basic |
| Provider / Region | Azure — Virginia (eastus) |
| Uptime SLA | 99.5% |
| Topic | `orders`, 3 partitions |



## Unity Catalog layout

```
KAFKA (catalog)
├── BRONZE
│   ├── BRONZE_ORDERS_RAW      (table)
│   └── CHECKPOINTS            (volume)
├── SILVER
│   ├── SILVER_ORDERS          (table)
│   └── CHECKPOINTS            (volume)
└── GOLD
    ├── gold_revenue_by_product_5min  (table)
    └── CHECKPOINTS                   (volume)
```

Streaming checkpoints are stored as Unity Catalog **volumes** rather than DBFS paths — keeps everything governed under the same catalog as the tables themselves.

## Notebooks

| Notebook | Purpose |
|---|---|
| `01_Kafka_Producer.ipynb` | Installs `confluent-kafka` + `faker`, generates 200 simulated order events, keyed by `customer_id`, produced to the `orders` topic |
| `02_bronze.ipynb` | Reads the Kafka topic via Structured Streaming, writes raw payload + Kafka metadata to `BRONZE_ORDERS_RAW` |
| `03_silver.ipynb` | Parses the JSON payload, deduplicates on `order_id` with a 1-hour watermark, derives `total_amount`, writes to `SILVER_ORDERS` |
| `04_gold.ipynb` | Aggregates Silver into 30-minute tumbling windows of revenue and order count by product, writes to `gold_revenue_by_product_30min` |

All streaming writes use `trigger(availableNow=True)` — processes everything currently available in Kafka then stops, which suits a POC/manual-run workflow better than an always-on continuous trigger.

## Setup

1. **Confluent Cloud**: create a Basic cluster, create the `orders` topic (3 partitions), generate an API key/secret.
2. **Databricks secrets**: store credentials in a secret scope — never hardcode them in a notebook:
3. **Unity Catalog**: create the `KAFKA` catalog with `BRONZE`, `SILVER`, `GOLD` schemas, each with a `CHECKPOINTS` volume.
4. Run the notebooks in order: `01` → `02` → `03` → `04`.

<img width="1536" height="514" alt="kafka_poc - Readme content" src="https://github.com/user-attachments/assets/f0fa24d5-a18d-4a84-b552-4fa25462695f" />
