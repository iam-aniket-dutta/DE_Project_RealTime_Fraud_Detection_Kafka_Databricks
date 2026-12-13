# 🛡️ Real-Time Fraud Detection & Analysis

> **An end-to-end, streaming-first data engineering project** — live credit-card transactions flow from **Apache Kafka (Confluent Cloud)**, customer profiles arrive from **PostgreSQL (Neon)**, and a **fraud watchlist** is drip-fed into a Unity Catalog volume. Databricks **Lakeflow Spark Declarative Pipelines** process everything through a **Bronze → Silver → Gold** medallion architecture, firing **real-time fraud alerts by email** the moment a suspicious transaction lands.

---

## 📌 Project at a Glance

| | |
| --- | --- |
| **Unity Catalog** | `fraud_detection` (schemas: `bronze`, `silver`, `gold`, `source`) |
| **Streaming sources** | 📨 Kafka (Confluent Cloud) · 📁 UC Volume (Auto Loader) |
| **Batch / CDC source** | 🐘 PostgreSQL on Neon (Lakeflow Connect managed ingestion) |
| **Pipelines** | 2 Spark Declarative Pipelines + 1 managed ingestion pipeline |
| **Orchestration** | Lakeflow Job — `Fraude_Detect_Customers_Ingestion_Source_To_Silver` |
| **Data quality** | SDP expectations (`expect_or_drop` / `expect`) on every silver table |
| **Streaming features** | Stream–stream joins · watermarks (5 min) · tumbling & sliding windows · `foreach_batch` sinks |
| **Alerting** | 📧 HTML email alerts via Gmail SMTP (high-value + watchlist-match fraud) |
| **Dashboard** | 📈 AI/BI `Fraud_Detections_Monitoring_Dashboard` (planned over gold tables) |

---

## 🏗️ End-to-End Architecture

```text
┌──────────────────────────────────────────────────────────────────────────┐
│                           🌍  EXTERNAL SOURCES                          │
│                                                                          │
│  🐘 PostgreSQL (Neon)      📨 Kafka (Confluent)      📁 UC Volume       │
│  neondb.public.customers   topic:                  /Volumes/            │
│  · PK: customer_id         credi_card_transactions  fraud_detection/    │
│  · cursor:                 · auth: SASL_SSL/PLAIN   source/fraud_       │
│    update_timestamp        · creds via Secrets     watchlist/source_    │
│        │                   · startingOffsets:       data/*.json          │
│        │                     earliest                    │              │
│  Lakeflow Connect          Spark Structured         Auto Loader         │
│  managed ingestion         Streaming                (cloudFiles, JSON)  │
└────────────┬──────────────────────┬──────────────────────┬──────────────┘
             ▼                      ▼                      ▼
┌──────────────────────────────────────────────────────────────────────────┐
│   🥉 BRONZE — raw, append-only streaming tables (as-ingested)            │
│   bronze.customers      bronze.transactions      bronze.fraud_watchlist │
└────────────┬──────────────────────┬──────────────────────┬──────────────┘
             ▼                      ▼                      ▼
   Batch SDP parses &       Kafka payload parsed      IDs/levels uppercased,
   cleans customers         via from_json() with      timestamps typed
   (expect_or_drop          5 data-quality            (to_timestamp),
    valid_customer_id)      expectations              source file lineage
             │                      │                      │
             └──────────┬───────────┴──────────┬───────────┘
                        ▼                      ▼
┌──────────────────────────────────────────────────────────────────────────┐
│   🥈 SILVER — parsed, cleaned, standardised streaming tables             │
│   silver.customers   silver.transactions   silver.fraud_watchlist       │
└──────────────────────────────┬───────────────────────────────────────────┘
                               │ stream–stream joins · watermarks · windows
                               ▼
┌──────────────────────────────────────────────────────────────────────────┐
│   🥇 GOLD — fraud detection & real-time analytics                         │
│   · transaction_limit_alerts    (amount > customer limit)                │
│   · fraud_card_alert            (card ⋈ watchlist match)                 │
│   · transaciton_count_by_minute (tumbling 1-min window)                  │
│   · transaciton_count_by_minute_sliding_window (5-min / 1-min slide)     │
└───────────────┬──────────────────────────────────────┬──────────────────┘
                ▼                                      ▼
   📧 Email alerts (foreach_batch      📈 AI/BI Dashboard
   sinks → Gmail SMTP, HTML            (Fraud_Detections_
   emails, masked card numbers)         Monitoring_Dashboard)
```

---

## 💾 Medallion Layers — Unity Catalog Tables

### 🥉 Bronze — raw, append-only (ingest as-is)

| Table | Type | Source | Notes |
| --- | --- | --- | --- |
| `bronze.customers` | STREAMING TABLE | Neon PostgreSQL | Lakeflow Connect incremental load (PK `customer_id`, cursor `update_timestamp`) |
| `bronze.transactions` | STREAMING TABLE | Kafka `credi_card_transactions` | Raw Kafka payload: key, value, topic, partition, offset, timestamp, `ingestion_timestamp` |
| `bronze.fraud_watchlist` | STREAMING TABLE | Auto Loader (JSON) | Watchlist records from volume, with `_rescued_data` and `source_file` lineage |
| `bronze.transactions_batch_test` | MANAGED | Test notebook | Scratch table from `batch_process_test` |
| `bronze.transactions_streaming_test` | MANAGED | Test notebook | Scratch table from `streaming_process_test` |

### 🥈 Silver — parsed, cleaned, standardised

| Table | Type | Built from | Transformation highlights |
| --- | --- | --- | --- |
| `silver.customers` | STREAMING TABLE | `bronze.customers` | Typed `account_open_date` (`to_date`), `expect_or_drop` on `customer_id`, profile attributes (risk score, spending preferences, card details, `transaction_limit`, email) |
| `silver.transactions` | STREAMING TABLE | `bronze.transactions` | `from_json` parse against a strict 16-field schema + Kafka lineage columns; quality expectations below |
| `silver.fraud_watchlist` | STREAMING TABLE | `bronze.fraud_watchlist` | `upper()` on watchlist/entity IDs, risk level & action; `to_timestamp` on `effective_from` |

**Data-quality expectations on `silver.transactions`:**

| Expectation | Rule | Action |
| --- | --- | --- |
| `valid_transaction_id` | `transaction_id IS NOT NULL` | ⛔ drop |
| `valid_customer_id` | `customer_id IS NOT NULL` | ⛔ drop |
| `valid_card_number` | `card_number IS NOT NULL` | ⛔ drop |
| `valid_merchant_id` | `merchant_id IS NOT NULL` | ⛔ drop |
| `valid_amount` | `amount > 0` | ⚠️ warn (record kept) |

### 🥇 Gold — fraud detection & analytics

| Table | Type | Logic |
| --- | --- | --- |
| `gold.transaction_limit_alerts` | STREAMING TABLE | Streaming transactions left-joined to `silver.customers`; flags `HIGH_VALUE_TRANSACTION` when `amount > customer.transaction_limit` |
| `gold.fraud_card_alert` | STREAMING TABLE | `FRAUD_WATCHLIST_MATCH` — **stream–stream inner join** of transactions ⋈ fraud_watchlist on `card_number = entity_id`, both sides watermarked **5 minutes**, enriched with customer & watchlist details |
| `gold.transaciton_count_by_minute` | STREAMING TABLE | Tumbling **1-minute** windows over transactions (5-min watermark) — throughput monitor |
| `gold.transaciton_count_by_minute_sliding_window` | STREAMING TABLE | **5-minute** window sliding every **1 minute** (5-min watermark) — smoothed rolling throughput |

---

## 🔄 The Three Pipelines

### 1️⃣ `Fraud_Detect_Kafka_Streamming_SDP` — the streaming brain

**Pipeline ID:** `2002bd37-d5e3-45ba-ade4-4235fe124d8c` · serverless · Photon · publishes to `fraud_detection`

This is the heart of the project — one SDP covering **bronze → silver → gold → notifications**, organised as folders:

```text
Fraud_Detect_Kafka_Streamming_SDP(Spark Declarative Pipeline)/
├── bronze/
│   ├── transactions.py       # Kafka readStream (SASL_SSL/PLAIN, creds from Secrets)
│   └── fraud_watchlist.py    # Auto Loader (cloudFiles, JSON) from source volume
├── silver/
│   ├── transactions.py       # from_json parse + 5 expectations
│   └── fraud_watchlist.py    # standardise IDs, risk levels, timestamps
├── gold/
│   ├── transaction_limit_alert.py          # high-value transaction alerts
│   ├── fraud_card_alert.py                 # watchlist match (stream–stream join)
│   ├── transaciton_count_by_minute.py      # tumbling windows
│   └── transaciton_count_by_minute_sliding_window.py
└── notification/
    ├── transaction_limit_email_alert.py    # foreach_batch sink → Gmail
    └── fraud_card_alert_email_alert.py     # foreach_batch sink → Gmail
```

**Kafka connectivity** — credentials (bootstrap servers, topic, API key/secret) are read at runtime from the Databricks secret scope, so **no credentials live in the pipeline code**.

### 2️⃣ `Fraud_Detect_BatchProcessing_SDP` — customer profiles to silver

**Pipeline ID:** `c9c76683-57d7-4870-86fd-7c447c753525` · serverless · publishes to `fraud_detection.silver`

* Single flow `silver/customers.py`: `bronze.customers` → cleaned `silver.customers` with `expect_or_drop(valid_customer_id)`
* This is the **bronze_to_silver** stage of the orchestration job

### 3️⃣ `Fraud_Detect_Load_Data_Postgresql_To_Bronze` — managed ingestion (Lakeflow Connect)

**Pipeline ID:** `291a74e4-6825-41d1-9caa-3ed649b13d29` · lives outside the project folder (referenced by ID)

| Setting | Value |
| --- | --- |
| Source | `neondb.public.customers` on connection `fraud_detect_postgres_conn` |
| Destination | `fraud_detection.bronze.customers` |
| Primary key | `customer_id` |
| Incremental cursor | `update_timestamp` |
| Notifications | email on update success & fatal failure |

* This is the **source_to_bronze** stage of the orchestration job — no code to maintain, config lives in the pipeline UI

---

## ⚙️ Orchestration — Lakeflow Job

### `Fraude_Detect_Customers_Ingestion_Source_To_Silver`

**Job ID:** `19661445679837` · PERFORMANCE_OPTIMIZED · queued · max 1 concurrent run

Runs the customer batch flow end-to-end:

```text
┌──────────────────┐         ┌──────────────────┐
│ source_to_bronze │ ──────► │ bronze_to_silver │
│ PostgreSQL →     │  ALL_   │ Batch SDP →      │
│ bronze.customers  │ SUCCESS │ silver.customers │
└──────────────────┘         └──────────────────┘
```

* **`source_to_bronze`** → managed ingestion pipeline `291a74e4` (Neon PostgreSQL → bronze)
* **`bronze_to_silver`** → Batch SDP `c9c76683` (depends on `source_to_bronze`)

> 📄 The job is also captured as a **Git-friendly YAML snapshot** — `Fraude_Detect_Customers_Ingestion_Source_To_Silver.job.yml` (Declarative Automation Bundles `resources.jobs` format) — since the serialized `*.dbjob.json` is not a supported Git-folder asset.

The **Kafka streaming SDP runs independently** of this job (continuous/triggered updates), because it processes real-time events rather than batch customer loads.

---

## 📧 Real-Time Email Alerting

Two `foreach_batch` sinks at the end of the streaming pipeline send rich **HTML emails** via Gmail SMTP:

| Sink | Reads from | Alert | Email highlights |
| --- | --- | --- | --- |
| `email_notifier_sink` | `gold.transaction_limit_alerts` | ⚠️ High Value Transaction | Customer name, amount vs limit, merchant, location, action-required guidance |
| `fraud_email_notifier_sink` | `gold.fraud_card_alert` | 🚨 Fraud Alert | Risk level, watchlist reason & reporter, **masked card number (last 4)**, fraud hotline steps |

* Credentials: Gmail app password from secret `gmail_api_key` — **never hardcoded in pipeline code**
* Sinks are wired with `@dp.append_flow` streaming flows, so every new gold alert batch triggers a send

---

## 🔐 Configuration & Secrets

All credentials live in the Databricks secret scope **`fraud_detection_scope`** (no secrets are committed to this repo):

| Secret key | Contents | Used by |
| --- | --- | --- |
| `kafka-creds` | JSON: `bootstrap_servers`, `topic`, `api_key`, `api_secret` | Kafka bronze ingestion |
| `gmail_api_key` | Gmail SMTP app password | Email alert sinks |

The `Config/` notebooks provision everything (**run once, cells redacted here**):

* **`Secret_Scope`** — creates the `fraud_detection_scope` via the Secrets REST API
* **`Kafka_Secret`** — stores the Confluent Cloud connection JSON as `kafka-creds`
* **`Email_Secret`** — stores the Gmail app password as `gmail_api_key`

---

## 🧪 Testing & Data Simulation

| Asset | Purpose |
| --- | --- |
| `Test Kafka Batch & Streaming/batch_process_test` | Scratch batch reads of the Kafka topic → `bronze.transactions_batch_test` |
| `Test Kafka Batch & Streaming/streaming_process_test` | Scratch streaming reads → `bronze.transactions_streaming_test` |
| `Fraud_watch_list_file_generator/fraud_watchlist_data` | **Watchlist drip-feed simulator**: reads `fraud_watchlist.csv` (341 records) and writes one JSON file per record to the source volume every 5 seconds — mimicking a continuous external feed; resumable (skips already-written `watchlist_id`s) |
| `Fraud_watch_list_file_generator/fraud_watchlist.csv` | Seed watchlist dataset (card-level entries: risk levels, actions, reason codes, reporters) |

---

## 📈 Dashboard (Planned)

**`Fraud_Detections_Monitoring_Dashboard`** (AI/BI, in `Dashboard/`) — currently a blank canvas, to be built over the gold tables: alert volumes by type, throughput by minute, risk-level breakdowns, top merchants/cities with fraud hits, and high-value transaction trends.

---

## 🗂️ Repository Structure

```text
DE_Project_RealTime_Fraud_Detection/
├── README.md                                        ← you are here
├── .gitignore                                       ← excludes *.dbjob.json / *.dbpipeline.json
├── Fraude_Detect_Customers_Ingestion_Source_To_Silver.job.yml   ← job YAML snapshot (DAB format)
├── Fraud_Detect_Kafka_Streamming_SDP(Spark Declarative Pipeline)/
│   ├── bronze/  ├── silver/  ├── gold/  └── notification/
├── Fraud_Detect_BatchProcessing_SDP(Spark Declarative Pipeline)/
│   └── silver/customers.py
├── Config/
│   ├── Secret_Scope  ├── Kafka_Secret  └── Email_Secret
├── Fraud_watch_list_file_generator/
│   ├── fraud_watchlist_data  └── fraud_watchlist.csv
├── Test Kafka Batch & Streaming/
│   ├── batch_process_test  └── streaming_process_test
└── Dashboard/
    └── Fraud_Detections_Monitoring_Dashboard.lvdash.json

🏠 (outside this folder) → Lakeflow Job (id 19661445679837) · managed ingestion
   pipeline Fraud_Detect_Load_Data_Postgresql_To_Bronze (id 291a74e4)
```

---

## ▶️ How to Run

1. **One-time setup** — run the `Config/` notebooks to create the secret scope and store `kafka-creds` / `gmail_api_key`
2. **Seed the watchlist** — run `Fraud_watch_list_file_generator/fraud_watchlist_data` to drip-feed watchlist JSONs into the source volume
3. **Start the streaming pipeline** — run `Fraud_Detect_Kafka_Streamming_SDP`; it continuously ingests Kafka transactions, builds silver/gold tables, and sends email alerts
4. **Load customer profiles** — run the Lakeflow Job `Fraude_Detect_Customers_Ingestion_Source_To_Silver` (PostgreSQL → bronze → silver), which the gold fraud rules join against
5. **Monitor** — query the `gold.*` tables for alerts, and watch your inbox for 🚨 fraud emails

---

## 🧰 Tech Stack

| Layer | Technology |
| --- | --- |
| Platform | Databricks (serverless compute, Photon) |
| ETL framework | Lakeflow Spark Declarative Pipelines (Python `@dp` decorators) |
| Streaming | Apache Kafka (Confluent Cloud) · Spark Structured Streaming · Auto Loader |
| Batch ingestion | Lakeflow Connect managed ingestion (PostgreSQL/Neon) |
| Storage & governance | Delta Lake · Unity Catalog (`fraud_detection`) |
| Data quality | SDP expectations (`expect_or_drop` / `expect`) |
| Streaming analytics | Watermarks · stream–stream joins · tumbling & sliding windows |
| Orchestration | Lakeflow Jobs + DAB YAML snapshot |
| Secrets | Databricks Secrets (REST API-provisioned) |
| Alerting | Gmail SMTP (`smtplib` + MIME HTML) |
| Visualisation | AI/BI Dashboards (planned) |

---

> ⚠️ **Security note** — all credentials are stored in Databricks Secrets. Never commit keys, passwords, or connection strings to this repository; the `Config/` notebooks are the only place secrets are written, and their outputs are redacted.