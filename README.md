# Real-Time Retail Transaction Pipeline — AWS S3 + Databricks Medallion Architecture

> An end-to-end, event-driven ETL pipeline that ingests raw retail transaction data from AWS S3, processes it through a Bronze → Silver → Gold medallion architecture on Databricks, and delivers aggregated business intelligence metrics refreshed every 30 minutes.

---

## Architecture Overview

```
┌─────────────────┐        Streaming Ingestion         ┌──────────────────────────────────────────────┐
│                 │  ─────────────────────────────────► │              DATABRICKS                      │
│    AWS S3       │                                     │                                              │
│  (Data Lake)    │   Upload triggers Job               │  ┌──────────┐  ┌──────────┐  ┌──────────┐  │
│                 │  ─────────────────────────────────► │  │  BRONZE  │  │  SILVER  │  │   GOLD   │  │
│  transactions/  │                                     │  │  (Raw)   │→ │(Cleaned) │→ │  (Agg.)  │  │
│  *.csv / *.json │                                     │  └──────────┘  └──────────┘  └──────────┘  │
│                 │                                     │                                              │
└─────────────────┘                                     └──────────────────────────────────────────────┘
        │                                                              │
        │                                                              ▼
        │                                                   ┌──────────────────┐
        └──────────── Job Trigger (file upload event) ────► │  Orchestration   │
                                                            │  Job (Triggered) │
                                                            └──────────────────┘
```

---

## Table of Contents

- [Project Overview](#-project-overview)
- [Data Schema](#-data-schema)
- [Medallion Architecture](#-medallion-architecture)
- [Data Ingestion](#-data-ingestion)
- [Data Orchestration](#-data-orchestration)
- [Transformations](#-transformations)
- [Schema Design](#-schema-design)
- [Distributed Systems](#-distributed-systems)
- [Monitoring & Observability](#-monitoring--observability)
- [Pipeline Execution Flow](#-pipeline-execution-flow)
- [Tech Stack](#-tech-stack)

---

## Project Overview

This project implements a production-grade, streaming + batch hybrid ETL pipeline for retail transaction data. It is designed to:

- Ingest raw CSV transaction files as they land in AWS S3
- Automatically trigger end-to-end processing via Databricks Jobs
- Enforce data quality and schema validation at each medallion layer
- Deliver clean, aggregated analytics to the Gold layer on a 30-minute refresh cadence
- Scale horizontally using Databricks' distributed Spark engine

---

## Data Schema

**Source: Raw Transaction Records**

| Column | Type | Description |
|---|---|---|
| `transaction_id` | STRING | Unique identifier for each transaction |
| `transaction_date` | TIMESTAMP | Date and time of the transaction |
| `customer_id` | STRING | Unique customer identifier |
| `product_id` | STRING | Unique product identifier |
| `product_name` | STRING | Product display name |
| `category` | STRING | Product category |
| `quantity` | INTEGER | Number of units purchased |
| `unit_price` | DOUBLE | Price per unit |
| `total_amount` | DOUBLE | Total transaction value |
| `store_location` | STRING | Physical store or region identifier |
| `payment_method` | STRING | e.g., Credit Card, Cash, Digital Wallet |
| `_rescued_data` | STRING | Databricks Auto Loader rescue column for schema drift |

---

## Medallion Architecture

### Bronze Layer — Raw Ingestion

The Bronze layer is a Streaming Table that continuously ingests raw data from S3 using Databricks Auto Loader. Data lands here in its original, unmodified form.

- No transformations applied
- Schema inference with rescue column (`_rescued_data`) to catch schema drift
- Full audit trail preserved — records are append-only
- Checkpointing ensures exactly-once semantics

---

### Silver Layer — Cleansed & Validated

The Silver layer applies PySpark transformations to produce a clean, trusted dataset.

Transformations applied:
- Null handling and default value imputation
- Deduplication on `transaction_id`
- Type casting and date parsing
- Filtering out records with negative `total_amount` or `quantity`
- Derived column: `revenue_per_unit = total_amount / quantity`
- Schema enforcement and constraint validation

---

### Gold Layer — Aggregated Analytics

The Gold layer produces business-ready, aggregated metrics grouped by `transaction_date`. This is the layer consumed by dashboards and BI tools.

Gold Layer Output Schema:

| Metric | Description |
|---|---|
| `transaction_date` | Date of aggregation |
| `total_transactions` | Count of all transactions |
| `total_revenue` | Sum of all `total_amount` values |
| `avg_transaction_amount` | Average transaction value |
| `total_items_sold` | Sum of all quantities sold |
| `unique_customers` | Count of distinct customer IDs |
| `unique_products` | Count of distinct product IDs |
| `active_stores` | Count of distinct store locations |

---

##  Data Ingestion

Data ingestion is handled by Databricks Auto Loader with a Streaming Table (ST) pipeline, providing:

- Incremental file discovery — only new files are processed on each run
- Schema inference & evolution — automatically adapts to upstream schema changes using the `_rescued_data` column
- Scalable file notification — uses S3 event notifications or directory listing for scalable file discovery
- Exactly-once delivery — checkpoint-based tracking prevents duplicate processing

Trigger cadence: The Streaming Table pipeline runs every 30 minutes, polling S3 for newly uploaded files.

---

## Data Orchestration

Two orchestration mechanisms work in concert:

### 1. Streaming Table Pipeline (Scheduled — 30 min)
A Databricks DLT (Delta Live Tables) or Structured Streaming job that:
- Runs on a fixed 30-minute schedule
- Ingests any new files from S3 into the Bronze Streaming Table
- Automatically updates downstream Silver and Gold layers

### 2. Trigger-Based Job (`Job to run end to end pipeline`)
A Databricks Workflow Job configured with a table-update trigger:
- Fires automatically whenever the Bronze table receives new data
- Executes the full Bronze → Silver → Gold transformation chain
- Ensures downstream layers are always in sync with the latest ingestion

Event-driven flow:
```
File uploaded to S3
      │
      ▼
Streaming Table detects new file (within 30-min window)
      │
      ▼
Bronze table updated
      │
      ▼
Job trigger fires
      │
      ▼
Silver transformations run
      │
      ▼
Gold aggregations computed
      │
      ▼
BI-ready metrics available
```

---


## Data Warehousing & Gold Layer Metrics

The Gold layer functions as the **serving layer** of the data warehouse, optimised for read-heavy BI queries:

- Stored as Delta tables (ACID-compliant, versioned)
- Partitioned by `transaction_date` for fast time-range queries
- Z-ORDER optimisation on `store_location` and `category` for multi-dimensional filtering
- Supports time travel queries for historical comparisons


---

## 🌐 Distributed Systems

This pipeline leverages Databricks' managed **Apache Spark** cluster for distributed processing:

- Horizontal scaling — workloads distributed across multiple worker nodes
- Catalyst optimizer — Spark's query planner optimises aggregation and join plans automatically
- Adaptive Query Execution (AQE) — dynamically reoptimises query plans based on runtime statistics
- Delta Lake — provides ACID transactions and scalable metadata management on S3
- S3 as distributed object storage — decouples storage from compute, enabling independent scaling

Cluster configuration recommendations:

| Setting | Value |
|---|---|
| Runtime | Databricks Runtime 13.x+ |
| Auto-scaling | Enabled (min 2 / max 8 workers) |
| Spot instances | Enabled for worker nodes (cost optimisation) |
| Driver type | Memory-optimised |

---


## Pipeline Execution Flow

```
1. New transaction file uploaded to S3
        ↓
2. Auto Loader (Streaming Table) detects file within 30-min trigger
        ↓
3. Raw data ingested into Bronze Delta table (append-only)
        ↓
4. Table-update trigger fires the end-to-end Databricks Job
        ↓
5. Silver job reads new Bronze records, applies cleaning & validation
        ↓
6. Gold job reads Silver, computes daily aggregations
        ↓
7. Gold Delta table updated — BI tools reflect latest metrics
```

---

## Tech Stack

| Component | Technology |
|---|---|
| Cloud Storage | AWS S3 |
| Data Processing | Apache Spark (PySpark) on Databricks |
| Storage Format | Delta Lake |
| Ingestion | Databricks Auto Loader (Streaming Tables) |
| Orchestration | Databricks Workflows (Scheduled + Trigger-based Jobs) |
| Language | Python (PySpark), SQL |
| Architecture Pattern | Medallion (Bronze / Silver / Gold) |
| Schema Management | Delta Schema Evolution + `_rescued_data` |

---



*Built with Databricks, Apache Spark, AWS S3, and Delta Lake.*
