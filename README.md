# E-Commerce Order-to-Cash & Payments Lakehouse (AWS + Databricks)

Production-style **Medallion Lakehouse (`Bronze → Silver → Gold`)** data pipeline built with **PySpark**, **Delta Lake**, **AWS Glue / Step Functions**, **Apache Airflow (Amazon MWAA)**, and **Databricks Asset Bundles**, backed by automated **`pytest` + GitHub Actions CI**.

---

## Architecture Overview

```mermaid
flowchart LR
    SRC["Source Feeds (JSON / CDC)<br/>Orders • Payments • Customers • Products"] --> S3["Amazon S3 Raw Landing<br/>ingest_date=YYYY-MM-DD"]
    REG["YAML Pipeline Registry<br/>configs/pipeline_registry.yaml"] --> BRONZE
    S3 --> GLUE["AWS Glue Data Catalog<br/>& Crawler"]
    S3 --> BRONZE["Databricks Auto Loader / Bronze<br/>Append-only Delta + Audit Metadata"]
    BRONZE --> DEDUP["Silver Deduplication<br/>ROW_NUMBER() over PK + Watermark"]
    DEDUP --> DQ{"DQ Rules &<br/>Circuit Breaker"}
    DQ -- "Bad <= threshold" --> QUAR["Quarantine Delta Table<br/>dq_error_reason + _batch_id"]
    DQ -- "Valid records" --> CDC["Silver CDC & SCD Type 2<br/>MERGE INTO + SHA-256 Row Hash"]
    CDC --> GOLD["Gold Star Schema<br/>FactOrders • FactPayments<br/>DimCustomer • DimProduct • DimDate"]
    GOLD --> RECON["Source-to-Target Reconciliation<br/>ops/reconciliation_log"]
    GOLD --> BI["Databricks SQL / Power BI<br/>sql/kpi_views.sql"]
```

---

## Gold Star Schema

```mermaid
erDiagram
    dim_customer ||--o{ fact_orders : "customer_sk (PIT / -1 fallback)"
    dim_product  ||--o{ fact_orders : "product_sk (PIT / -1 fallback)"
    dim_date     ||--o{ fact_orders : "order_date_sk"
    dim_customer ||--o{ fact_payments : "customer_sk"
    dim_date     ||--o{ fact_payments : "payment_date_sk"
    fact_orders  ||--o{ fact_payments : "order_id"
```

---

## Engineering Decisions & Production Patterns Implemented

| Area | Pattern Implemented | Why It Matters in Production |
| :--- | :--- | :--- |
| **Metadata-Driven Ingestion** | `configs/pipeline_registry.yaml` + `TableConfig` dataclass | Onboards new tables by config rather than duplicating PySpark/Glue scripts. |
| **Idempotent Bronze** | Partitioned by `_load_date` using Delta `replaceWhere` + `mergeSchema` | Re-running any failed date never duplicates raw records and handles new columns (`promo_code`). |
| **Deduplication** | `Window.partitionBy(PK).orderBy(watermark DESC, _ingest_ts DESC)` | Eliminates upstream API/CDC retry duplicates deterministically. |
| **DQ & Quarantine** | Explicit rule tagging + circuit-breaker (`max_quarantine_pct`) | Quarantines dirty records (`ORD-BAD-1`, `PAY-BAD-1`) without halting healthy batches unless bad rate spikes. |
| **CDC & Soft Deletes** | `DeltaTable.merge()` conditioned on `src.updated_at >= tgt.updated_at` | Prevents out-of-order stale updates and converts `op='D'` into `is_deleted=True` cleanly. |
| **Hash-Based SCD Type 2** | SHA-256 `row_hash` diffing + `-1` Unknown surrogate row | Tracks full loyalty-tier/price history (`effective_from`, `effective_to`, `is_current`) and heals late-arriving dimensions automatically. |
| **Reconciliation Audit** | Row-count & monetary sum checks (`ops/reconciliation_log`) | Guarantees zero silent data loss between active Silver and Gold Fact tables. |
| **Spark Tuning** | AQE + `spark.sql.adaptive.skewJoin.enabled` + `F.broadcast(dim)` | Avoids shuffle skew on dimension joins and keeps Spot-worker Job Clusters cost-efficient. |

---

## Repository Structure

```text
├── .github/workflows/ci.yml              # GitHub Actions CI: Ruff lint + PySpark/Delta pytest + smoke run
├── configs/pipeline_registry.yaml        # Metadata-driven table definitions, PKs, watermarks, DQ rules
├── orchestration/
│   ├── aws/step_functions_ingest.json    # Step Functions: Glue Crawler -> Databricks Run Now -> SNS alert
│   ├── dags/ecommerce_lakehouse_dag.py   # Apache Airflow (MWAA) daily DAG with S3KeySensor & SLA
│   └── databricks/databricks.yml         # Databricks Asset Bundle (DAB) with Spot worker cluster config
├── sql/kpi_views.sql                     # Gold SQL views (net revenue, refund rate, AOV, fulfillment)
├── src/lakehouse/
│   ├── bronze.py                         # Bronze Delta ingestion + Auto Loader cloudFiles config helper
│   ├── config.py                         # Registry loader & strict dataclass validation
│   ├── data_generator.py                 # 2-day anomaly generator (dupes, late data, deletes, schema drift)
│   ├── gold.py                           # Point-in-time & -1 Unknown surrogate key Star Schema builder
│   ├── pipeline.py                       # End-to-end Bronze -> Silver -> Gold -> Reconciliation runner
│   ├── reconciliation.py                 # Automated row-count & amount reconciliation + audit Delta log
│   ├── silver.py                         # Deduplication, DQ quarantine, CDC MERGE INTO, hash SCD Type 2
│   └── spark_session.py                  # Delta Lake + AQE SparkSession factory
└── tests/
    ├── conftest.py
    ├── test_config.py                    # Registry validation tests
    ├── test_data_generator.py            # Synthetic anomaly verification
    ├── test_silver_transforms.py         # Unit tests for dedup, quarantine, CDC idempotency, SCD2
    └── test_end_to_end_pipeline.py       # Full Day 1 -> Day 2 -> Day 2-rerun integration tests
```

---

## Quickstart (Local or CI)

Requires **Java 17** and **Python 3.10–3.12** for PySpark 3.5 + Delta Lake 3.2:

```bash
pip install -e ".[spark,dev]"
ruff check src tests orchestration
pytest -v
python -m lakehouse.pipeline --output-dir ./data_lake_local
```
