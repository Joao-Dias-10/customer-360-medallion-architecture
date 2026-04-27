# Customer 360 — Databricks Community Edition
# Delta Lake · Medallion Architecture · Star Schema

## Quick Start

See README.md for full documentation.

### 3-line summary

1. Upload this folder to `dbfs:/FileStore/customer_360/`
2. Import `notebooks/01_main_pipeline.py` into Databricks
3. Run cells top-to-bottom

## Architecture

Bronze → Silver → Gold (Star Schema) + Observability

## Domains

customers · orders · events · marketing

## Key Features

- SCD Type 2 (full history)
- CDC (INSERT / UPDATE / DELETE)
- Deterministic deduplication
- Out-of-order event handling
- Data Quality with ERROR/WARN severity
- Quarantine pattern (zero silent data loss)
- Idempotent pipelines (safe to re-run)
- Observability as data (Delta-backed logs)
