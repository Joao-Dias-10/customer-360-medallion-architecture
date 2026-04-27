"""
settings.py — Centralized project configuration.
All paths, table names, and tunable parameters live here.
No hardcoded values anywhere else in the project.
"""

import os

# ─────────────────────────────────────────────
# BASE PATHS  (DBFS on Databricks Community Ed.)
# ─────────────────────────────────────────────
BASE_PATH = os.getenv("C360_BASE_PATH", "/dbfs/FileStore/customer_360")

RAW_PATH        = f"{BASE_PATH}/raw"
BRONZE_PATH     = f"{BASE_PATH}/bronze"
SILVER_PATH     = f"{BASE_PATH}/silver"
GOLD_PATH       = f"{BASE_PATH}/gold"
QUARANTINE_PATH = f"{BASE_PATH}/quarantine"
LOGS_PATH       = f"{BASE_PATH}/logs"
CHECKPOINT_PATH = f"{BASE_PATH}/checkpoints"

# ─────────────────────────────────────────────
# DATABASE / CATALOG NAMES
# ─────────────────────────────────────────────
BRONZE_DB    = "bronze"
SILVER_DB    = "silver"
GOLD_DB      = "gold"
LOGS_DB      = "observability"

# ─────────────────────────────────────────────
# TABLE NAMES — BRONZE
# ─────────────────────────────────────────────
BRONZE_CUSTOMERS = f"{BRONZE_DB}.customers_raw"
BRONZE_ORDERS    = f"{BRONZE_DB}.orders_raw"
BRONZE_EVENTS    = f"{BRONZE_DB}.events_raw"
BRONZE_MARKETING = f"{BRONZE_DB}.marketing_raw"

# ─────────────────────────────────────────────
# TABLE NAMES — SILVER
# ─────────────────────────────────────────────
SILVER_CUSTOMERS = f"{SILVER_DB}.customers_cleansed"
SILVER_ORDERS    = f"{SILVER_DB}.orders_cleansed"
SILVER_EVENTS    = f"{SILVER_DB}.events_cleansed"
SILVER_MARKETING = f"{SILVER_DB}.marketing_cleansed"

# ─────────────────────────────────────────────
# TABLE NAMES — GOLD (Star Schema)
# ─────────────────────────────────────────────
GOLD_DIM_CUSTOMER  = f"{GOLD_DB}.dim_customer"
GOLD_DIM_DATE      = f"{GOLD_DB}.dim_date"
GOLD_DIM_CHANNEL   = f"{GOLD_DB}.dim_channel"
GOLD_FACT_ORDERS   = f"{GOLD_DB}.fact_orders"
GOLD_FACT_EVENTS   = f"{GOLD_DB}.fact_events"
GOLD_FACT_MARKETING= f"{GOLD_DB}.fact_marketing"
GOLD_CUSTOMER_360  = f"{GOLD_DB}.customer_360_view"

# ─────────────────────────────────────────────
# OBSERVABILITY
# ─────────────────────────────────────────────
LOGS_PIPELINE  = f"{LOGS_DB}.pipeline_logs"
LOGS_DQ        = f"{LOGS_DB}.data_quality_logs"
LOGS_QUARANTINE= f"{LOGS_DB}.quarantine_log"

# ─────────────────────────────────────────────
# PIPELINE TUNING
# ─────────────────────────────────────────────
SPARK_SHUFFLE_PARTITIONS = 8       # keep low for Community Edition
MAX_RECORDS_PER_BATCH    = 100_000
DEDUP_WINDOW_DAYS        = 7       # look-back window for deduplication
OUT_OF_ORDER_TOLERANCE_HOURS = 48  # events older than this go to quarantine

# ─────────────────────────────────────────────
# DATA QUALITY THRESHOLDS
# ─────────────────────────────────────────────
DQ_ERROR_NULL_THRESHOLD  = 0.05   # >5 % nulls on key col → ERROR
DQ_WARN_NULL_THRESHOLD   = 0.02   # >2 % nulls on key col → WARN
DQ_DUPE_THRESHOLD        = 0.01   # >1 % duplicates → WARN

# ─────────────────────────────────────────────
# DELTA LAKE MAINTENANCE
# ─────────────────────────────────────────────
VACUUM_RETAIN_HOURS  = 168   # 7 days (minimum for time-travel safety)
OPTIMIZE_ZORDER_COLS = {
    SILVER_CUSTOMERS : ["customer_id"],
    SILVER_ORDERS    : ["customer_id", "order_date"],
    SILVER_EVENTS    : ["customer_id", "event_timestamp"],
    GOLD_FACT_ORDERS : ["customer_sk", "date_sk"],
}
