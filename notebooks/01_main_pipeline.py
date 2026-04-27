# Databricks notebook source
# MAGIC %md
# MAGIC # Customer 360 — Main Pipeline Orchestrator
# MAGIC
# MAGIC **Run order:**
# MAGIC 1. Setup (create databases, set configs)
# MAGIC 2. Bronze ingestion (all domains)
# MAGIC 3. Silver transformations (cleanse, dedup, CDC)
# MAGIC 4. Gold Star Schema (dims + facts + 360 mart)
# MAGIC 5. Delta Maintenance (OPTIMIZE + VACUUM)
# MAGIC 6. Observability dashboard query

# COMMAND ----------
# MAGIC %md ## Cell 1 — Install dependencies & set paths

# COMMAND ----------

# Run this on a Databricks CE cluster (DBR 13.x+, single-node is fine for dev)
# All code lives under /dbfs/FileStore/customer_360/

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")

from config import settings
print("BASE_PATH:", settings.BASE_PATH)
print("BRONZE_DB:", settings.BRONZE_DB)
print("GOLD_DB  :", settings.GOLD_DB)

# COMMAND ----------
# MAGIC %md ## Cell 2 — Upload project code to DBFS
# MAGIC
# MAGIC Run once after cloning the repo:
# MAGIC ```
# MAGIC %sh cp -r /path/to/customer-360/* /dbfs/FileStore/customer_360/
# MAGIC ```
# MAGIC Or use the Databricks CLI:
# MAGIC ```
# MAGIC databricks fs cp --recursive ./customer-360 dbfs:/FileStore/customer_360
# MAGIC ```

# COMMAND ----------
# MAGIC %md ## Cell 3 — Generate synthetic data

# COMMAND ----------

# MAGIC %sh python /dbfs/FileStore/customer_360/data/generator/generate_data.py \
# MAGIC   --output_dir /tmp/c360_raw \
# MAGIC   --customers 300 \
# MAGIC   --orders 800 \
# MAGIC   --events 2000 \
# MAGIC   --marketing 500 \
# MAGIC   --batches 3

# COMMAND ----------

# Copy generated CSV files to DBFS raw zone
dbutils.fs.cp("file:/tmp/c360_raw",
              "dbfs:/FileStore/customer_360/raw",
              recurse=True)
display(dbutils.fs.ls("dbfs:/FileStore/customer_360/raw"))

# COMMAND ----------
# MAGIC %md ## Cell 4 — Bronze Ingestion

# COMMAND ----------

from src.ingestion.bronze_ingestion import BronzeIngestion

bronze = BronzeIngestion(spark)

results = []
for batch_num in range(3):   # process all 3 generated batches
    batch_path = f"{settings.RAW_PATH}/batch_{batch_num}"
    batch_results = bronze.run(batch_path)
    results.extend(batch_results)
    print(f"\n✅ Batch {batch_num} done")

display(spark.createDataFrame(results))

# COMMAND ----------
# MAGIC %md ## Cell 5 — Silver Transformations

# COMMAND ----------

from src.transformations.silver.silver_customers import SilverCustomers
from src.transformations.silver.silver_orders    import SilverOrders
from src.transformations.silver.silver_events    import SilverEvents
from src.transformations.silver.silver_marketing import SilverMarketing

silver_results = {}

for name, cls in [
    ("customers", SilverCustomers),
    ("orders",    SilverOrders),
    ("events",    SilverEvents),
    ("marketing", SilverMarketing),
]:
    result = cls(spark).run()
    silver_results[name] = result
    print(f"Silver {name}: {result}")

# COMMAND ----------
# MAGIC %md ## Cell 6 — Gold Layer (Star Schema)

# COMMAND ----------

from src.transformations.gold.gold_star_schema import GoldStarSchema

gold = GoldStarSchema(spark)
gold_results = gold.run()
print(gold_results)

# COMMAND ----------
# MAGIC %md ## Cell 7 — Delta Maintenance

# COMMAND ----------

from src.observability.delta_maintenance import DeltaMaintenance

maint = DeltaMaintenance(spark)
maint_results = maint.run_full_maintenance()
display(spark.createDataFrame(maint_results["optimize"]))

# COMMAND ----------
# MAGIC %md ## Cell 8 — Observability Dashboard

# COMMAND ----------

# Pipeline run history
display(spark.sql(f"""
    SELECT
        pipeline,
        DATE(logged_at)  AS run_date,
        level,
        COUNT(*)         AS events,
        MAX(logged_at)   AS last_seen
    FROM {settings.LOGS_PIPELINE}
    GROUP BY 1, 2, 3
    ORDER BY run_date DESC, level
"""))

# COMMAND ----------

# Data Quality summary
display(spark.sql(f"""
    SELECT
        DATE(run_ts)     AS check_date,
        table_name,
        column_name,
        check_type,
        severity,
        SUM(total_rows)  AS total_rows,
        SUM(failed_rows) AS failed_rows,
        AVG(failure_rate) AS avg_failure_rate,
        MIN(passed)      AS ever_failed
    FROM {settings.LOGS_DQ}
    GROUP BY 1, 2, 3, 4, 5
    ORDER BY check_date DESC, ever_failed
"""))

# COMMAND ----------
# MAGIC %md ## Cell 9 — Verify Star Schema

# COMMAND ----------

# Quick counts
for table in [
    settings.GOLD_DIM_CUSTOMER,
    settings.GOLD_DIM_DATE,
    settings.GOLD_DIM_CHANNEL,
    settings.GOLD_FACT_ORDERS,
    settings.GOLD_FACT_EVENTS,
    settings.GOLD_FACT_MARKETING,
    settings.GOLD_CUSTOMER_360,
]:
    cnt = spark.read.format("delta").table(table).count()
    print(f"{table:50s}: {cnt:,} rows")

# COMMAND ----------
# MAGIC %md ## Cell 10 — Sample Business Queries

# COMMAND ----------

# Top 10 customers by lifetime value
display(spark.sql(f"""
    SELECT
        c.customer_id,
        c.name,
        c.segment,
        c.state,
        v.total_orders,
        ROUND(v.lifetime_value, 2)     AS lifetime_value,
        ROUND(v.avg_order_value, 2)    AS avg_order_value,
        v.days_since_last_order,
        ROUND(v.open_rate * 100, 1)    AS email_open_rate_pct
    FROM {settings.GOLD_CUSTOMER_360} v
    JOIN {settings.GOLD_DIM_CUSTOMER} c USING (customer_sk)
    ORDER BY lifetime_value DESC
    LIMIT 10
"""))

# COMMAND ----------

# Monthly revenue trend
display(spark.sql(f"""
    SELECT
        d.year_month,
        COUNT(fo.order_sk)             AS orders,
        ROUND(SUM(fo.total_amount), 2) AS revenue,
        COUNT(DISTINCT fo.customer_sk) AS unique_customers
    FROM {settings.GOLD_FACT_ORDERS} fo
    JOIN {settings.GOLD_DIM_DATE} d ON fo.date_sk = d.date_sk
    WHERE fo.status = 'completed'
    GROUP BY d.year_month
    ORDER BY d.year_month
"""))

# COMMAND ----------

# Marketing funnel by campaign
display(spark.sql(f"""
    SELECT
        campaign_id,
        COUNT(*)                          AS sent,
        SUM(opened_flag)                  AS opened,
        SUM(clicked_flag)                 AS clicked,
        SUM(converted_flag)               AS converted,
        ROUND(SUM(opened_flag)    / COUNT(*) * 100, 1) AS open_rate_pct,
        ROUND(SUM(clicked_flag)   / NULLIF(SUM(opened_flag), 0) * 100, 1) AS ctr_pct,
        ROUND(SUM(converted_flag) / NULLIF(SUM(clicked_flag), 0) * 100, 1) AS cvr_pct,
        ROUND(SUM(revenue_attributed), 2) AS total_revenue
    FROM {settings.GOLD_FACT_MARKETING}
    GROUP BY campaign_id
    ORDER BY total_revenue DESC
"""))

# COMMAND ----------

# SCD2 history for a specific customer
display(spark.sql(f"""
    SELECT
        customer_id,
        name,
        email,
        segment,
        _valid_from,
        _valid_to,
        is_current,
        is_deleted
    FROM {settings.SILVER_CUSTOMERS}
    WHERE customer_id = 'C000001'
    ORDER BY _valid_from
"""))
