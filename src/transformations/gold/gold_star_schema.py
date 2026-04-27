"""
gold_star_schema.py — Silver → Gold Star Schema.

Implements:
  • dim_customer   : Current snapshot from SCD2 Silver table.
  • dim_date       : Pre-computed date dimension (2020–2030).
  • dim_channel    : Channel reference dimension.
  • fact_orders    : Grain = one order line; FK to all dims.
  • fact_events    : Grain = one behavioral event; FK to customer + date.
  • fact_marketing : Grain = one marketing interaction; FK to customer + date.
  • customer_360_view : Gold mart aggregating all facts per customer.

Star Schema rationale:
  Problem : Analysts and BI tools struggle with deeply nested / flat tables.
  Solution: Classic star schema with surrogate keys separates change management
            (dim) from measurement (fact).
  Trade-off: More joins vs. flat denormalized table.
  Impact   : 10–100× faster analytical queries via partition + predicate pushdown
             compared to joining Silver directly; standard for Power BI / Tableau.

Surrogate keys:
  Problem : Natural keys (customer_id, order_id) change meaning over time,
            especially with SCD2.
  Solution: MD5-based surrogate keys derived deterministically from
            (natural_key + valid_from), ensuring idempotency.
  Trade-off: MD5 collision probability ~1:2^128 — acceptable.
"""

from datetime import datetime, timedelta, date
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, BooleanType, DoubleType, LongType
)

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger


# ──────────────────────────────────────
# HELPER
# ──────────────────────────────────────

def _write_gold(df: DataFrame, path: str, table: str,
                spark: SparkSession,
                partition_col: str = None,
                merge_key: str = None):
    """
    Write Gold table.
    If merge_key provided → MERGE (upsert, idempotent).
    Otherwise → OVERWRITE with schema (for pure reference dims like dim_date).
    """
    if merge_key:
        df.createOrReplaceTempView("_gold_staging")
        try:
            spark.read.format("delta").load(path)
            spark.sql(f"""
                MERGE INTO {table} AS tgt
                USING _gold_staging AS src
                ON tgt.{merge_key} = src.{merge_key}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        except Exception:
            writer = df.write.format("delta")
            if partition_col:
                writer = writer.partitionBy(partition_col)
            writer.save(path)
            spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{path}'")
    else:
        writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        if partition_col:
            writer = writer.partitionBy(partition_col)
        writer.save(path)
        try:
            spark.sql(f"CREATE TABLE IF NOT EXISTS {table} USING DELTA LOCATION '{path}'")
        except Exception:
            pass


# ──────────────────────────────────────
# DIMENSION BUILDERS
# ──────────────────────────────────────

def build_dim_date(spark: SparkSession, logger: PipelineLogger,
                   start_year: int = 2020, end_year: int = 2030) -> int:
    """
    Pre-computed date dimension. Overwrite on every run (reference data).
    Contains calendar attributes used in all time-based analyses.
    """
    logger.info("Building dim_date")
    rows = []
    d = date(start_year, 1, 1)
    while d.year <= end_year:
        rows.append((
            int(d.strftime("%Y%m%d")),   # date_sk (integer surrogate)
            d,                            # full_date
            d.year,
            d.month,
            d.day,
            (d.month - 1) // 3 + 1,      # quarter
            d.isocalendar()[1],           # week_of_year
            d.strftime("%A"),             # day_name
            d.strftime("%B"),             # month_name
            d.weekday() >= 5,             # is_weekend
            d.strftime("%Y-%m"),          # year_month
        ))
        d += timedelta(days=1)

    schema = StructType([
        StructField("date_sk",      IntegerType(), False),
        StructField("full_date",    DateType(),    False),
        StructField("year",         IntegerType(), True),
        StructField("month",        IntegerType(), True),
        StructField("day",          IntegerType(), True),
        StructField("quarter",      IntegerType(), True),
        StructField("week_of_year", IntegerType(), True),
        StructField("day_name",     StringType(),  True),
        StructField("month_name",   StringType(),  True),
        StructField("is_weekend",   BooleanType(), True),
        StructField("year_month",   StringType(),  True),
    ])
    df = spark.createDataFrame(rows, schema)
    _write_gold(df, f"{settings.GOLD_PATH}/dim_date",
                settings.GOLD_DIM_DATE, spark)
    count = df.count()
    logger.info(f"dim_date: {count} rows")
    return count


def build_dim_channel(spark: SparkSession, logger: PipelineLogger) -> int:
    """
    Channel reference dimension. Small, static-ish; full overwrite is fine.
    """
    logger.info("Building dim_channel")
    rows = [
        ("web",         "Digital",  "Self-serve", True),
        ("mobile",      "Digital",  "Self-serve", True),
        ("store",       "Physical", "Assisted",   True),
        ("call_center", "Human",    "Assisted",   True),
        ("partner",     "Digital",  "Assisted",   True),
        ("email",       "Digital",  "Marketing",  True),
        ("sms",         "Mobile",   "Marketing",  True),
        ("push",        "Mobile",   "Marketing",  True),
        ("display",     "Digital",  "Marketing",  True),
    ]
    schema = StructType([
        StructField("channel_sk",   StringType(), False),  # same as channel_name
        StructField("channel_name", StringType(), False),
        StructField("medium",       StringType(), True),
        StructField("channel_type", StringType(), True),
        StructField("is_active",    BooleanType(),True),
    ])
    df = spark.createDataFrame(
        [(r[0], r[0], r[1], r[2], r[3]) for r in rows], schema)
    _write_gold(df, f"{settings.GOLD_PATH}/dim_channel",
                settings.GOLD_DIM_CHANNEL, spark)
    return df.count()


def build_dim_customer(spark: SparkSession, logger: PipelineLogger) -> int:
    """
    Current customer snapshot from Silver SCD2 table.
    Only is_current=true rows; sorted by segment for BI usability.
    """
    logger.info("Building dim_customer")
    df = (spark.read.format("delta")
          .table(settings.SILVER_CUSTOMERS)
          .filter(F.col("is_current") == True)
          .filter(F.col("is_deleted") == False)
          .select(
              "customer_sk",
              "customer_id",
              "name",
              "email",
              "phone",
              "state",
              "segment",
              "created_at",
              "_valid_from",
              "_valid_to",
          )
    )
    _write_gold(df, f"{settings.GOLD_PATH}/dim_customer",
                settings.GOLD_DIM_CUSTOMER, spark,
                merge_key="customer_sk")
    count = df.count()
    logger.info(f"dim_customer: {count} rows")
    return count


# ──────────────────────────────────────
# FACT TABLE BUILDERS
# ──────────────────────────────────────

def build_fact_orders(spark: SparkSession, logger: PipelineLogger) -> int:
    """
    fact_orders grain: one row per order.
    FKs: customer_sk (→ dim_customer), date_sk (→ dim_date),
         channel_sk (→ dim_channel).

    Note: LEFT JOIN to dim_customer intentional — orders for deleted customers
    must not be silently lost. NULLable FK surfaced in DQ dashboard.
    """
    logger.info("Building fact_orders")

    orders = spark.read.format("delta").table(settings.SILVER_ORDERS)
    dim_cust = (spark.read.format("delta")
                .table(settings.GOLD_DIM_CUSTOMER)
                .select("customer_sk", "customer_id"))

    df = (orders
        .withColumn("date_sk",
            F.date_format(F.col("order_date"), "yyyyMMdd").cast("int"))
        .withColumn("channel_sk", F.col("channel"))
        .join(dim_cust, on="customer_id", how="left")
        .withColumn("order_sk",
            F.md5(F.col("order_id")))
        .select(
            "order_sk",
            "order_id",
            F.coalesce("customer_sk", F.lit("UNKNOWN")).alias("customer_sk"),
            "date_sk",
            "channel_sk",
            "product_id",
            "product_name",
            "category",
            "unit_price",
            "quantity",
            "total_amount",
            "status",
            "order_date",
        )
    )

    _write_gold(df, f"{settings.GOLD_PATH}/fact_orders",
                settings.GOLD_FACT_ORDERS, spark,
                partition_col="order_date",
                merge_key="order_sk")
    count = df.count()
    logger.info(f"fact_orders: {count} rows")
    return count


def build_fact_events(spark: SparkSession, logger: PipelineLogger) -> int:
    logger.info("Building fact_events")

    events   = spark.read.format("delta").table(settings.SILVER_EVENTS)
    dim_cust = (spark.read.format("delta")
                .table(settings.GOLD_DIM_CUSTOMER)
                .select("customer_sk", "customer_id"))

    df = (events
        .withColumn("date_sk",
            F.date_format(F.col("event_date"), "yyyyMMdd").cast("int"))
        .withColumn("channel_sk", F.col("channel"))
        .join(dim_cust, on="customer_id", how="left")
        .withColumn("event_sk", F.md5(F.col("event_id")))
        .select(
            "event_sk",
            "event_id",
            F.coalesce("customer_sk", F.lit("UNKNOWN")).alias("customer_sk"),
            "date_sk",
            "channel_sk",
            "session_id",
            "event_type",
            "page",
            "product_id",
            "event_timestamp",
            "server_timestamp",
            "device",
            "event_date",
        )
    )

    _write_gold(df, f"{settings.GOLD_PATH}/fact_events",
                settings.GOLD_FACT_EVENTS, spark,
                partition_col="event_date",
                merge_key="event_sk")
    count = df.count()
    logger.info(f"fact_events: {count} rows")
    return count


def build_fact_marketing(spark: SparkSession, logger: PipelineLogger) -> int:
    logger.info("Building fact_marketing")

    mkt      = spark.read.format("delta").table(settings.SILVER_MARKETING)
    dim_cust = (spark.read.format("delta")
                .table(settings.GOLD_DIM_CUSTOMER)
                .select("customer_sk", "customer_id"))

    df = (mkt
        .withColumn("sent_date", F.to_date(F.col("sent_at")))
        .withColumn("date_sk",
            F.date_format(F.col("sent_date"), "yyyyMMdd").cast("int"))
        .withColumn("channel_sk", F.col("channel"))
        .join(dim_cust, on="customer_id", how="left")
        .withColumn("interaction_sk", F.md5(F.col("interaction_id")))
        .withColumn("opened_flag",    F.col("opened_at").isNotNull().cast("int"))
        .withColumn("clicked_flag",   F.col("clicked_at").isNotNull().cast("int"))
        .withColumn("converted_flag", F.col("converted_at").isNotNull().cast("int"))
        .select(
            "interaction_sk",
            "interaction_id",
            F.coalesce("customer_sk", F.lit("UNKNOWN")).alias("customer_sk"),
            "date_sk",
            "channel_sk",
            "campaign_id",
            "sent_at",
            "opened_at",
            "clicked_at",
            "converted_at",
            "opened_flag",
            "clicked_flag",
            "converted_flag",
            F.coalesce("revenue_attributed", F.lit(0.0)).alias("revenue_attributed"),
            "sent_date",
        )
    )

    _write_gold(df, f"{settings.GOLD_PATH}/fact_marketing",
                settings.GOLD_FACT_MARKETING, spark,
                partition_col="sent_date",
                merge_key="interaction_sk")
    count = df.count()
    logger.info(f"fact_marketing: {count} rows")
    return count


# ──────────────────────────────────────
# CUSTOMER 360 MART
# ──────────────────────────────────────

def build_customer_360(spark: SparkSession, logger: PipelineLogger) -> int:
    """
    Aggregated Customer 360 mart view — one row per customer.
    Combines order, event, and marketing signals into a single profile.
    This is the primary consumption layer for CRM, BI, and ML features.
    """
    logger.info("Building customer_360_view")

    dim_c = spark.read.format("delta").table(settings.GOLD_DIM_CUSTOMER)
    fo    = spark.read.format("delta").table(settings.GOLD_FACT_ORDERS)
    fe    = spark.read.format("delta").table(settings.GOLD_FACT_EVENTS)
    fm    = spark.read.format("delta").table(settings.GOLD_FACT_MARKETING)

    # Order metrics per customer
    order_agg = (fo.groupBy("customer_sk")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("lifetime_value"),
            F.avg("total_amount").alias("avg_order_value"),
            F.max("order_date").alias("last_order_date"),
            F.min("order_date").alias("first_order_date"),
            F.sum(F.when(F.col("status") == "completed",
                         F.col("total_amount")).otherwise(0)
                 ).alias("completed_revenue"),
        )
    )

    # Behavioral event metrics
    event_agg = (fe.groupBy("customer_sk")
        .agg(
            F.count("event_id").alias("total_events"),
            F.countDistinct("session_id").alias("total_sessions"),
            F.max("event_timestamp").alias("last_activity_ts"),
            F.count(F.when(F.col("event_type") == "purchase",
                           F.col("event_id"))).alias("purchase_events"),
        )
    )

    # Marketing metrics
    mkt_agg = (fm.groupBy("customer_sk")
        .agg(
            F.count("interaction_id").alias("campaigns_sent"),
            F.sum("opened_flag").alias("campaigns_opened"),
            F.sum("clicked_flag").alias("campaigns_clicked"),
            F.sum("converted_flag").alias("campaigns_converted"),
            F.sum("revenue_attributed").alias("marketing_revenue"),
        )
    )

    df = (dim_c
        .join(order_agg,  on="customer_sk", how="left")
        .join(event_agg,  on="customer_sk", how="left")
        .join(mkt_agg,    on="customer_sk", how="left")
        .withColumn("open_rate",
            F.when(F.col("campaigns_sent") > 0,
                   F.col("campaigns_opened") / F.col("campaigns_sent"))
             .otherwise(None))
        .withColumn("click_rate",
            F.when(F.col("campaigns_opened") > 0,
                   F.col("campaigns_clicked") / F.col("campaigns_opened"))
             .otherwise(None))
        .withColumn("days_since_last_order",
            F.datediff(F.current_date(), F.col("last_order_date")))
        .withColumn("_updated_at", F.lit(datetime.utcnow().isoformat()))
    )

    _write_gold(df, f"{settings.GOLD_PATH}/customer_360",
                settings.GOLD_CUSTOMER_360, spark,
                merge_key="customer_sk")
    count = df.count()
    logger.info(f"customer_360_view: {count} rows")
    return count


# ──────────────────────────────────────
# ORCHESTRATOR
# ──────────────────────────────────────

class GoldStarSchema:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="gold_star_schema",
                                       batch_id=self.batch_id)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.GOLD_DB}")

    def run(self) -> dict:
        t0 = datetime.utcnow()
        results = {}

        for name, fn in [
            ("dim_date",        lambda: build_dim_date(self.spark, self.logger)),
            ("dim_channel",     lambda: build_dim_channel(self.spark, self.logger)),
            ("dim_customer",    lambda: build_dim_customer(self.spark, self.logger)),
            ("fact_orders",     lambda: build_fact_orders(self.spark, self.logger)),
            ("fact_events",     lambda: build_fact_events(self.spark, self.logger)),
            ("fact_marketing",  lambda: build_fact_marketing(self.spark, self.logger)),
            ("customer_360",    lambda: build_customer_360(self.spark, self.logger)),
        ]:
            try:
                count = fn()
                results[name] = {"status": "SUCCESS", "rows": count}
            except Exception as e:
                self.logger.error(f"Failed building {name}: {e}")
                results[name] = {"status": "FAILED", "error": str(e)}

        duration = (datetime.utcnow() - t0).total_seconds()
        self.logger.info(f"Gold layer complete in {duration:.1f}s", extra=results)
        return {"duration_s": duration, "tables": results}
