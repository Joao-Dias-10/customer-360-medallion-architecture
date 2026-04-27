"""
bronze_ingestion.py — Raw data landing layer (Bronze).

Design decisions:
─────────────────
• Problem : Raw files arrive with inconsistent schema; downstream layers need
            stable contracts.
  Solution: Explicit schema definition + schema enforcement at read time.
  Trade-off: Schema evolution requires intentional code change (controlled).
  Impact   : Zero schema drift reaching Silver/Gold.

• Problem : Files can be re-uploaded; re-running must not create duplicates.
  Solution: MERGE INTO on (source_file, record_hash) → idempotent.
  Trade-off: Slightly slower than APPEND; acceptable for batch cadence.
  Impact   : Safe to retry on failure without data corruption.

• Problem : Bad records must not block valid records but must not be lost.
  Solution: Quarantine pattern — invalid rows written to quarantine table
            with error metadata.
  Trade-off: Downstream needs to monitor quarantine; adds operational surface.
  Impact   : Zero silent data loss.

• Problem : Audit / lineage — who loaded this record and when?
  Solution: _source_file, _ingested_at, _batch_id stamped at ingest time.
  Trade-off: Storage overhead (~10 % per record).
  Impact   : Full lineage for every row.
"""

import hashlib
import sys
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, LongType
)

# Allow running from any working directory
sys.path.insert(0, "/dbfs/FileStore/customer_360/src")
from config import settings
from src.observability.pipeline_logger import PipelineLogger


# ──────────────────────────────────────
# SCHEMA DEFINITIONS
# ──────────────────────────────────────

SCHEMA_CUSTOMERS = StructType([
    StructField("customer_id",   StringType(),    nullable=False),
    StructField("name",          StringType(),    nullable=True),
    StructField("email",         StringType(),    nullable=True),
    StructField("phone",         StringType(),    nullable=True),
    StructField("state",         StringType(),    nullable=True),
    StructField("segment",       StringType(),    nullable=True),
    StructField("created_at",    StringType(),    nullable=True),
    StructField("updated_at",    StringType(),    nullable=True),
    StructField("op",            StringType(),    nullable=False),
    StructField("_ingested_at",  StringType(),    nullable=True),
    StructField("_batch",        IntegerType(),   nullable=True),
])

SCHEMA_ORDERS = StructType([
    StructField("order_id",      StringType(),    nullable=False),
    StructField("customer_id",   StringType(),    nullable=False),
    StructField("product_id",    StringType(),    nullable=True),
    StructField("product_name",  StringType(),    nullable=True),
    StructField("category",      StringType(),    nullable=True),
    StructField("unit_price",    DoubleType(),    nullable=True),
    StructField("quantity",      IntegerType(),   nullable=True),
    StructField("total_amount",  DoubleType(),    nullable=True),
    StructField("channel",       StringType(),    nullable=True),
    StructField("status",        StringType(),    nullable=True),
    StructField("order_date",    StringType(),    nullable=True),
    StructField("op",            StringType(),    nullable=False),
    StructField("_ingested_at",  StringType(),    nullable=True),
    StructField("_batch",        IntegerType(),   nullable=True),
])

SCHEMA_EVENTS = StructType([
    StructField("event_id",         StringType(),   nullable=False),
    StructField("customer_id",      StringType(),   nullable=False),
    StructField("session_id",       StringType(),   nullable=True),
    StructField("event_type",       StringType(),   nullable=True),
    StructField("channel",          StringType(),   nullable=True),
    StructField("page",             StringType(),   nullable=True),
    StructField("product_id",       StringType(),   nullable=True),
    StructField("event_timestamp",  StringType(),   nullable=True),
    StructField("server_timestamp", StringType(),   nullable=True),
    StructField("device",           StringType(),   nullable=True),
    StructField("op",               StringType(),   nullable=False),
    StructField("_ingested_at",     StringType(),   nullable=True),
    StructField("_batch",           IntegerType(),  nullable=True),
])

SCHEMA_MARKETING = StructType([
    StructField("interaction_id",       StringType(),  nullable=False),
    StructField("customer_id",          StringType(),  nullable=False),
    StructField("campaign_id",          StringType(),  nullable=True),
    StructField("channel",              StringType(),  nullable=True),
    StructField("sent_at",              StringType(),  nullable=True),
    StructField("opened_at",            StringType(),  nullable=True),
    StructField("clicked_at",           StringType(),  nullable=True),
    StructField("converted_at",         StringType(),  nullable=True),
    StructField("revenue_attributed",   DoubleType(),  nullable=True),
    StructField("op",                   StringType(),  nullable=False),
    StructField("_ingested_at",         StringType(),  nullable=True),
    StructField("_batch",               IntegerType(), nullable=True),
])


# ──────────────────────────────────────
# HELPERS
# ──────────────────────────────────────

def _add_metadata(df: DataFrame, source_path: str, batch_id: str) -> DataFrame:
    """Stamp lineage columns onto every row."""
    return (df
        .withColumn("_source_file",  F.lit(source_path))
        .withColumn("_batch_id",     F.lit(batch_id))
        .withColumn("_load_ts",      F.lit(datetime.utcnow().isoformat()))
        .withColumn("_record_hash",  F.md5(F.concat_ws("|", *df.columns)))
    )


def _read_csv(spark: SparkSession, path: str, schema: StructType) -> DataFrame:
    return (spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")          # don't fail on bad rows
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(path)
    )


def _quarantine_bad_rows(df: DataFrame, table: str, reason: str, logger: PipelineLogger) -> DataFrame:
    """
    Split df into clean / corrupt.
    Write corrupt rows to quarantine table and return only clean rows.
    """
    corrupt_col = "_corrupt_record"
    if corrupt_col in df.columns:
        corrupt = df.filter(F.col(corrupt_col).isNotNull()).withColumn(
            "_quarantine_reason", F.lit(reason)
        )
        clean = df.filter(F.col(corrupt_col).isNull()).drop(corrupt_col)

        bad_count = corrupt.count()
        if bad_count > 0:
            (corrupt
                .withColumn("_quarantine_table", F.lit(table))
                .withColumn("_quarantine_ts", F.lit(datetime.utcnow().isoformat()))
                .write
                .format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(f"{settings.QUARANTINE_PATH}/{table}")
            )
            logger.warn(f"Quarantined {bad_count} rows from {table}: {reason}")
        return clean
    return df


def _merge_into_bronze(spark: SparkSession, df: DataFrame, target_table: str,
                        merge_key: str, path: str) -> int:
    """
    Idempotent MERGE: insert only if (merge_key, _record_hash) not already present.
    This handles re-runs and duplicate file deliveries.
    """
    df.createOrReplaceTempView("_source_view")

    # Create table if it doesn't exist
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        USING DELTA
        LOCATION '{path}'
        AS SELECT * FROM _source_view WHERE 1=0
    """)

    result = spark.sql(f"""
        MERGE INTO {target_table} AS tgt
        USING (
            SELECT * FROM _source_view
        ) AS src
        ON tgt.{merge_key} = src.{merge_key}
        AND tgt._record_hash = src._record_hash
        WHEN NOT MATCHED THEN INSERT *
    """)

    # Return inserted row count from merge metrics
    metrics = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1")
    inserted = (metrics
        .select(F.get_json_object(F.col("operationMetrics"), "$.numTargetRowsInserted"))
        .collect()[0][0])
    return int(inserted or 0)


# ──────────────────────────────────────
# DOMAIN INGESTORS
# ──────────────────────────────────────

class BronzeIngestion:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="bronze_ingestion",
                                       batch_id=self.batch_id)
        spark.conf.set("spark.sql.shuffle.partitions",
                       settings.SPARK_SHUFFLE_PARTITIONS)
        self._init_databases()

    def _init_databases(self):
        for db in [settings.BRONZE_DB, settings.LOGS_DB]:
            self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")

    # ── CUSTOMERS ──────────────────────────────────

    def ingest_customers(self, source_path: str) -> dict:
        self.logger.info(f"Ingesting customers from {source_path}")
        t0 = datetime.utcnow()

        df = _read_csv(self.spark, source_path, SCHEMA_CUSTOMERS)
        df = _quarantine_bad_rows(df, "customers", "schema_violation", self.logger)
        df = _add_metadata(df, source_path, self.batch_id)

        inserted = _merge_into_bronze(
            self.spark, df,
            settings.BRONZE_CUSTOMERS,
            "customer_id",
            f"{settings.BRONZE_PATH}/customers"
        )

        duration = (datetime.utcnow() - t0).total_seconds()
        stats = {"table": settings.BRONZE_CUSTOMERS, "rows_inserted": inserted,
                 "duration_s": duration}
        self.logger.info("customers ingestion complete", extra=stats)
        return stats

    # ── ORDERS ─────────────────────────────────────

    def ingest_orders(self, source_path: str) -> dict:
        self.logger.info(f"Ingesting orders from {source_path}")
        t0 = datetime.utcnow()

        df = _read_csv(self.spark, source_path, SCHEMA_ORDERS)
        df = _quarantine_bad_rows(df, "orders", "schema_violation", self.logger)
        df = _add_metadata(df, source_path, self.batch_id)

        inserted = _merge_into_bronze(
            self.spark, df,
            settings.BRONZE_ORDERS,
            "order_id",
            f"{settings.BRONZE_PATH}/orders"
        )

        duration = (datetime.utcnow() - t0).total_seconds()
        stats = {"table": settings.BRONZE_ORDERS, "rows_inserted": inserted,
                 "duration_s": duration}
        self.logger.info("orders ingestion complete", extra=stats)
        return stats

    # ── EVENTS ─────────────────────────────────────

    def ingest_events(self, source_path: str) -> dict:
        self.logger.info(f"Ingesting events from {source_path}")
        t0 = datetime.utcnow()

        df = _read_csv(self.spark, source_path, SCHEMA_EVENTS)
        df = _quarantine_bad_rows(df, "events", "schema_violation", self.logger)
        df = _add_metadata(df, source_path, self.batch_id)

        inserted = _merge_into_bronze(
            self.spark, df,
            settings.BRONZE_EVENTS,
            "event_id",
            f"{settings.BRONZE_PATH}/events"
        )

        duration = (datetime.utcnow() - t0).total_seconds()
        stats = {"table": settings.BRONZE_EVENTS, "rows_inserted": inserted,
                 "duration_s": duration}
        self.logger.info("events ingestion complete", extra=stats)
        return stats

    # ── MARKETING ──────────────────────────────────

    def ingest_marketing(self, source_path: str) -> dict:
        self.logger.info(f"Ingesting marketing from {source_path}")
        t0 = datetime.utcnow()

        df = _read_csv(self.spark, source_path, SCHEMA_MARKETING)
        df = _quarantine_bad_rows(df, "marketing", "schema_violation", self.logger)
        df = _add_metadata(df, source_path, self.batch_id)

        inserted = _merge_into_bronze(
            self.spark, df,
            settings.BRONZE_MARKETING,
            "interaction_id",
            f"{settings.BRONZE_PATH}/marketing"
        )

        duration = (datetime.utcnow() - t0).total_seconds()
        stats = {"table": settings.BRONZE_MARKETING, "rows_inserted": inserted,
                 "duration_s": duration}
        self.logger.info("marketing ingestion complete", extra=stats)
        return stats

    # ── RUN ALL ────────────────────────────────────

    def run(self, batch_path: str) -> list[dict]:
        """
        Ingest all domains from a batch directory.
        batch_path layout: {batch_path}/customers/, orders/, events/, marketing/
        """
        results = []
        domains = [
            ("customers", self.ingest_customers),
            ("orders",    self.ingest_orders),
            ("events",    self.ingest_events),
            ("marketing", self.ingest_marketing),
        ]
        for domain, fn in domains:
            path = f"{batch_path}/{domain}/*.csv"
            try:
                stats = fn(path)
                results.append({"domain": domain, "status": "SUCCESS", **stats})
            except Exception as e:
                self.logger.error(f"Failed to ingest {domain}: {e}")
                results.append({"domain": domain, "status": "FAILED", "error": str(e)})

        return results
