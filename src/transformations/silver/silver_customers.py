"""
silver_customers.py — Bronze → Silver for the customer domain.

Responsibilities (in order of execution):
  1. CDC processing  : Apply I/U/D operations from Bronze into Silver.
  2. Deduplication   : Window-function-based deterministic dedup (no dropDuplicates).
  3. SCD Type 2      : Track full history of customer attribute changes.
  4. Data Quality    : Rule-based checks with ERROR / WARN severity.
  5. Quarantine      : Route invalid rows to quarantine (never silently discard).
  6. Idempotency     : MERGE INTO ensures safe re-runs.

Engineering decisions:
──────────────────────
• Dedup strategy:
    Problem : dropDuplicates() is non-deterministic across Spark workers.
    Solution: ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC)
              → always picks the latest version deterministically.
    Trade-off: Requires a sort per partition (O(n log n)), but guarantees
               determinism regardless of cluster size/partitioning.
    Impact   : Correct dedup at any scale.

• SCD Type 2 via MERGE:
    Problem : Standard OVERWRITE loses history; we need auditability.
    Solution: MERGE INTO with WHEN MATCHED AND <change detected> → expire old row,
              insert new row with new surrogate key.
    Trade-off: Write amplification (~2× rows per change cycle).
    Impact   : Full temporal queryability; auditors can reconstruct any past state.

• Incremental processing:
    Problem : Full Bronze scan at every run is O(n) even when only 1 % changed.
    Solution: Read only Bronze rows with _load_ts > last_silver_checkpoint.
    Trade-off: Checkpoint management complexity.
    Impact   : Sub-linear runtime as data grows; essential at production scale.
"""

import hashlib
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger
from src.transformations.silver.data_quality import DataQualityChecker


# ──────────────────────────────────────
# HELPERS
# ──────────────────────────────────────

def _load_incremental_bronze(spark: SparkSession, table: str,
                              checkpoint_path: str) -> tuple[DataFrame, str]:
    """
    Load only rows from Bronze that arrived after the last checkpoint.
    Returns (df, new_checkpoint_value).

    Design: checkpoint stored as a Delta table single-row config table.
    Simpler than external state (Kafka offsets, file markers), compatible
    with Databricks Community Edition (no Event Hub / Kinesis).
    """
    # Read last checkpoint
    try:
        ckpt_df = spark.read.format("delta").load(checkpoint_path)
        last_ts = ckpt_df.collect()[0]["last_processed_ts"]
    except Exception:
        last_ts = "1970-01-01T00:00:00"

    df = (spark.read.format("delta").table(table)
          .filter(F.col("_load_ts") > last_ts))

    new_ts = datetime.utcnow().isoformat()
    return df, new_ts


def _save_checkpoint(spark: SparkSession, path: str, ts: str) -> None:
    df = spark.createDataFrame([(ts,)], ["last_processed_ts"])
    df.write.format("delta").mode("overwrite").save(path)


def _deterministic_dedup(df: DataFrame, partition_key: str,
                         order_col: str, desc: bool = True) -> DataFrame:
    """
    Deterministic deduplication using ROW_NUMBER window function.
    Always selects the row with max(order_col) per partition_key.
    """
    w = Window.partitionBy(partition_key).orderBy(
        F.col(order_col).desc() if desc else F.col(order_col).asc()
    )
    return (df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def _cast_timestamps(df: DataFrame, *cols: str) -> DataFrame:
    for c in cols:
        df = df.withColumn(c, F.to_timestamp(F.col(c)))
    return df


def _compute_row_hash(df: DataFrame, *cols: str) -> DataFrame:
    """MD5 hash of business columns for change detection in SCD2."""
    return df.withColumn(
        "_row_hash",
        F.md5(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]))
    )


# ──────────────────────────────────────
# MAIN CLASS
# ──────────────────────────────────────

class SilverCustomers:

    BUSINESS_COLS = ["name", "email", "phone", "state", "segment"]

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="silver_customers",
                                       batch_id=self.batch_id)
        self.dq       = DataQualityChecker(spark, self.logger)
        self._init_database()

    def _init_database(self):
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.SILVER_DB}")

    # ── STEP 1: Load incremental Bronze ──────────────

    def _load_bronze(self) -> DataFrame:
        ckpt = f"{settings.CHECKPOINT_PATH}/silver_customers"
        df, new_ts = _load_incremental_bronze(
            self.spark, settings.BRONZE_CUSTOMERS, ckpt
        )
        self._new_checkpoint_ts = new_ts
        self.logger.info(f"Loaded {df.count()} incremental Bronze rows")
        return df

    # ── STEP 2: Cast & cleanse ────────────────────────

    def _cleanse(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        df = _cast_timestamps(df, "created_at", "updated_at")
        df = df.withColumn("email", F.lower(F.trim(F.col("email"))))
        df = df.withColumn("name",  F.initcap(F.trim(F.col("name"))))
        df = df.withColumn("state", F.upper(F.trim(F.col("state"))))

        # Validate email format (simple regex)
        email_ok = F.col("email").rlike(r"^[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}$")

        # Segregate: rows with null customer_id go to quarantine (ERROR)
        quarantine = df.filter(F.col("customer_id").isNull()).withColumn(
            "_quarantine_reason", F.lit("null_primary_key")
        )
        clean = df.filter(F.col("customer_id").isNotNull())

        # Rows with bad email → WARN (keep in silver but flag)
        clean = clean.withColumn(
            "_email_valid",
            F.when(F.col("email").isNull(), F.lit(None).cast("boolean"))
             .otherwise(email_ok)
        )
        return clean, quarantine

    # ── STEP 3: Deduplicate (deterministic) ──────────

    def _dedup(self, df: DataFrame) -> DataFrame:
        """
        Keep the latest op per customer_id per batch delivery.
        ORDER BY updated_at DESC — if tie, prefer 'D' > 'U' > 'I'.
        """
        op_rank = F.when(F.col("op") == "D", 3)\
                   .when(F.col("op") == "U", 2)\
                   .otherwise(1)
        df = df.withColumn("_op_rank", op_rank)

        w = Window.partitionBy("customer_id").orderBy(
            F.col("updated_at").desc_nulls_last(),
            F.col("_op_rank").desc()
        )
        df = (df
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn", "_op_rank")
        )
        self.logger.info(f"After dedup: {df.count()} rows")
        return df

    # ── STEP 4: Data Quality checks ──────────────────

    def _run_dq(self, df: DataFrame) -> DataFrame:
        rules = [
            {
                "column"   : "customer_id",
                "check"    : "not_null",
                "severity" : "ERROR",
            },
            {
                "column"   : "email",
                "check"    : "not_null",
                "severity" : "WARN",
                "threshold": settings.DQ_WARN_NULL_THRESHOLD,
            },
            {
                "column"   : "segment",
                "check"    : "allowed_values",
                "values"   : ["premium","standard","basic","vip"],
                "severity" : "WARN",
            },
        ]
        return self.dq.run(df, table=settings.SILVER_CUSTOMERS, rules=rules)

    # ── STEP 5: SCD Type 2 MERGE ─────────────────────

    def _apply_scd2(self, df: DataFrame) -> int:
        """
        SCD Type 2 logic:
          • New customer (not in Silver) → INSERT with is_current=true.
          • Existing customer with changed attributes → expire old row,
            insert new row.
          • DELETE op → set is_current=false, is_deleted=true.
        """
        df = _compute_row_hash(df, *self.BUSINESS_COLS)
        df = df.withColumn("_valid_from", F.coalesce(F.col("updated_at"),
                                                      F.col("created_at"),
                                                      F.lit(datetime.utcnow().isoformat())))
        df = df.withColumn("_valid_to",   F.lit("9999-12-31").cast("timestamp"))
        df = df.withColumn("is_current",  F.lit(True))
        df = df.withColumn("is_deleted",  F.col("op") == "D")
        # Surrogate key: deterministic MD5 of (customer_id + valid_from)
        df = df.withColumn(
            "customer_sk",
            F.md5(F.concat_ws("|", F.col("customer_id"),
                               F.col("_valid_from").cast("string")))
        )

        # Ensure target table exists
        target_path = f"{settings.SILVER_PATH}/customers"
        spark = self.spark
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.SILVER_DB}")
        try:
            spark.read.format("delta").load(target_path)
        except Exception:
            # First run — create empty table with schema
            (df.limit(0)
               .write.format("delta")
               .partitionBy("state")
               .option("delta.autoOptimize.optimizeWrite", "true")
               .save(target_path))
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {settings.SILVER_CUSTOMERS}
                USING DELTA LOCATION '{target_path}'
            """)

        df.createOrReplaceTempView("_silver_customers_staging")

        result = spark.sql(f"""
            MERGE INTO {settings.SILVER_CUSTOMERS} AS tgt
            USING _silver_customers_staging AS src
            ON tgt.customer_id = src.customer_id AND tgt.is_current = true

            -- Attribute change: expire old row
            WHEN MATCHED AND tgt._row_hash != src._row_hash
              AND src.op != 'D'
            THEN UPDATE SET
              tgt.is_current  = false,
              tgt._valid_to   = src._valid_from

            -- Delete: mark as deleted
            WHEN MATCHED AND src.op = 'D'
            THEN UPDATE SET
              tgt.is_current  = false,
              tgt._valid_to   = src._valid_from,
              tgt.is_deleted  = true

            -- New record or changed record: insert new version
            WHEN NOT MATCHED AND src.op != 'D'
            THEN INSERT *
        """)

        # Also insert new version rows when an UPDATE caused an expire above
        # (The MERGE above only updates the old row; we need to INSERT the new version)
        new_versions = spark.sql(f"""
            SELECT src.* FROM _silver_customers_staging src
            INNER JOIN {settings.SILVER_CUSTOMERS} tgt
              ON tgt.customer_id = src.customer_id
             AND tgt.is_current  = false
             AND tgt._valid_to   = src._valid_from
            WHERE src.op = 'U'
        """)
        if new_versions.count() > 0:
            new_versions.withColumn("is_current", F.lit(True)) \
                        .write.format("delta").mode("append").saveAsTable(
                            settings.SILVER_CUSTOMERS)

        metrics = spark.sql(f"DESCRIBE HISTORY {settings.SILVER_CUSTOMERS} LIMIT 1")
        inserted = metrics.select(
            F.get_json_object("operationMetrics", "$.numTargetRowsInserted")
        ).collect()[0][0]
        return int(inserted or 0)

    # ── STEP 6: Quarantine writer ─────────────────────

    def _write_quarantine(self, df: DataFrame):
        if df is None or df.count() == 0:
            return
        (df
            .withColumn("_quarantine_ts", F.lit(datetime.utcnow().isoformat()))
            .withColumn("_source_layer",  F.lit("silver_customers"))
            .write.format("delta").mode("append")
            .option("mergeSchema", "true")
            .save(f"{settings.QUARANTINE_PATH}/customers")
        )

    # ── PUBLIC: run() ─────────────────────────────────

    def run(self) -> dict:
        t0 = datetime.utcnow()

        bronze_df = self._load_bronze()
        if bronze_df.count() == 0:
            self.logger.info("No new Bronze data for customers. Skipping.")
            return {"status": "SKIPPED", "rows": 0}

        clean_df, quarantine_df = self._cleanse(bronze_df)
        self._write_quarantine(quarantine_df)

        deduped_df   = self._dedup(clean_df)
        validated_df = self._run_dq(deduped_df)

        inserted = self._apply_scd2(validated_df)

        # Save checkpoint only after successful write
        _save_checkpoint(self.spark,
                         f"{settings.CHECKPOINT_PATH}/silver_customers",
                         self._new_checkpoint_ts)

        duration = (datetime.utcnow() - t0).total_seconds()
        stats = {
            "status"      : "SUCCESS",
            "rows_inserted": inserted,
            "duration_s"  : duration,
        }
        self.logger.info("silver_customers complete", extra=stats)
        return stats
