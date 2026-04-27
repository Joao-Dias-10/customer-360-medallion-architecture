"""
silver_events.py — Bronze → Silver for the behavioral events domain.

Key concerns:
  • Out-of-order events: event_timestamp can be days before server_timestamp.
    Events beyond tolerance window go to quarantine (not discarded).
  • High cardinality: event volume is 10–100× orders volume.
    Partitioned by event_date for efficient partition pruning.
  • Dedup: same event_id can arrive in multiple batches.
"""

from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger
from src.transformations.silver.data_quality import DataQualityChecker


class SilverEvents:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="silver_events",
                                       batch_id=self.batch_id)
        self.dq       = DataQualityChecker(spark, self.logger)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.SILVER_DB}")

    def _load_incremental_bronze(self) -> DataFrame:
        ckpt_path = f"{settings.CHECKPOINT_PATH}/silver_events"
        try:
            last_ts = self.spark.read.format("delta").load(ckpt_path) \
                          .collect()[0]["last_processed_ts"]
        except Exception:
            last_ts = "1970-01-01T00:00:00"
        self._ckpt_path = ckpt_path
        self._new_ts    = datetime.utcnow().isoformat()
        return (self.spark.read.format("delta")
                .table(settings.BRONZE_EVENTS)
                .filter(F.col("_load_ts") > last_ts))

    def _handle_out_of_order(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        """
        Decision framework:
          • event_timestamp vs server_timestamp lag ≤ tolerance → accept.
          • lag > tolerance → quarantine with reason 'out_of_order_event'.

        Why quarantine instead of discard?
          These events may be legitimate (mobile apps with poor connectivity).
          A data analyst can decide whether to include them in reprocessing.
          Silent discard would cause unexplained metric drops.
        """
        df = df.withColumn("event_timestamp",
                           F.to_timestamp(F.col("event_timestamp"))) \
               .withColumn("server_timestamp",
                           F.to_timestamp(F.col("server_timestamp")))

        tolerance_hours = settings.OUT_OF_ORDER_TOLERANCE_HOURS
        df = df.withColumn("_lag_hours",
            (F.unix_timestamp("server_timestamp") -
             F.unix_timestamp("event_timestamp")) / 3600.0)

        quarantine = df.filter(
            F.col("_lag_hours") > tolerance_hours
        ).withColumn("_quarantine_reason", F.lit("out_of_order_event"))

        clean = df.filter(
            F.col("_lag_hours").isNull() |
            (F.col("_lag_hours") <= tolerance_hours)
        ).drop("_lag_hours")

        oo_count = quarantine.count()
        if oo_count > 0:
            self.logger.warn(
                f"Out-of-order events quarantined: {oo_count} "
                f"(tolerance: {tolerance_hours}h)"
            )

        return clean, quarantine

    def _cleanse(self, df: DataFrame) -> DataFrame:
        return (df
            .withColumn("event_date",
                        F.to_date(F.col("event_timestamp")))
            .withColumn("event_type",
                        F.lower(F.trim(F.col("event_type"))))
            .withColumn("channel",
                        F.lower(F.trim(F.col("channel"))))
            .withColumn("device",
                        F.lower(F.trim(F.col("device"))))
        )

    def _dedup(self, df: DataFrame) -> DataFrame:
        w = Window.partitionBy("event_id").orderBy(F.col("_load_ts").desc())
        return (df
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn"))

    def _run_dq(self, df: DataFrame) -> DataFrame:
        rules = [
            {"column": "event_id",        "check": "not_null", "severity": "ERROR"},
            {"column": "customer_id",     "check": "not_null", "severity": "ERROR"},
            {"column": "event_timestamp", "check": "not_null", "severity": "ERROR"},
            {"column": "event_type",      "check": "not_null", "severity": "WARN"},
        ]
        return self.dq.run(df, table=settings.SILVER_EVENTS, rules=rules)

    def _upsert_silver(self, df: DataFrame) -> int:
        target_path = f"{settings.SILVER_PATH}/events"
        try:
            self.spark.read.format("delta").load(target_path)
        except Exception:
            (df.limit(0)
               .write.format("delta")
               .partitionBy("event_date")
               .save(target_path))
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {settings.SILVER_EVENTS}
                USING DELTA LOCATION '{target_path}'
            """)

        df.createOrReplaceTempView("_silver_events_staging")
        self.spark.sql(f"""
            MERGE INTO {settings.SILVER_EVENTS} AS tgt
            USING _silver_events_staging AS src
            ON tgt.event_id = src.event_id
            WHEN NOT MATCHED THEN INSERT *
        """)
        metrics = self.spark.sql(
            f"DESCRIBE HISTORY {settings.SILVER_EVENTS} LIMIT 1")
        val = metrics.select(
            F.get_json_object("operationMetrics", "$.numTargetRowsInserted")
        ).collect()[0][0]
        return int(val or 0)

    def _write_quarantine(self, df: DataFrame):
        if df.count() == 0:
            return
        (df.withColumn("_quarantine_ts", F.lit(datetime.utcnow().isoformat()))
           .write.format("delta").mode("append")
           .option("mergeSchema", "true")
           .save(f"{settings.QUARANTINE_PATH}/events"))

    def run(self) -> dict:
        t0         = datetime.utcnow()
        bronze_df  = self._load_incremental_bronze()
        if bronze_df.count() == 0:
            return {"status": "SKIPPED", "rows": 0}

        clean_df, oo_quarantine = self._handle_out_of_order(bronze_df)
        self._write_quarantine(oo_quarantine)

        clean_df  = self._cleanse(clean_df)
        deduped   = self._dedup(clean_df)
        validated = self._run_dq(deduped)
        inserted  = self._upsert_silver(validated)

        chk = self.spark.createDataFrame([(self._new_ts,)], ["last_processed_ts"])
        chk.write.format("delta").mode("overwrite").save(self._ckpt_path)

        duration = (datetime.utcnow() - t0).total_seconds()
        return {"status": "SUCCESS", "rows_inserted": inserted, "duration_s": duration}
