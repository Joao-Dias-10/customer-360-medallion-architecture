"""
silver_marketing.py — Bronze → Silver for the marketing domain.
"""

from datetime import datetime
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger
from src.transformations.silver.data_quality import DataQualityChecker


class SilverMarketing:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="silver_marketing",
                                       batch_id=self.batch_id)
        self.dq       = DataQualityChecker(spark, self.logger)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.SILVER_DB}")

    def _load_incremental_bronze(self) -> DataFrame:
        ckpt_path = f"{settings.CHECKPOINT_PATH}/silver_marketing"
        try:
            last_ts = self.spark.read.format("delta").load(ckpt_path) \
                          .collect()[0]["last_processed_ts"]
        except Exception:
            last_ts = "1970-01-01T00:00:00"
        self._ckpt_path = ckpt_path
        self._new_ts    = datetime.utcnow().isoformat()
        return (self.spark.read.format("delta")
                .table(settings.BRONZE_MARKETING)
                .filter(F.col("_load_ts") > last_ts))

    def _cleanse(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        for col in ["sent_at", "opened_at", "clicked_at", "converted_at"]:
            df = df.withColumn(col, F.to_timestamp(F.col(col)))

        df = df.withColumn("channel",    F.lower(F.trim(F.col("channel"))))
        df = df.withColumn("campaign_id",F.upper(F.trim(F.col("campaign_id"))))

        quarantine = df.filter(
            F.col("interaction_id").isNull() | F.col("customer_id").isNull()
        ).withColumn("_quarantine_reason", F.lit("null_pk"))
        clean = df.filter(
            F.col("interaction_id").isNotNull() & F.col("customer_id").isNotNull()
        )
        return clean, quarantine

    def _dedup(self, df: DataFrame) -> DataFrame:
        w = Window.partitionBy("interaction_id").orderBy(F.col("_load_ts").desc())
        return (df.withColumn("_rn", F.row_number().over(w))
                  .filter(F.col("_rn") == 1).drop("_rn"))

    def _run_dq(self, df: DataFrame) -> DataFrame:
        rules = [
            {"column": "interaction_id", "check": "not_null", "severity": "ERROR"},
            {"column": "customer_id",    "check": "not_null", "severity": "ERROR"},
            {"column": "campaign_id",    "check": "not_null", "severity": "WARN"},
            {"column": "channel",        "check": "allowed_values",
             "values": ["email","sms","push","display"],
             "severity": "WARN"},
        ]
        return self.dq.run(df, table=settings.SILVER_MARKETING, rules=rules)

    def _upsert_silver(self, df: DataFrame) -> int:
        target_path = f"{settings.SILVER_PATH}/marketing"
        try:
            self.spark.read.format("delta").load(target_path)
        except Exception:
            (df.limit(0).write.format("delta")
               .partitionBy("channel").save(target_path))
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {settings.SILVER_MARKETING}
                USING DELTA LOCATION '{target_path}'
            """)

        df.createOrReplaceTempView("_silver_marketing_staging")
        self.spark.sql(f"""
            MERGE INTO {settings.SILVER_MARKETING} AS tgt
            USING _silver_marketing_staging AS src
            ON tgt.interaction_id = src.interaction_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        metrics = self.spark.sql(
            f"DESCRIBE HISTORY {settings.SILVER_MARKETING} LIMIT 1")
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
           .save(f"{settings.QUARANTINE_PATH}/marketing"))

    def run(self) -> dict:
        t0 = datetime.utcnow()
        bronze_df = self._load_incremental_bronze()
        if bronze_df.count() == 0:
            return {"status": "SKIPPED", "rows": 0}
        clean_df, quarantine_df = self._cleanse(bronze_df)
        self._write_quarantine(quarantine_df)
        deduped   = self._dedup(clean_df)
        validated = self._run_dq(deduped)
        inserted  = self._upsert_silver(validated)
        chk = self.spark.createDataFrame([(self._new_ts,)], ["last_processed_ts"])
        chk.write.format("delta").mode("overwrite").save(self._ckpt_path)
        duration = (datetime.utcnow() - t0).total_seconds()
        return {"status": "SUCCESS", "rows_inserted": inserted, "duration_s": duration}
