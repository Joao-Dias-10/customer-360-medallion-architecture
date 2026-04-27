"""
silver_orders.py — Bronze → Silver for the orders domain.

Key concerns handled here:
  • Deduplication: same order_id can appear multiple times (retries, re-uploads).
  • Out-of-order protection: not applicable for orders (orders don't arrive OOO),
    but we validate order_date is not in the future.
  • Type casting: unit_price, quantity, total_amount must be numerics.
  • Referential softness: we do NOT enforce FK to customers here;
    Silver is a cleansed staging layer, not a constrained OLTP DB.
    FK validation happens in Gold aggregation and is surfaced as a DQ metric.
"""

from datetime import datetime
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger
from src.transformations.silver.data_quality import DataQualityChecker


class SilverOrders:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="silver_orders",
                                       batch_id=self.batch_id)
        self.dq       = DataQualityChecker(spark, self.logger)
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.SILVER_DB}")

    def _load_incremental_bronze(self) -> DataFrame:
        ckpt_path = f"{settings.CHECKPOINT_PATH}/silver_orders"
        try:
            ckpt_df  = self.spark.read.format("delta").load(ckpt_path)
            last_ts  = ckpt_df.collect()[0]["last_processed_ts"]
        except Exception:
            last_ts  = "1970-01-01T00:00:00"

        self._ckpt_path = ckpt_path
        self._new_ts    = datetime.utcnow().isoformat()

        return (self.spark.read.format("delta")
                .table(settings.BRONZE_ORDERS)
                .filter(F.col("_load_ts") > last_ts))

    def _cleanse(self, df: DataFrame) -> tuple[DataFrame, DataFrame]:
        df = (df
            .withColumn("order_date",   F.to_date(F.col("order_date")))
            .withColumn("unit_price",   F.col("unit_price").cast("double"))
            .withColumn("total_amount", F.col("total_amount").cast("double"))
            .withColumn("quantity",     F.col("quantity").cast("int"))
        )

        # Validate: order_date must not be in the future
        today = F.current_date()
        future_orders = df.filter(F.col("order_date") > today).withColumn(
            "_quarantine_reason", F.lit("order_date_in_future")
        )
        df = df.filter(
            F.col("order_id").isNotNull() &
            (F.col("order_date") <= today)
        )
        return df, future_orders

    def _dedup(self, df: DataFrame) -> DataFrame:
        """
        Deterministic dedup: for same order_id keep the row with
        latest _load_ts. This handles re-deliveries of the same file.
        """
        w = Window.partitionBy("order_id").orderBy(F.col("_load_ts").desc())
        return (df
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn"))

    def _run_dq(self, df: DataFrame) -> DataFrame:
        rules = [
            {"column": "order_id",    "check": "not_null", "severity": "ERROR"},
            {"column": "customer_id", "check": "not_null", "severity": "ERROR"},
            {"column": "total_amount","check": "positive", "severity": "WARN"},
            {"column": "status",      "check": "allowed_values",
             "values": ["completed","cancelled","returned","pending"],
             "severity": "WARN"},
        ]
        return self.dq.run(df, table=settings.SILVER_ORDERS, rules=rules)

    def _upsert_silver(self, df: DataFrame) -> int:
        target_path = f"{settings.SILVER_PATH}/orders"
        try:
            self.spark.read.format("delta").load(target_path)
        except Exception:
            (df.limit(0)
               .write.format("delta")
               .partitionBy("order_date")
               .save(target_path))
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {settings.SILVER_ORDERS}
                USING DELTA LOCATION '{target_path}'
            """)

        df.createOrReplaceTempView("_silver_orders_staging")
        self.spark.sql(f"""
            MERGE INTO {settings.SILVER_ORDERS} AS tgt
            USING _silver_orders_staging AS src
            ON tgt.order_id = src.order_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        metrics = self.spark.sql(
            f"DESCRIBE HISTORY {settings.SILVER_ORDERS} LIMIT 1")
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
           .save(f"{settings.QUARANTINE_PATH}/orders"))

    def run(self) -> dict:
        t0 = datetime.utcnow()
        bronze_df = self._load_incremental_bronze()
        if bronze_df.count() == 0:
            return {"status": "SKIPPED", "rows": 0}

        clean_df, quarantine_df = self._cleanse(bronze_df)
        self._write_quarantine(quarantine_df)
        deduped    = self._dedup(clean_df)
        validated  = self._run_dq(deduped)
        inserted   = self._upsert_silver(validated)

        # Persist checkpoint
        chk = self.spark.createDataFrame(
            [(self._new_ts,)], ["last_processed_ts"])
        chk.write.format("delta").mode("overwrite").save(self._ckpt_path)

        duration = (datetime.utcnow() - t0).total_seconds()
        return {"status": "SUCCESS", "rows_inserted": inserted, "duration_s": duration}
