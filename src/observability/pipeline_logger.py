"""
pipeline_logger.py — Structured pipeline logger.

Design principle: Observability as data.
  • Every log event is persisted to a Delta table.
  • Pipeline health can be queried with SQL, not just read from log files.
  • Supports alerting via scheduled SQL queries (Databricks SQL Alerts).

Decision:
  Problem : Traditional file-based logs are hard to aggregate across runs
            and impossible to query for trends (e.g., "DQ failure rate over 30 days").
  Solution: Write structured logs to Delta. Each log row has: pipeline,
            batch_id, level, message, extra_json, logged_at.
  Trade-off: Small write overhead per log call.
  Impact   : Full operational visibility without external log aggregation tools.
             Queryable SLA metrics, anomaly detection, and alerting from SQL.
"""

import json
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings


class PipelineLogger:

    LEVELS = {"DEBUG": 0, "INFO": 1, "WARN": 2, "ERROR": 3}

    def __init__(self, spark: SparkSession, pipeline: str,
                 batch_id: str = None, min_level: str = "INFO"):
        self.spark    = spark
        self.pipeline = pipeline
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.min_level = self.LEVELS.get(min_level, 1)
        self._init_table()

    def _init_table(self):
        self.spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.LOGS_DB}")
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {settings.LOGS_PIPELINE} (
                logged_at  TIMESTAMP,
                pipeline   STRING,
                batch_id   STRING,
                level      STRING,
                message    STRING,
                extra_json STRING
            )
            USING DELTA
            LOCATION '{settings.LOGS_PATH}/pipeline'
            PARTITIONED BY (pipeline)
        """)

    def _write(self, level: str, message: str, extra: dict = None):
        if self.LEVELS.get(level, 0) < self.min_level:
            return
        # Also print to Databricks notebook output
        ts = datetime.utcnow().isoformat()
        print(f"[{ts}] [{level}] [{self.pipeline}] {message}")

        row = [(
            datetime.utcnow(),
            self.pipeline,
            self.batch_id,
            level,
            message,
            json.dumps(extra or {}),
        )]
        try:
            (self.spark.createDataFrame(
                row,
                "logged_at TIMESTAMP, pipeline STRING, batch_id STRING, "
                "level STRING, message STRING, extra_json STRING"
             )
             .write.format("delta").mode("append")
             .saveAsTable(settings.LOGS_PIPELINE))
        except Exception as e:
            # Never let logging break the pipeline
            print(f"[LOGGER_ERROR] Failed to write log: {e}")

    def debug(self, message: str, extra: dict = None):
        self._write("DEBUG", message, extra)

    def info(self, message: str, extra: dict = None):
        self._write("INFO", message, extra)

    def warn(self, message: str, extra: dict = None):
        self._write("WARN", message, extra)

    def error(self, message: str, extra: dict = None):
        self._write("ERROR", message, extra)
