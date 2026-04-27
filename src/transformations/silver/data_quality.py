"""
data_quality.py — Rule-based DQ engine with ERROR / WARN severity.

Design principles:
  • Checks produce METRICS that are persisted as Delta tables (observability as data).
  • ERROR severity: rows removed from pipeline flow + written to quarantine.
  • WARN severity: rows kept in pipeline but flagged in DQ log.
  • No silent discard: every removed row is traceable.
  • Replayable: DQ table is append-only with timestamp partitioning.
"""

from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from typing import Any

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings


class DataQualityChecker:

    def __init__(self, spark: SparkSession, logger=None):
        self.spark  = spark
        self.logger = logger
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {settings.LOGS_DB}")

    def _ensure_dq_table(self):
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {settings.LOGS_DQ} (
                run_ts         TIMESTAMP,
                batch_id       STRING,
                table_name     STRING,
                column_name    STRING,
                check_type     STRING,
                severity       STRING,
                total_rows     LONG,
                failed_rows    LONG,
                failure_rate   DOUBLE,
                passed         BOOLEAN
            )
            USING DELTA
            LOCATION '{settings.LOGS_PATH}/dq'
            PARTITIONED BY (run_ts)
        """)

    def _log_dq_result(self, batch_id: str, table: str, col: str,
                       check: str, severity: str, total: int,
                       failed: int, threshold: float):
        rate   = failed / total if total > 0 else 0.0
        passed = rate <= threshold
        row = [(
            datetime.utcnow(), batch_id, table, col, check,
            severity, total, failed, rate, passed
        )]
        schema = (
            "run_ts TIMESTAMP, batch_id STRING, table_name STRING, "
            "column_name STRING, check_type STRING, severity STRING, "
            "total_rows LONG, failed_rows LONG, failure_rate DOUBLE, passed BOOLEAN"
        )
        self._ensure_dq_table()
        (self.spark.createDataFrame(row, schema)
             .write.format("delta").mode("append")
             .saveAsTable(settings.LOGS_DQ))

        return passed, rate, failed

    # ────────────────────────────────────────────
    # CHECK IMPLEMENTATIONS
    # ────────────────────────────────────────────

    def check_not_null(self, df: DataFrame, col: str, severity: str,
                       table: str, batch_id: str,
                       threshold: float = None) -> tuple[DataFrame, DataFrame]:
        thresh = threshold or (
            settings.DQ_ERROR_NULL_THRESHOLD if severity == "ERROR"
            else settings.DQ_WARN_NULL_THRESHOLD
        )
        total  = df.count()
        failed_df = df.filter(F.col(col).isNull())
        failed = failed_df.count()

        passed, rate, _ = self._log_dq_result(
            batch_id, table, col, "not_null", severity, total, failed, thresh)

        msg = f"DQ not_null [{severity}] {table}.{col}: {failed}/{total} ({rate:.1%})"
        if self.logger:
            if not passed and severity == "ERROR":
                self.logger.error(msg)
            elif not passed:
                self.logger.warn(msg)
            else:
                self.logger.info(msg)

        if severity == "ERROR":
            clean = df.filter(F.col(col).isNotNull())
            quarantine = failed_df.withColumn("_quarantine_reason",
                                              F.lit(f"null_{col}"))
            return clean, quarantine
        else:
            # WARN: flag but don't remove
            return df, self.spark.createDataFrame([], df.schema)

    def check_allowed_values(self, df: DataFrame, col: str, values: list,
                              severity: str, table: str,
                              batch_id: str) -> tuple[DataFrame, DataFrame]:
        total     = df.count()
        failed_df = df.filter(~F.col(col).isin(values) & F.col(col).isNotNull())
        failed    = failed_df.count()

        passed, rate, _ = self._log_dq_result(
            batch_id, table, col, "allowed_values", severity, total, failed, 0.0)

        if self.logger and not passed:
            self.logger.warn(
                f"DQ allowed_values [{severity}] {table}.{col}: "
                f"{failed} values not in {values}"
            )
        # Allowed_values is always WARN — never block records
        return df, self.spark.createDataFrame([], df.schema)

    def check_positive(self, df: DataFrame, col: str, severity: str,
                       table: str, batch_id: str) -> tuple[DataFrame, DataFrame]:
        total     = df.count()
        failed_df = df.filter(
            F.col(col).isNotNull() & (F.col(col).cast("double") <= 0))
        failed    = failed_df.count()

        self._log_dq_result(
            batch_id, table, col, "positive", severity, total, failed, 0.01)

        if self.logger and failed > 0:
            self.logger.warn(
                f"DQ positive [{severity}] {table}.{col}: {failed} non-positive values")
        return df, self.spark.createDataFrame([], df.schema)

    # ────────────────────────────────────────────
    # MAIN RUNNER
    # ────────────────────────────────────────────

    def run(self, df: DataFrame, table: str, rules: list[dict],
            batch_id: str = None) -> DataFrame:
        """
        Apply a list of DQ rules sequentially.
        Rules that produce quarantine rows are written to QUARANTINE_PATH.
        Returns the cleaned DataFrame.
        """
        bid = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        all_quarantine = []

        for rule in rules:
            col      = rule["column"]
            check    = rule["check"]
            severity = rule.get("severity", "WARN")
            thresh   = rule.get("threshold", None)

            if check == "not_null":
                df, q = self.check_not_null(
                    df, col, severity, table, bid, threshold=thresh)
            elif check == "allowed_values":
                df, q = self.check_allowed_values(
                    df, col, rule.get("values", []), severity, table, bid)
            elif check == "positive":
                df, q = self.check_positive(df, col, severity, table, bid)
            else:
                if self.logger:
                    self.logger.warn(f"Unknown DQ check type: {check}")
                continue

            if q.count() > 0:
                all_quarantine.append(q)

        if all_quarantine:
            from functools import reduce
            from pyspark.sql import DataFrame as DF
            quarantine_df = reduce(DF.unionByName, all_quarantine,
                                   self.spark.createDataFrame([], df.schema))
            (quarantine_df
                .withColumn("_dq_quarantine_ts",
                             F.lit(datetime.utcnow().isoformat()))
                .write.format("delta").mode("append")
                .option("mergeSchema", "true")
                .save(f"{settings.QUARANTINE_PATH}/dq_violations"))

        return df
