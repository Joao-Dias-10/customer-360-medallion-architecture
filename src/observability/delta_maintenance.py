"""
delta_maintenance.py — OPTIMIZE, VACUUM, and Z-ORDER maintenance jobs.

Design decisions:
  • OPTIMIZE: coalesces small files into 1 GB Parquet files.
    Small files problem is critical in Databricks CE where workers are limited.
    Recommendation: run after each major batch load.

  • VACUUM: removes old file versions beyond retention window.
    Default retention: 7 days (VACUUM_RETAIN_HOURS=168).
    ⚠️ Never vacuum below 7 days if time-travel queries are expected.

  • Z-ORDER: co-locate related data on disk for common access patterns.
    E.g., Z-ORDER BY customer_id on Silver.customers improves point lookups 5–20×.
    Trade-off: Rewrite cost proportional to table size. Run weekly, not on every batch.
"""

from datetime import datetime
from pyspark.sql import SparkSession

import sys
sys.path.insert(0, "/dbfs/FileStore/customer_360")
from config import settings
from src.observability.pipeline_logger import PipelineLogger


class DeltaMaintenance:

    def __init__(self, spark: SparkSession, batch_id: str = None):
        self.spark    = spark
        self.batch_id = batch_id or datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger   = PipelineLogger(spark, pipeline="delta_maintenance",
                                       batch_id=self.batch_id)

    def optimize(self, table: str, zorder_cols: list[str] = None) -> dict:
        self.logger.info(f"OPTIMIZE {table}")
        t0 = datetime.utcnow()
        try:
            if zorder_cols:
                cols = ", ".join(zorder_cols)
                self.spark.sql(f"OPTIMIZE {table} ZORDER BY ({cols})")
                self.logger.info(f"Z-ORDER {table} BY {cols}")
            else:
                self.spark.sql(f"OPTIMIZE {table}")
            duration = (datetime.utcnow() - t0).total_seconds()
            return {"table": table, "status": "OK", "duration_s": duration}
        except Exception as e:
            self.logger.error(f"OPTIMIZE failed for {table}: {e}")
            return {"table": table, "status": "FAILED", "error": str(e)}

    def vacuum(self, table: str,
               retain_hours: int = settings.VACUUM_RETAIN_HOURS) -> dict:
        self.logger.info(f"VACUUM {table} RETAIN {retain_hours}h")
        try:
            self.spark.sql(f"VACUUM {table} RETAIN {retain_hours} HOURS")
            return {"table": table, "status": "OK"}
        except Exception as e:
            self.logger.error(f"VACUUM failed for {table}: {e}")
            return {"table": table, "status": "FAILED", "error": str(e)}

    def run_full_maintenance(self) -> dict:
        """
        Run OPTIMIZE + Z-ORDER on all Silver/Gold tables,
        then VACUUM. Safe to run as a scheduled Databricks job.
        """
        results = {"optimize": [], "vacuum": []}
        t0 = datetime.utcnow()

        # OPTIMIZE with Z-ORDER
        for table, zcols in settings.OPTIMIZE_ZORDER_COLS.items():
            r = self.optimize(table, zcols)
            results["optimize"].append(r)

        # Tables without Z-ORDER (dims are small — OPTIMIZE only)
        for table in [settings.GOLD_DIM_DATE, settings.GOLD_DIM_CHANNEL,
                      settings.GOLD_DIM_CUSTOMER, settings.GOLD_CUSTOMER_360]:
            r = self.optimize(table)
            results["optimize"].append(r)

        # VACUUM all
        all_tables = list(settings.OPTIMIZE_ZORDER_COLS.keys()) + [
            settings.GOLD_DIM_DATE, settings.GOLD_DIM_CHANNEL,
            settings.GOLD_DIM_CUSTOMER, settings.GOLD_FACT_ORDERS,
            settings.GOLD_FACT_EVENTS, settings.GOLD_FACT_MARKETING,
            settings.GOLD_CUSTOMER_360,
        ]
        for table in all_tables:
            r = self.vacuum(table)
            results["vacuum"].append(r)

        duration = (datetime.utcnow() - t0).total_seconds()
        self.logger.info(f"Maintenance complete in {duration:.1f}s")
        return results
