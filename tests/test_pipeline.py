"""
test_pipeline.py — Unit and integration tests for Customer 360 pipeline.

Run locally with:
    pip install pyspark==3.5.0 delta-spark==3.1.0 pytest
    pytest tests/test_pipeline.py -v

On Databricks: run as a notebook or attach to a cluster.
"""

import os
import sys
import tempfile
import pytest
from datetime import datetime

# ── PySpark test setup ──────────────────────────────────────────
os.environ["C360_BASE_PATH"] = tempfile.mkdtemp()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Initialize local Spark with Delta for testing
@pytest.fixture(scope="session")
def spark():
    spark = (SparkSession.builder
        .master("local[2]")
        .appName("c360_tests")
        .config("spark.jars.packages",
                "io.delta:delta-core_2.12:2.4.0")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ────────────────────────────────────────────────────────────────
# TEST: Deterministic Deduplication
# ────────────────────────────────────────────────────────────────

def test_deterministic_dedup(spark):
    """
    Given: same customer_id appears 3 times with different updated_at.
    Expect: only the latest row survives.
    """
    from pyspark.sql import Window

    data = [
        ("C001", "Alice",   "2024-01-01T10:00:00"),
        ("C001", "Alice B", "2024-01-02T10:00:00"),   # ← should survive
        ("C001", "Alice C", "2024-01-01T09:00:00"),
    ]
    df = spark.createDataFrame(data, ["customer_id", "name", "updated_at"])
    df = df.withColumn("updated_at", F.to_timestamp("updated_at"))

    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    result = (df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn"))

    assert result.count() == 1
    assert result.collect()[0]["name"] == "Alice B"


# ────────────────────────────────────────────────────────────────
# TEST: Out-of-order event detection
# ────────────────────────────────────────────────────────────────

def test_out_of_order_detection(spark):
    """
    Given: events where event_timestamp is 60h before server_timestamp.
    Expect: those events are flagged when tolerance is 48h.
    """
    from datetime import timedelta

    now = datetime.utcnow()
    data = [
        ("E001", now.isoformat(),
         now.isoformat()),                          # lag=0h → clean
        ("E002", (now - timedelta(hours=10)).isoformat(),
         now.isoformat()),                          # lag=10h → clean
        ("E003", (now - timedelta(hours=60)).isoformat(),
         now.isoformat()),                          # lag=60h → quarantine
    ]
    df = spark.createDataFrame(data,
         ["event_id", "event_timestamp", "server_timestamp"])
    df = (df
        .withColumn("event_timestamp",  F.to_timestamp("event_timestamp"))
        .withColumn("server_timestamp", F.to_timestamp("server_timestamp"))
        .withColumn("_lag_hours",
            (F.unix_timestamp("server_timestamp") -
             F.unix_timestamp("event_timestamp")) / 3600.0)
    )

    TOLERANCE = 48
    clean     = df.filter(F.col("_lag_hours") <= TOLERANCE)
    quarantine= df.filter(F.col("_lag_hours") >  TOLERANCE)

    assert clean.count()      == 2
    assert quarantine.count() == 1
    assert quarantine.collect()[0]["event_id"] == "E003"


# ────────────────────────────────────────────────────────────────
# TEST: CDC operation priority (D > U > I)
# ────────────────────────────────────────────────────────────────

def test_cdc_op_priority(spark):
    """
    Same customer_id arrives with I, U, D ops at same timestamp.
    D should win (delete takes precedence over update/insert).
    """
    from pyspark.sql import Window

    data = [
        ("C001", "Alice",   "I", "2024-01-01T10:00:00"),
        ("C001", "Alice U", "U", "2024-01-01T10:00:00"),
        ("C001", None,      "D", "2024-01-01T10:00:00"),
    ]
    df = spark.createDataFrame(data, ["customer_id", "name", "op", "updated_at"])
    df = df.withColumn("updated_at", F.to_timestamp("updated_at"))

    op_rank = (F.when(F.col("op") == "D", 3)
                .when(F.col("op") == "U", 2)
                .otherwise(1))
    df = df.withColumn("_op_rank", op_rank)

    w = Window.partitionBy("customer_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("_op_rank").desc()
    )
    result = (df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_op_rank"))

    assert result.count() == 1
    assert result.collect()[0]["op"] == "D"


# ────────────────────────────────────────────────────────────────
# TEST: Data Quality — null check
# ────────────────────────────────────────────────────────────────

def test_dq_null_check_error_severity(spark):
    """
    DQ ERROR on null customer_id should remove bad rows.
    """
    data = [
        ("C001", "Alice"),
        (None,   "Bob"),    # ← should be quarantined
        ("C003", "Carol"),
    ]
    df = spark.createDataFrame(data, ["customer_id", "name"])

    total  = df.count()
    failed = df.filter(F.col("customer_id").isNull()).count()
    rate   = failed / total

    # ERROR severity: threshold is 5%
    threshold = 0.05
    clean     = df.filter(F.col("customer_id").isNotNull())
    quarantine= df.filter(F.col("customer_id").isNull())

    assert clean.count()      == 2
    assert quarantine.count() == 1
    assert rate > 0            # failure detected


# ────────────────────────────────────────────────────────────────
# TEST: Surrogate key determinism
# ────────────────────────────────────────────────────────────────

def test_surrogate_key_determinism(spark):
    """
    Same (customer_id, valid_from) → same surrogate key across runs.
    """
    data = [("C001", "2024-01-01 10:00:00")]
    df   = spark.createDataFrame(data, ["customer_id", "valid_from"])
    df   = df.withColumn("valid_from", F.to_timestamp("valid_from"))

    sk1 = (df
        .withColumn("sk", F.md5(F.concat_ws("|", "customer_id", F.col("valid_from").cast("string"))))
        .collect()[0]["sk"])

    # Run again — same inputs → same MD5
    sk2 = (df
        .withColumn("sk", F.md5(F.concat_ws("|", "customer_id", F.col("valid_from").cast("string"))))
        .collect()[0]["sk"])

    assert sk1 == sk2
    assert len(sk1) == 32  # MD5 hex length


# ────────────────────────────────────────────────────────────────
# TEST: Idempotency — running pipeline twice yields same result
# ────────────────────────────────────────────────────────────────

def test_idempotency_via_record_hash(spark):
    """
    MERGE ON (id, record_hash): inserting same data twice → count unchanged.
    This validates the core idempotency mechanism.
    """
    import tempfile, shutil
    path = tempfile.mkdtemp()

    data = [("C001", "Alice", "alice@test.com")]
    schema = "customer_id STRING, name STRING, email STRING"
    df = spark.createDataFrame(data, schema)
    df = df.withColumn("_record_hash", F.md5(F.concat_ws("|", "customer_id", "name", "email")))

    # First write
    df.write.format("delta").mode("overwrite").save(path)
    count_first = spark.read.format("delta").load(path).count()

    # "Re-ingest" same data
    df.createOrReplaceTempView("_src")
    spark.sql(f"""
        MERGE INTO delta.`{path}` AS tgt
        USING _src AS src
        ON tgt.customer_id = src.customer_id
        AND tgt._record_hash = src._record_hash
        WHEN NOT MATCHED THEN INSERT *
    """)
    count_second = spark.read.format("delta").load(path).count()

    assert count_first == count_second == 1  # no duplicate inserted
    shutil.rmtree(path)


# ────────────────────────────────────────────────────────────────
# TEST: Data generator produces expected output
# ────────────────────────────────────────────────────────────────

def test_data_generator():
    import subprocess, os, csv, tempfile

    out_dir = tempfile.mkdtemp()
    result = subprocess.run(
        ["python", "data/generator/generate_data.py",
         "--output_dir", out_dir, "--customers", "10",
         "--orders", "20", "--events", "30", "--marketing", "10",
         "--batches", "1"],
        capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr

    csv_path = f"{out_dir}/batch_0/customers/customers.csv"
    assert os.path.exists(csv_path)

    with open(csv_path) as f:
        rows = list(csv.DictReader(f))

    # Should have at least 10 rows (one duplicate injected)
    assert len(rows) >= 10

    # Every row has customer_id and op
    for row in rows:
        assert row["customer_id"]
        assert row["op"] in ("I", "U", "D")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
