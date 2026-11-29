from pyspark.sql import SparkSession

from credit_risk.jobs.validation_snapshot import _write_snapshot


def test_retry_replaces_only_its_own_snapshot(spark: SparkSession) -> None:
    table = "default.snapshot_retry"
    spark.sql(f"CREATE TABLE {table} (snapshot_id STRING, sk_id_curr INT) USING delta")
    first = spark.createDataFrame([("1", 10), ("1", 11)], "snapshot_id STRING, sk_id_curr INT")
    second = spark.createDataFrame([("2", 10), ("2", 11)], first.schema)

    _write_snapshot(spark, first, table, "1", ["snapshot_id"])
    _write_snapshot(spark, second, table, "2", ["snapshot_id"])
    _write_snapshot(spark, second, table, "2", ["snapshot_id"])

    rows = sorted(tuple(row) for row in spark.read.table(table).collect())
    assert rows == [("1", 10), ("1", 11), ("2", 10), ("2", 11)]
