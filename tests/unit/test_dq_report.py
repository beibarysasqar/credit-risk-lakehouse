from datetime import datetime

from pyspark.sql import SparkSession

from credit_risk.jobs.dq_report import merge_results

SCHEMA = (
    "update_id STRING, update_ts TIMESTAMP, dataset STRING, expectation STRING, "
    "passed_records BIGINT, failed_records BIGINT, pass_rate DOUBLE"
)
START, LATER = datetime(2026, 1, 1), datetime(2026, 1, 2)


def test_merge_never_replaces_counters_with_smaller_ones(spark: SparkSession) -> None:
    table = "default.dq_merge"
    stored = [
        ("u1", START, "t", "complete", 90, 10, 0.9),
        ("u1", START, "t", "running", 5, 0, 1.0),
    ]
    spark.createDataFrame(stored, SCHEMA).write.format("delta").saveAsTable(table)
    results = [
        # Part of the events has already left the log.
        ("u1", LATER, "t", "complete", 40, 0, 1.0),
        # The update was still running when the job ran before.
        ("u1", LATER, "t", "running", 8, 2, 0.8),
        ("u2", LATER, "t", "complete", 1, 0, 1.0),
    ]

    merge_results(spark.createDataFrame(results, SCHEMA), table)

    rows = {(r.update_id, r.expectation): tuple(r) for r in spark.read.table(table).collect()}
    assert rows["u1", "complete"] == stored[0]
    assert rows["u1", "running"] == ("u1", START, "t", "running", 8, 2, 0.8)
    assert rows["u2", "complete"] == results[2]
    assert len(rows) == 3
