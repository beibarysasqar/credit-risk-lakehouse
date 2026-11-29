"""Publish the expectation results of the pipeline for data-quality reporting.

Merges the counters of every update in the pipeline event log into
``monitoring.expectation_result``, an ordinary Delta table owned by this job. A rerun adds only
the updates that have happened since.

Usage (wheel entry point ``dq_report``):
    dq_report --catalog <catalog>
"""

import argparse

from pyspark.sql import DataFrame, SparkSession

from credit_risk.common.config import (
    EVENT_LOG_ANCHOR_TABLE,
    EXPECTATION_RESULT_KEY,
    EXPECTATION_RESULT_TABLE,
)
from credit_risk.transformations.quality import expectation_results


def merge_results(results: DataFrame, table: str) -> None:
    same_key = " AND ".join(f"t.{column} <=> s.{column}" for column in EXPECTATION_RESULT_KEY)
    results.createOrReplaceTempView("new_results")
    # The log can hold only a part of the events of an update, so stored counters never shrink.
    results.sparkSession.sql(
        f"""
        MERGE INTO {table} t USING new_results s ON {same_key}
        WHEN MATCHED AND s.passed_records + s.failed_records >= t.passed_records + t.failed_records
          THEN UPDATE SET passed_records = s.passed_records,
                          failed_records = s.failed_records,
                          pass_rate = s.pass_rate
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    table = f"{args.catalog}.{EXPECTATION_RESULT_TABLE}"
    events = spark.sql(f"SELECT * FROM event_log(TABLE({args.catalog}.{EVENT_LOG_ANCHOR_TABLE}))")
    results = expectation_results(events)

    if spark.catalog.tableExists(table):
        merge_results(results, table)
    else:
        results.writeTo(table).using("delta").clusterBy("update_id").create()

    # Violations of the latest update, as a run summary.
    spark.sql(
        f"""
        SELECT dataset, expectation, passed_records, failed_records, pass_rate
        FROM {table}
        WHERE update_ts = (SELECT max(update_ts) FROM {table}) AND failed_records > 0
        ORDER BY dataset, expectation
        """
    ).show(100, truncate=False)


if __name__ == "__main__":
    main()
