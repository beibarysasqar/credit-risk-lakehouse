"""Data-quality helpers: quarantine of Silver rows and expectation results of the pipeline."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# details.flow_progress.data_quality.expectations of a pipeline event, as reported by Lakeflow.
_EXPECTATIONS_PATH = "$.flow_progress.data_quality.expectations"
_EXPECTATIONS_TYPE = (
    "array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>"
)


def quarantine_rows(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    """Rows that break at least one rule (null counts as broken), with ``_failed_rules``."""
    failed = [
        F.when(~F.coalesce(F.expr(condition), F.lit(False)), F.lit(name))
        for name, condition in sorted(rules.items())
    ]
    return df.withColumn("_failed_rules", F.array_compact(F.array(*failed))).filter(
        F.size("_failed_rules") > 0
    )


def expectation_results(events: DataFrame) -> DataFrame:
    """One row per ``update_id`` x ``dataset`` x ``expectation`` from the pipeline event log.

    A flow can report its counters in several events, so they are summed.
    """
    expectations = F.from_json(F.get_json_object("details", _EXPECTATIONS_PATH), _EXPECTATIONS_TYPE)
    events = events.select(
        F.col("origin.update_id").alias("update_id"), "timestamp", "event_type", "details"
    ).filter(F.col("update_id").isNotNull())
    # The start of an update is its first event of any type.
    events = events.withColumn(
        "update_ts", F.min("timestamp").over(Window.partitionBy("update_id"))
    )

    counters = events.filter(F.col("event_type") == "flow_progress").select(
        "update_id", "update_ts", F.explode(expectations).alias("e")
    )
    results = counters.groupBy(
        "update_id", F.col("e.dataset").alias("dataset"), F.col("e.name").alias("expectation")
    ).agg(
        F.first("update_ts").alias("update_ts"),
        F.sum("e.passed_records").alias("passed_records"),
        F.sum("e.failed_records").alias("failed_records"),
    )
    evaluated = F.col("passed_records") + F.col("failed_records")
    return results.withColumn(
        "pass_rate", F.when(evaluated > 0, F.col("passed_records") / evaluated)
    )
