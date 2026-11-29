"""History transformations: point-in-time reads of SCD2 tables and model-validation snapshots.

The validity interval of an SCD2 row (``__START_AT`` inclusive, ``__END_AT`` exclusive, null
while the version is current) is ingestion time: when the lakehouse learned the value, not the
synthetic calendar of ``transformations/calendar.py``.
"""

from datetime import date, datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SCD2_START = "__START_AT"
SCD2_END = "__END_AT"


def scd2_as_of(scd2: DataFrame, ts: datetime) -> DataFrame:
    """Versions valid at ``ts``: one row per key."""
    at = F.lit(ts).cast("timestamp")
    return scd2.filter(
        (F.col(SCD2_START) <= at) & (F.col(SCD2_END).isNull() | (F.col(SCD2_END) > at))
    )


def build_validation_dataset(
    client_month: DataFrame,
    application_scd2: DataFrame,
    snapshot_id: str,
    as_of_month: date,
    snapshot_ts: datetime,
) -> DataFrame:
    """One row per ``snapshot_id`` x ``sk_id_curr``.

    The ``gold.client_month`` rows of the month with the application attributes valid at
    ``snapshot_ts``. ``target`` is the label, not a feature.
    """
    months = client_month.filter(F.col("month") == F.lit(as_of_month)).drop("month")
    attributes = scd2_as_of(application_scd2, snapshot_ts)
    attributes = attributes.drop(*[name for name in attributes.columns if name.startswith("_")])
    snapshot = {
        "snapshot_id": F.lit(snapshot_id),
        "as_of_month": F.lit(as_of_month),
        "snapshot_ts": F.lit(snapshot_ts).cast("timestamp"),
    }
    joined = months.join(attributes, on="sk_id_curr", how="left")
    return joined.select(
        *[column.alias(name) for name, column in snapshot.items()],
        "sk_id_curr",
        *[name for name in joined.columns if name != "sk_id_curr"],
    )


def build_snapshot_manifest(
    histories: dict[str, DataFrame],
    dataset: DataFrame,
    snapshot_id: str,
    as_of_month: date,
    snapshot_ts: datetime,
) -> DataFrame:
    """One row per ``snapshot_id`` x ``table_name``: the table versions of the snapshot.

    ``histories`` maps a table name to its ``DESCRIBE HISTORY`` output.
    """
    versions = None
    for table_name, history in histories.items():
        version = history.agg(
            F.max("version").alias("table_version"),
            F.max_by("timestamp", "version").alias("table_version_ts"),
        ).withColumn("table_name", F.lit(table_name))
        versions = version if versions is None else versions.unionByName(version)
    n_rows = dataset.filter(F.col("snapshot_id") == snapshot_id).agg(
        F.count("*").alias("n_dataset_rows")
    )
    return versions.crossJoin(n_rows).select(
        F.lit(snapshot_id).alias("snapshot_id"),
        F.lit(as_of_month).alias("as_of_month"),
        F.lit(snapshot_ts).cast("timestamp").alias("snapshot_ts"),
        "table_name",
        "table_version",
        "table_version_ts",
        "n_dataset_rows",
    )
