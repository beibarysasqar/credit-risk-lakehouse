"""Silver layer: cleaned Home Credit and ECB tables with expectations and quarantine tables."""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from credit_risk.common.config import ECB_SERIES, SILVER_ENTITIES
from credit_risk.common.expectations import DERIVED_RULES, SILVER_RULES
from credit_risk.transformations import macro, silver
from credit_risk.transformations.dpd import aggregate_installments
from credit_risk.transformations.quality import quarantine_rows

spark = SparkSession.getActiveSession()


def _bronze(entity: str) -> DataFrame:
    return spark.read.table(f"bronze.{entity}")


def _silver(entity: str) -> DataFrame:
    return spark.read.table(f"silver.{entity}")


CLUSTER_BY = {
    "application": ["sk_id_curr"],
    "bureau": ["sk_id_curr"],
    "bureau_balance": ["sk_id_bureau", "month"],
    "previous_application": ["sk_id_curr"],
    "pos_cash_balance": ["sk_id_curr", "month"],
    "credit_card_balance": ["sk_id_curr", "month"],
    "installments_payments": ["sk_id_curr", "sk_id_prev"],
    "macro_observation": ["series", "period_month"],
}


def _build(entity: str) -> DataFrame:
    if entity == "application":
        return silver.clean_application(_bronze("application_train"), _bronze("application_test"))
    if entity == "bureau":
        return silver.clean_bureau(_bronze("bureau"))
    if entity == "bureau_balance":
        return silver.clean_bureau_balance(_bronze("bureau_balance"), _silver("bureau"))
    if entity == "previous_application":
        return silver.clean_previous_application(_bronze("previous_application"))
    if entity == "macro_observation":
        return macro.clean_macro_observations({s: _bronze(f"ecb_{s}") for s in ECB_SERIES})

    # The remaining tables are checked against previous_application.
    previous = _silver("previous_application")
    if entity == "pos_cash_balance":
        return silver.clean_pos_cash_balance(_bronze(entity), previous)
    if entity == "credit_card_balance":
        return silver.clean_credit_card_balance(_bronze(entity), previous)
    if entity == "installments_payments":
        return silver.clean_installments_payments(_bronze(entity), previous)
    raise ValueError(f"Unknown Silver entity: {entity}")


def _define_silver_table(entity: str) -> None:
    rules = SILVER_RULES[entity]
    prepared = f"silver_{entity}_prepared"

    @dp.temporary_view(name=prepared)
    def _prepared() -> DataFrame:
        return _build(entity)

    @dp.materialized_view(
        name=f"silver.{entity}",
        comment=f"Cleaned {entity}: typed, snake_case, sentinel-free, deduplicated.",
        cluster_by=CLUSTER_BY[entity],
    )
    @dp.expect_all_or_fail(rules.fail)
    @dp.expect_all_or_drop(rules.drop)
    @dp.expect_all(rules.warn)
    def _clean() -> DataFrame:
        return spark.read.table(prepared)

    @dp.materialized_view(
        name=f"silver.{entity}_quarantine",
        comment=f"Rows of {entity} dropped by the Silver expectations, with the broken rules.",
    )
    def _quarantine() -> DataFrame:
        return quarantine_rows(spark.read.table(prepared), rules.drop)


for _entity in SILVER_ENTITIES:
    _define_silver_table(_entity)


@dp.materialized_view(
    name="silver.installments",
    comment="Installments of previous loans: partial payments aggregated, settlement date and DPD.",
    cluster_by=["sk_id_curr", "sk_id_prev"],
)
@dp.expect_all_or_fail(DERIVED_RULES["installments"].fail)
@dp.expect_all(DERIVED_RULES["installments"].warn)
def _installments() -> DataFrame:
    return aggregate_installments(_silver("installments_payments"))
