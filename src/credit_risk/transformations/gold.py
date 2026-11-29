"""Gold transformations: monthly DPD, default flag and exposure per contract and per client.

Inputs are Silver DataFrames. The default definition (90+ DPD) is documented in
``docs/default_definition.md``; all months are synthetic (see ``transformations/calendar.py``).
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from credit_risk.common.config import (
    ACTIVE_CONTRACT_STATUSES,
    AMOUNT_TYPE,
    BUREAU_DEFAULT_BUCKET,
    DEFAULT_DPD_THRESHOLD,
)
from credit_risk.transformations.dpd import dpd_bucket

CONTRACT_TYPE_POS_CASH = "pos_cash"
CONTRACT_TYPE_CREDIT_CARD = "credit_card"


def _balance_rows(
    balance: DataFrame, contract_type: str, cnt_instalment_future: Column, amt_balance: Column
) -> DataFrame:
    return balance.select(
        "sk_id_prev",
        "sk_id_curr",
        "month",
        F.lit(contract_type).alias("contract_type"),
        "name_contract_status",
        F.col("sk_dpd").alias("source_dpd"),
        F.col("sk_dpd_def").alias("source_dpd_def"),
        cnt_instalment_future.alias("cnt_instalment_future"),
        amt_balance.alias("amt_balance"),
        "has_previous_application",
    )


def build_contract_month(
    pos_cash_balance: DataFrame,
    credit_card_balance: DataFrame,
    installment_dpd: DataFrame,
    previous_application: DataFrame,
) -> DataFrame:
    """One row per ``sk_id_prev`` x ``month``.

    ``dpd`` is the source DPD if there is a balance row, otherwise the computed installment DPD.
    """
    balances = _balance_rows(
        pos_cash_balance,
        CONTRACT_TYPE_POS_CASH,
        cnt_instalment_future=F.col("cnt_instalment_future"),
        amt_balance=F.lit(None).cast(AMOUNT_TYPE),
    ).unionByName(
        _balance_rows(
            credit_card_balance,
            CONTRACT_TYPE_CREDIT_CARD,
            cnt_instalment_future=F.lit(None).cast("int"),
            amt_balance=F.col("amt_balance"),
        )
    )
    annuities = previous_application.select("sk_id_prev", "amt_annuity")
    computed = installment_dpd.select(
        "sk_id_prev",
        "month",
        F.col("sk_id_curr").alias("_installment_sk_id_curr"),
        "installment_dpd",
        F.col("has_previous_application").alias("_installment_has_previous_application"),
    )
    has_balance = F.col("contract_type").isNotNull()
    has_open_status = F.coalesce(
        F.col("name_contract_status").isin(*ACTIVE_CONTRACT_STATUSES), F.lit(False)
    )
    is_active = F.when(has_balance, has_open_status).otherwise(F.lit(True))
    estimated_exposure = F.col("cnt_instalment_future") * F.col("amt_annuity")
    return (
        balances.join(computed, on=["sk_id_prev", "month"], how="full")
        .join(annuities, on="sk_id_prev", how="left")
        .select(
            "sk_id_prev",
            F.coalesce("sk_id_curr", "_installment_sk_id_curr").alias("sk_id_curr"),
            "month",
            "contract_type",
            "name_contract_status",
            "source_dpd",
            "source_dpd_def",
            "installment_dpd",
            F.coalesce("source_dpd", "installment_dpd").alias("dpd"),
            F.when(F.col("source_dpd").isNotNull(), "balance")
            .when(F.col("installment_dpd").isNotNull(), "installments")
            .alias("dpd_source"),
            is_active.alias("is_active"),
            F.when(F.col("contract_type") == CONTRACT_TYPE_CREDIT_CARD, F.col("amt_balance"))
            .when(F.col("contract_type") == CONTRACT_TYPE_POS_CASH, estimated_exposure)
            .cast(AMOUNT_TYPE)
            .alias("exposure_amount"),
            F.coalesce("has_previous_application", "_installment_has_previous_application").alias(
                "has_previous_application"
            ),
        )
    )


def bureau_client_month(bureau_balance: DataFrame, bureau: DataFrame) -> DataFrame:
    """One row per ``sk_id_curr`` x ``month`` with the credit bureau statuses.

    Statuses without a ``bureau`` row have no client and are left out.
    """
    clients = bureau.select("sk_id_bureau", "sk_id_curr")
    return (
        bureau_balance.join(clients, on="sk_id_bureau", how="inner")
        .groupBy("sk_id_curr", "month")
        .agg(
            F.max("dpd_bucket").alias("bureau_max_dpd_bucket"),
            F.count("dpd_bucket").cast("int").alias("n_bureau_active_contracts"),
        )
        .withColumn(
            "bureau_default_flag",
            F.coalesce(F.col("bureau_max_dpd_bucket") >= BUREAU_DEFAULT_BUCKET, F.lit(False)),
        )
    )


def add_default_start_month(df: DataFrame) -> DataFrame:
    """Add the first month of the current default episode (null outside default).

    Input: one row per ``sk_id_curr`` x ``month`` with ``default_flag``.
    """
    history = Window.partitionBy("sk_id_curr").orderBy("month")

    # Step 1: mark the months in which an episode starts. The episode goes on only if the
    # previous row is in default and is exactly one month earlier.
    previous_default = F.coalesce(F.lag("default_flag").over(history), F.lit(False))
    previous_month = F.lag("month").over(history)
    is_next_month = F.coalesce(previous_month == F.add_months("month", -1), F.lit(False))
    starts = F.col("default_flag") & ~(previous_default & is_next_month)
    df = df.withColumn("_episode_start", F.when(starts, F.col("month")))

    # Step 2: take the last start seen so far.
    last_start = F.last("_episode_start", ignorenulls=True).over(
        history.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return df.withColumn("default_start_month", F.when(F.col("default_flag"), last_start)).drop(
        "_episode_start"
    )


def build_client_month(
    contract_month: DataFrame, bureau_month: DataFrame, macro_month: DataFrame
) -> DataFrame:
    """One row per ``sk_id_curr`` x ``month``, with the 90+ DPD default flag.

    Month M uses only data up to M. A month without default or without a row ends the episode.
    """
    is_active = F.col("is_active")
    contracts = contract_month.groupBy("sk_id_curr", "month").agg(
        F.max("dpd").alias("max_dpd"),
        F.max("source_dpd_def").alias("max_dpd_def"),
        F.sum(F.when(is_active, F.col("exposure_amount"))).cast(AMOUNT_TYPE).alias("exposure"),
        F.count_if(is_active).cast("int").alias("n_active"),
        F.count("*").cast("int").alias("n_contracts"),
    )
    df = contracts.join(bureau_month, on=["sk_id_curr", "month"], how="full").withColumn(
        "default_flag", F.coalesce(F.col("max_dpd") >= DEFAULT_DPD_THRESHOLD, F.lit(False))
    )

    df = add_default_start_month(df)

    client_month = df.select(
        "sk_id_curr",
        "month",
        "max_dpd",
        "max_dpd_def",
        dpd_bucket(F.col("max_dpd")).alias("dpd_bucket"),
        "default_flag",
        "default_start_month",
        F.col("exposure").alias("exposure_amount"),
        F.coalesce("n_active", F.lit(0)).alias("n_active_contracts"),
        F.coalesce("n_contracts", F.lit(0)).alias("n_contracts"),
        "bureau_max_dpd_bucket",
        F.coalesce("bureau_default_flag", F.lit(False)).alias("bureau_default_flag"),
        F.coalesce("n_bureau_active_contracts", F.lit(0)).alias("n_bureau_active_contracts"),
    )
    macro_columns = [name for name in macro_month.columns if name != "month"]
    return client_month.join(macro_month, on="month", how="left").select(
        *client_month.columns, *macro_columns
    )
