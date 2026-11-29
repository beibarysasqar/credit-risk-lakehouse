"""Synthetic calendar mapping of the Home Credit day and month offsets.

The source has no calendar dates. Every derived date goes through these two helpers, which
anchor all offsets on ``ANCHOR_DATE``; the resulting dates are synthetic.
"""

from pyspark.sql import Column
from pyspark.sql import functions as F

from credit_risk.common.config import ANCHOR_DATE


def to_calendar_date(days: Column) -> Column:
    return F.date_add(F.lit(ANCHOR_DATE), F.floor(days).cast("int"))


def to_calendar_month(months: Column) -> Column:
    return F.trunc(F.add_months(F.lit(ANCHOR_DATE), months.cast("int")), "month")
