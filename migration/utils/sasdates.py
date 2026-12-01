"""SAS date-interval functions and missing-value comparison semantics as Columns."""
from __future__ import annotations

from datetime import date

from pyspark.sql import Column
from pyspark.sql import functions as F


def _c(x):
    if isinstance(x, Column):
        return x
    return F.lit(x) if isinstance(x, date) else F.col(x)


def intck_month(start, end) -> Column:
    """intck('month', start, end): month boundaries crossed (discrete)."""
    s, e = _c(start), _c(end)
    return (F.year(e) - F.year(s)) * 12 + (F.month(e) - F.month(s))


def intnx_month(d, n: int) -> Column:
    """intnx('month', d, n) with default 'B' alignment: first day of the month n months away."""
    return F.add_months(F.trunc(_c(d), "month"), n)


def year_begin(d) -> Column:
    """intnx('year', d, 0, 'B')."""
    return F.trunc(_c(d), "year")


def lt(x, y) -> Column:
    """SAS `x < y`: a missing numeric sorts below every number."""
    x, y = _c(x), _c(y) if not isinstance(y, (int, float)) else F.lit(y)
    return F.when(x.isNull(), y.isNotNull()).when(y.isNull(), F.lit(False)).otherwise(x < y)


def le(x, y) -> Column:
    """SAS `x <= y` (missing <= anything is true)."""
    x, y = _c(x), _c(y) if not isinstance(y, (int, float)) else F.lit(y)
    return F.when(x.isNull(), F.lit(True)).when(y.isNull(), F.lit(False)).otherwise(x <= y)
