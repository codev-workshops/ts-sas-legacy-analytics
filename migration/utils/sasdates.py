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


def gt(x, y) -> Column:
    """SAS `x > y`: true for nonmissing x against missing y."""
    x, y = _c(x), _c(y) if not isinstance(y, (int, float)) else F.lit(y)
    return F.when(x.isNull(), F.lit(False)).when(y.isNull(), F.lit(True)).otherwise(x > y)


def ge(x, y) -> Column:
    """SAS `x >= y` (. >= . is true)."""
    x, y = _c(x), _c(y) if not isinstance(y, (int, float)) else F.lit(y)
    return F.when(x.isNull(), y.isNull()).when(y.isNull(), F.lit(True)).otherwise(x >= y)


def sql_join(left, right, keys, how: str = "inner", broadcast: bool = True):
    """PROC SQL `on l.K = r.K` / MERGE BY: missing keys match each other (SAS `. = .`).
    Keeps the left key columns; the right ones are dropped."""
    keys = [keys] if isinstance(keys, str) else list(keys)
    r = right.select(*[F.col(c).alias(f"__r_{c}") if c in keys else F.col(c) for c in right.columns])
    r = F.broadcast(r) if broadcast else r
    cond = None
    for k in keys:
        c = F.col(k).eqNullSafe(F.col(f"__r_{k}"))
        cond = c if cond is None else cond & c
    return left.join(r, cond, how).drop(*[f"__r_{k}" for k in keys])


def class_nonmissing(df, *cols):
    """PROC MEANS/SUMMARY CLASS without MISSING drops rows with a missing class value
    (null, or blank for character)."""
    for c in cols:
        cond = F.col(c).isNotNull()
        if dict(df.dtypes)[c] == "string":
            cond = cond & (F.trim(F.col(c)) != "")
        df = df.where(cond)
    return df


def le(x, y) -> Column:
    """SAS `x <= y` (missing <= anything is true)."""
    x, y = _c(x), _c(y) if not isinstance(y, (int, float)) else F.lit(y)
    return F.when(x.isNull(), F.lit(True)).when(y.isNull(), F.lit(False)).otherwise(x <= y)
