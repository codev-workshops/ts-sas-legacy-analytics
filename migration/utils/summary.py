"""PROC MEANS / SUMMARY with CLASS + TYPES -> groupBy().agg() per type, SAS output shape."""
from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

_STATS = {"sum": F.sum, "mean": F.avg, "n": F.count, "min": F.min, "max": F.max, "std": F.stddev_samp}


def class_groupby(df: DataFrame, classes: dict, aggs: list, catalog=None) -> DataFrame:
    """PROC MEANS/SUMMARY NWAY with formatted CLASS variables: rows with a missing class
    value are dropped, groups are formed on put(value, fmt.) (so unmapped codes fall into
    the format's OTHER label together), and each output row carries the smallest raw
    value of its group, ordered by that raw value. classes = {column: format name or None}."""
    from migration.utils.formats import FormatCatalog
    from migration.utils.sasdates import class_nonmissing
    cat = catalog or FormatCatalog.from_csv()
    df = class_nonmissing(df, *classes)
    keys = []
    for c, fmt in classes.items():
        k = f"__g_{c}"
        df = df.withColumn(k, cat.column(c, fmt) if fmt else F.col(c))
        keys.append(k)
    out = df.groupBy(*keys).agg(*[F.min(c).alias(c) for c in classes], *aggs)
    return out.drop(*keys).orderBy(*classes)


def proc_summary(df: DataFrame, classes: Sequence[str], var: Sequence[str], stat: str = "sum",
                 types: Sequence[Sequence[str]] | None = None, nway: bool = False) -> DataFrame:
    """OUTPUT OUT= <stat>= : one block per TYPES combination, with _TYPE_ (class-bit
    mask, leftmost CLASS = highest bit) and _FREQ_; rows ordered by _TYPE_ then the
    class values (missing first), as SAS writes them. Default types = all 2^k
    combinations; nway = only the full combination."""
    classes = list(classes)
    k = len(classes)
    if nway:
        types = [classes]
    elif types is None:
        types = [[c for j, c in enumerate(classes) if m >> (k - 1 - j) & 1] for m in range(2 ** k)]
    fn = _STATS[stat]
    blocks = []
    for t in types:
        mask = sum(1 << (k - 1 - classes.index(c)) for c in t)
        g = df.groupBy(*t) if t else df.groupBy()
        b = g.agg(F.count(F.lit(1)).cast("double").alias("_FREQ_"),
                  *[fn(v).cast("double").alias(v) for v in var])
        b = b.select(*[(F.col(c) if c in t else F.lit(None).cast(df.schema[c].dataType)).alias(c) for c in classes],
                     F.lit(float(mask)).alias("_TYPE_"), "_FREQ_", *var)
        blocks.append(b)
    out = blocks[0]
    for b in blocks[1:]:
        out = out.unionByName(b)
    return out.orderBy("_TYPE_", *[F.col(c).asc_nulls_first() for c in classes])
