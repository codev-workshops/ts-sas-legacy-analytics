"""PROC FORMAT replacement.

User formats come from the CNTLOUT-shaped lookup table built from Formats/*.sas
(lookups/sas_formats.csv, also published as a Delta table by
lookups/build_lookups.py). `FormatCatalog.column()` builds a `when()` chain
(any format, including numeric ranges). `FormatCatalog.apply()` can instead
broadcast-join a character format's lookup table.

SAS semantics reproduced:
- character values match after trailing blanks are trimmed; matching is case-sensitive
- OTHER also catches missing values; LOW in a numeric range does not
- a value with no match and no OTHER is shown as itself (character values) or
  in BEST. notation (numerics; missing is ".")
- `<` in a range excludes that end (0<-<1000)

Standard formats used in estate messages: date9(), dollar(), w_d() (w.d / w.).
"""
from __future__ import annotations

import csv
import math
from decimal import ROUND_HALF_UP, Decimal
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

DEFAULT_CATALOG = Path(__file__).resolve().parents[1] / "lookups" / "sas_formats.csv"
SAS_EPOCH = "1960-01-01"


@dataclass(frozen=True)
class FormatRange:
    start: str
    end: str
    sexcl: bool
    eexcl: bool
    hlo: str
    label: str


class FormatCatalog:
    def __init__(self, rows: list[dict]):
        self._fmts: dict[str, tuple[str, list[FormatRange]]] = {}
        for r in rows:
            name = r["FMTNAME"].upper().lstrip("$")
            typ, ranges = self._fmts.setdefault(name, (r["TYPE"], []))
            ranges.append(FormatRange(r["START"], r["END"], r["SEXCL"] == "Y", r["EEXCL"] == "Y",
                                      r["HLO"] or "", r["LABEL"]))

    @classmethod
    def from_csv(cls, path: str | Path = DEFAULT_CATALOG) -> "FormatCatalog":
        with Path(path).open(newline="") as fh:
            return cls(list(csv.DictReader(fh)))

    @classmethod
    def from_table(cls, df: DataFrame) -> "FormatCatalog":
        return cls([{k: ("" if v is None else str(v)) for k, v in r.asDict().items()} for r in df.collect()])

    @property
    def names(self) -> list[str]:
        return sorted(self._fmts)

    def type_of(self, fmtname: str) -> str:
        return self._get(fmtname)[0]

    def _get(self, fmtname: str) -> tuple[str, list[FormatRange]]:
        key = fmtname.upper().lstrip("$").rstrip(".")
        if key not in self._fmts:
            raise KeyError(f"format {fmtname} not found")
        return self._fmts[key]

    def _other(self, fmtname: str) -> str | None:
        return next((r.label for r in self._get(fmtname)[1] if r.hlo == "O"), None)

    # ---- when() chain --------------------------------------------------
    def column(self, col: str | Column, fmtname: str) -> Column:
        """put(col, fmtname.) as a Spark Column."""
        typ, ranges = self._get(fmtname)
        c = F.col(col) if isinstance(col, str) else col
        other = self._other(fmtname)
        expr = None
        if typ == "C":
            key = F.rtrim(c)
            for r in ranges:
                if r.hlo == "O":
                    continue
                cond = key == F.lit(r.start.rstrip())
                expr = F.when(cond, F.lit(r.label)) if expr is None else expr.when(cond, F.lit(r.label))
            fallback = F.lit(other) if other is not None else F.coalesce(key, F.lit(""))
        else:
            x = c.cast("double")
            for r in ranges:
                if r.hlo == "O":
                    continue
                parts = [x.isNotNull()]
                if "L" not in r.hlo:
                    lo = float(r.start)
                    parts.append(x > lo if r.sexcl else x >= lo)
                if "H" not in r.hlo:
                    hi = float(r.end)
                    parts.append(x < hi if r.eexcl else x <= hi)
                cond = parts[0]
                for p in parts[1:]:
                    cond = cond & p
                expr = F.when(cond, F.lit(r.label)) if expr is None else expr.when(cond, F.lit(r.label))
            fallback = F.lit(other) if other is not None else best(x)
        return fallback if expr is None else expr.otherwise(fallback)

    # ---- broadcast join ------------------------------------------------
    def lookup_df(self, spark: SparkSession, fmtname: str) -> DataFrame:
        typ, ranges = self._get(fmtname)
        if typ != "C" or any(r.start != r.end for r in ranges if r.hlo != "O"):
            raise ValueError(f"{fmtname}: join lookup needs a character format of single values")
        return spark.createDataFrame([(r.start.rstrip(), r.label) for r in ranges if r.hlo != "O"],
                                     "_FMT_START string, _FMT_LABEL string")

    def apply(self, df: DataFrame, col: str, fmtname: str, out: str | None = None,
              how: str = "when") -> DataFrame:
        """Add `out` (default `<col>_FMT`) = put(col, fmtname.)."""
        out = out or f"{col}_FMT"
        if how == "when":
            return df.withColumn(out, self.column(col, fmtname))
        if how != "join":
            raise ValueError("how must be 'when' or 'join'")
        lk = self.lookup_df(df.sparkSession, fmtname)
        other = self._other(fmtname)
        fallback = F.lit(other) if other is not None else F.coalesce(F.rtrim(F.col(col)), F.lit(""))
        return (df.join(F.broadcast(lk), F.rtrim(F.col(col)) == F.col("_FMT_START"), "left")
                .withColumn(out, F.coalesce(F.col("_FMT_LABEL"), fallback))
                .drop("_FMT_START", "_FMT_LABEL"))


# ---- standard SAS formats --------------------------------------------------
def _round_half_up(x: float | None, d: int) -> Decimal | None:
    # SAS w.d rounds the stored binary value half away from zero: 0.015 is
    # 0.01499... in binary and shows as 0.01, 2.5 shows as 3
    if x is None:
        return None
    return Decimal(x).quantize(Decimal(1).scaleb(-d), rounding=ROUND_HALF_UP)


@F.udf(T.StringType())
def _w_d_udf(x, d):
    q = _round_half_up(x, d)
    if q is None:
        return "."
    return f"{q:.{d}f}" if d else str(int(q))


@F.udf(T.StringType())
def _dollar_udf(x, d):
    q = _round_half_up(x, d)
    if q is None:
        return "."
    body = f"${abs(q):,.{d}f}"
    return f"-{body}" if q < 0 else body


def _round_away(v: float) -> float:
    return math.copysign(math.floor(abs(v) + 0.5), v)


def _plain(v: float) -> str:
    # shortest round-trip digits, never in exponent form, no trailing zeros
    t = format(Decimal(repr(v)), "f")
    return t.rstrip("0").rstrip(".") if "." in t else t


def _sig_digits(t: str) -> int:
    digits = t.split("E")[0].replace("-", "").replace(".", "").lstrip("0")
    return len(digits.rstrip("0")) if "." not in t.split("E")[0] else len(digits)


def best_str(x: float | None, w: int = 12) -> str:
    """put(x, BESTw.) stripped: an integer if it fits, else fixed or E notation,
    whichever shows more significant digits within w columns (ties: fixed)."""
    if x is None or math.isnan(x) or math.isinf(x):
        return "."
    if x == 0:
        return "0"
    w = w or 12
    sign = 1 if x < 0 else 0
    ax = abs(x)
    if x == math.trunc(x) and ax < 10.0 ** (w - sign):
        return str(int(x))
    e = math.floor(math.log10(ax))

    fixed = None
    int_digits = e + 1 if e >= 0 else 1
    if int_digits + sign <= w:
        if int_digits + sign + 1 > w:
            t = str(int(_round_away(x)))
            fixed = t if len(t) <= w else None
        else:
            scale = 10.0 ** (w - sign - int_digits - 1)
            r = _round_away(x * scale) / scale
            fixed = _plain(r) if r != 0 else None

    mant = x / 10.0 ** e
    if abs(mant) >= 10:
        e += 1
        mant = x / 10.0 ** e
    elif abs(mant) < 1:
        e -= 1
        mant = x / 10.0 ** e
    decimals = max(w - (sign + 2 + len(f"E{e}")), 0)
    scale = 10.0 ** decimals
    rm = _round_away(mant * scale) / scale
    if abs(rm) >= 10:
        rm /= 10
        e += 1
    estr = f"{_plain(rm)}E{e}"
    if fixed is not None and _sig_digits(estr) <= _sig_digits(fixed):
        return fixed
    return estr


@F.udf(T.StringType())
def _best_udf(x, w):
    return best_str(x, w)


def best(x: Column, w: int = 12) -> Column:
    """put(x, BESTw.) without padding; missing as '.'."""
    return _best_udf(x.cast("double"), F.lit(w))


def w_d(x: str | Column, d: int = 0) -> Column:
    """put(x, w.d) without padding (w. when d=0)."""
    c = (F.col(x) if isinstance(x, str) else x).cast("double")
    return _w_d_udf(c, F.lit(d))


def dollar(x: str | Column, d: int = 2) -> Column:
    """put(x, dollarw.d) without padding: $1,234.50 / -$1,234.57."""
    c = (F.col(x) if isinstance(x, str) else x).cast("double")
    return _dollar_udf(c, F.lit(d))


def date9(x: str | Column) -> Column:
    """put(date, date9.) for a DateType column: 31JAN2024."""
    c = F.col(x) if isinstance(x, str) else x
    return F.when(c.isNull(), F.lit(".")).otherwise(F.upper(F.date_format(c, "ddMMMyyyy")))


def from_sas_date(x: str | Column) -> Column:
    """SAS date number (days since 01JAN1960) -> DateType."""
    c = F.col(x) if isinstance(x, str) else x
    return F.date_add(F.lit(SAS_EPOCH).cast("date"), c.cast("int"))


def to_sas_date(x: str | Column) -> Column:
    """DateType -> SAS date number."""
    c = F.col(x) if isinstance(x, str) else x
    return F.datediff(c, F.lit(SAS_EPOCH).cast("date")).cast("double")
