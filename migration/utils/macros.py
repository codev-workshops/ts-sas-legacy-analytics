"""Python ports of the data-processing macros in Macro/.

Tables are referenced as in SAS: a DataFrame, ``"LIB.MEMBER"`` (resolved via
config.settings), or a one-level / ``WORK.`` name, which is a Spark temp view
(the WORK library equivalent). Errors that %parmv would write to the log
raise ``ParmError`` instead, so a bad call can't be missed.
"""
from __future__ import annotations

import logging
import re
import shutil
from pathlib import Path
from typing import Iterable, Sequence

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from migration.config.sources import read_table, table_exists

log = logging.getLogger("migration.utils")

_TRUE = {"1", "ON", "YES", "Y", "TRUE", "T"}
_FALSE = {"0", "OFF", "NO", "N", "FALSE", "F"}


class ParmError(ValueError):
    """%parmv validation failure (SAS: parmerr=1 plus ERROR: lines)."""


# ---- %parmv -----------------------------------------------------------------
def parmv(name: str, value, val: str | Sequence[str] | None = None, req: bool = False,
          words: bool = False, case: str = "U", default=None, msg: str | None = None):
    """Validate and normalise a parameter as %parmv does; return the cleaned value.

    val: space-separated valid values, ``"POSITIVE"``, ``"NONNEGATIVE"`` or ``"0 1"``
    (OFF/NO/N/FALSE/F and ON/YES/Y/TRUE/T are mapped to 0/1 and returned as bool).
    case: U(pper) / L(ower) / N(one), applied to the value and the valid list.
    msg: unconditional error (%parmv(_msg=...)).
    """
    if msg:
        raise ParmError(f"{value} is not a valid value for the {name.upper()} parameter. {msg}"
                        if value not in (None, "") else msg)
    s = "" if value is None else str(value).strip()
    if s == "" and default is not None:
        s = str(default).strip()
    vlist = val.split() if isinstance(val, str) else list(val or [])
    case = case.upper()
    if case == "U":
        s, vlist = s.upper(), [v.upper() for v in vlist]
    elif case == "L":
        s, vlist = s.lower(), [v.lower() for v in vlist]
    boolean = vlist == ["0", "1"]
    if boolean and s.upper() in _TRUE | _FALSE:
        s = "1" if s.upper() in _TRUE else "0"

    if s == "":
        if req:
            raise ParmError(f"A value for the {name.upper()} parameter is required.")
        return False if boolean else s
    tokens = s.split()
    for w in tokens:
        if vlist == ["POSITIVE"]:
            if not w.isdigit() or int(w) == 0:
                raise ParmError(f"{s} is not a valid value for the {name.upper()} parameter. "
                                "Only positive integers are allowed.")
        elif vlist == ["NONNEGATIVE"]:
            if not w.isdigit():
                raise ParmError(f"{s} is not a valid value for the {name.upper()} parameter. "
                                "Only non-negative integers are allowed.")
        elif vlist and w not in vlist:
            allowed = "0 (or OFF NO N FALSE F) 1 (or ON YES Y TRUE T)" if boolean else " ".join(vlist)
            raise ParmError(f"{s} is not a valid value for the {name.upper()} parameter. "
                            f"Allowable values are: {allowed}.")
    if len(tokens) > 1 and not words:
        raise ParmError(f"{s} is not a valid value for the {name.upper()} parameter. "
                        f"The {name.upper()} parameter may not have multiple values.")
    if boolean:
        return s == "1"
    if vlist in (["POSITIVE"], ["NONNEGATIVE"]):
        return int(s) if not words else [int(t) for t in tokens]
    return s


# ---- dataset resolution -----------------------------------------------------
def _is_work(name: str) -> bool:
    return "." not in name or name.upper().startswith("WORK.")


def _work_name(name: str) -> str:
    return name.split(".", 1)[1] if "." in name else name


def _resolve(spark: SparkSession, settings, data: DataFrame | str) -> DataFrame:
    if isinstance(data, DataFrame):
        return data
    if _is_work(data):
        if not spark.catalog.tableExists(_work_name(data)):
            raise ParmError(f"{data} does not exist")
        return spark.table(_work_name(data))
    if not table_exists(spark, settings, data):
        raise ParmError(f"{data} does not exist")
    return read_table(spark, settings, data)


def exist(spark: SparkSession, settings, data: str) -> bool:
    """%sysfunc(exist(data))."""
    if _is_work(data):
        return spark.catalog.tableExists(_work_name(data))
    return table_exists(spark, settings, data)


# ---- %nobs / %empty ---------------------------------------------------------
def nobs(spark: SparkSession, settings, data: DataFrame | str, where: str | Column | None = None) -> int:
    """%nobs(data) / %nobs(data(where=(...))). Missing dataset -> ParmError (SAS nobs_rc=-1)."""
    df = _resolve(spark, settings, data)
    if where is not None:
        df = df.where(where)
    return df.count()


def empty(spark: SparkSession, settings, data: DataFrame | str, where: str | Column | None = None) -> bool:
    """%empty(data=) -> True when no observation (after WHERE) exists. Reads one row only."""
    df = _resolve(spark, settings, data)
    if where is not None:
        df = df.where(where)
    return len(df.limit(1).take(1)) == 0


check_if_empty = empty


# ---- %kill ------------------------------------------------------------------
def _members(spark: SparkSession, settings, lib: str) -> list[str]:
    if lib == "WORK":
        # SHOW TABLES reports isTemporary=False for temp views under the Delta catalog
        return [r["viewName"].upper() for r in spark.sql("SHOW VIEWS").collect() if r["isTemporary"]]
    if settings.catalog:
        return [t.name.upper() for t in spark.catalog.listTables(f"{settings.catalog}.{lib.lower()}")]
    root = Path(settings.lakehouse) / settings.library(lib).location
    if not root.is_dir():
        return []
    return sorted(p.name.upper() for p in root.iterdir() if (p / "_delta_log").is_dir())


def _drop(spark: SparkSession, settings, lib: str, member: str) -> None:
    if lib == "WORK":
        spark.catalog.dropTempView(member) or spark.catalog.dropTempView(member.lower())
    elif settings.catalog:
        spark.sql(f"DROP TABLE IF EXISTS {settings.table_location(lib, member)}")
    else:
        shutil.rmtree(settings.table_location(lib, member), ignore_errors=True)


def kill(spark: SparkSession, settings, lib: str = "WORK", save: Iterable[str] | str | None = None,
         delete: Iterable[str] | str | None = None, data: str | None = None) -> list[str]:
    """%kill: delete every member of LIB, all but SAVE=, only DELETE=, or the single DATA=.

    Returns the deleted member names. Read-only libraries are left untouched
    (SAS writes "NOTE: Library X is readonly"); JDBC warehouses are never touched.
    """
    def _names(v):
        return [] if not v else [n.upper() for n in (v.split() if isinstance(v, str) else v)]
    save, delete = _names(save), _names(delete)
    if sum(bool(x) for x in (save, delete, data)) > 1:
        raise ParmError("Only one of DATA=, SAVE=, or DELETE= parameters may be specified")
    lib = parmv("lib", lib, case="U") or "WORK"
    if data:
        lib, delete = (data.split(".")[0].upper(), [data.split(".")[1].upper()]) if "." in data \
            else ("WORK", [data.upper()])
    if lib != "WORK":
        library = settings.library(lib)
        if library.read_only or library.jdbc:
            log.info("NOTE: Library %s is readonly", lib)
            return []
    members = _members(spark, settings, lib)
    targets = [m for m in members if (m in delete if delete else m not in save)]
    for m in targets:
        _drop(spark, settings, lib, m)
    return targets


# ---- %transpose (PROC TRANSPOSE) ---------------------------------------------
_NUM_CONST = r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$"


_SAS_EPOCH_OFFSET = 315_619_200  # seconds from 01JAN1960 to 01JAN1970


def _sas_name(raw: Column, prefix: str | None) -> Column:
    # PROC TRANSPOSE ID names under VALIDVARNAME=V7: in a numeric constant
    # "+" -> P, "-" -> N, "." -> D; other invalid characters become "_"; a name
    # starting with a digit gets a leading "_" (no PREFIX=); 32 characters max
    is_const = raw.rlike(_NUM_CONST)
    v = F.when(is_const, F.translate(raw, "+-.", "PND")).otherwise(raw)
    n = F.regexp_replace(F.concat(F.lit(prefix or ""), v), r"[^A-Za-z0-9_]", "_")
    if not prefix:
        n = F.when(is_const | n.rlike("^[0-9]"), F.concat(F.lit("_"), n)).otherwise(n)
    return F.substring(n, 1, 32)


def transpose(df: DataFrame, by: Sequence[str] | str | None = None, var: Sequence[str] | str | None = None,
              id: str | None = None, prefix: str | None = None, name: str | None = "_NAME_",
              col: Sequence[str] | str | None = None, sort: bool = True,
              copy: Sequence[str] | None = None) -> DataFrame:
    """PROC TRANSPOSE: one output row per BY group x VAR variable.

    - var default: every numeric column not in BY/ID (as PROC TRANSPOSE).
    - columns are COL1..COLn (or PREFIX1..n) in input order within the BY group,
      or the ID values: numeric IDs formatted BEST. (1, not 1.0), PREFIX=
      prepended, invalid characters replaced by "_". Rows with a missing ID are
      left out (SAS 9.4 warns); a repeated ID within a BY group raises ParmError,
      as PROC TRANSPOSE errors.
    - a VAR list that mixes character and numeric gives character columns,
      with numerics written BEST. (SAS converts them the same way).
    - ID names are case-insensitive (the first spelling is kept); date and
      timestamp IDs use DATE9./DATETIME18. names (_31JAN2024).
    - copy: output row n of each BY group gets the copy columns of input row n.
    - name=None drops _NAME_; col= (%transpose COL=) renames COL1..n (or
      PREFIX1..n) in order to the listed names; extra columns keep their names,
      extra names log a warning; a name that would duplicate another column is
      skipped with a warning (SAS: "already exists"); col= with id= raises ParmError.
    - Date/Timestamp VAR columns are SAS numbers (days / seconds since
      01JAN1960), or DATE9./DATETIME18. text in a mixed list; other types raise.
    """
    from migration.utils.formats import best

    by = by.split() if isinstance(by, str) else list(by or [])
    cols = col.split() if isinstance(col, str) else list(col or [])
    if cols and id:
        raise ParmError("Only one of COL or ID parameters can be specified - you cannot specify both")
    if isinstance(var, str):
        var = var.split()
    excluded = {c.upper() for c in by + ([id] if id else []) + list(copy or [])}
    if not var:
        var = [f.name for f in df.schema if isinstance(f.dataType, (T.NumericType, T.DateType, T.TimestampType))
               and f.name.upper() not in excluded]
    if not var:
        raise ParmError("No numeric variables to transpose")
    types = {f.name.upper(): f.dataType for f in df.schema}
    ok_types = (T.StringType, T.NumericType, T.DateType, T.TimestampType)
    bad = [v for v in var if not isinstance(types[v.upper()], ok_types)]
    if bad:
        raise ParmError(f"Unsupported VAR type {types[bad[0].upper()].simpleString()} for {bad[0]}")
    char_out = any(isinstance(types[v.upper()], T.StringType) for v in var)

    def value(v: str) -> Column:
        c, t = F.col(v), types[v.upper()]
        if isinstance(t, T.StringType):
            return c
        if char_out:  # SAS transposes the formatted value: missing -> "."
            if isinstance(t, T.DateType):
                return F.coalesce(F.upper(F.date_format(c, "ddMMMyyyy")), F.lit("."))
            if isinstance(t, T.TimestampType):
                return F.coalesce(F.upper(F.date_format(c, "ddMMMyyyy:HH:mm:ss")), F.lit("."))
            return best(c)
        # SAS dates/datetimes are numbers: days / seconds since 01JAN1960
        if isinstance(t, T.DateType):
            return F.datediff(c, F.lit("1960-01-01").cast("date")).cast("double")
        if isinstance(t, T.TimestampType):
            return c.cast("double") + F.lit(float(_SAS_EPOCH_OFFSET))  # keeps fractional seconds
        return c.cast("double")

    seq = "__seq"
    d = df.withColumn("__ord", F.monotonically_increasing_id())
    if id:
        idc = F.col(id)
        if isinstance(types[id.upper()], T.StringType):
            d = d.where(idc.isNotNull() & (F.trim(idc) != ""))
            raw = F.trim(idc)
        elif isinstance(types[id.upper()], T.DateType):
            d = d.where(idc.isNotNull())
            raw = F.upper(F.date_format(idc, "ddMMMyyyy"))  # DATE9.
        elif isinstance(types[id.upper()], T.TimestampType):
            d = d.where(idc.isNotNull())
            raw = F.upper(F.date_format(idc, "ddMMMyyyy:HH:mm:ss"))  # DATETIME18.
        elif isinstance(types[id.upper()], T.NumericType):
            d = d.where(idc.isNotNull())
            raw = best(idc)
        else:
            raise ParmError(f"Unsupported ID variable type {types[id.upper()].simpleString()} for {id}")
        d = d.withColumn("__name0", _sas_name(raw, prefix))
        d = d.withColumn("__key", F.upper("__name0"))  # SAS variable names are case-insensitive
        dup = d.groupBy(*by, "__key").agg(F.count(F.lit(1)).alias("n"), F.first("__name0").alias("v")) \
            .where("n > 1").limit(1).collect()
        if dup:
            raise ParmError(f'The ID value "{dup[0]["v"]}" occurs twice in the same BY group')
        first = d.groupBy("__key").agg(F.min_by("__name0", "__ord").alias("nm"), F.min("__ord").alias("o"))
        named = [(r["__key"], r["nm"]) for r in first.orderBy("o").collect()]
        keys = [k for k, _ in named]
        display = dict(named)
    else:
        w = Window.partitionBy(*by).orderBy("__ord") if by else Window.orderBy("__ord")
        d = d.withColumn(seq, F.row_number().over(w))
        d = d.withColumn("__key", F.concat(F.lit(prefix or "COL"), F.col(seq).cast("string")))
        keys = [f"{prefix or 'COL'}{i}" for i in range(1, (d.agg(F.max(seq)).first()[0] or 0) + 1)]
        display = {k: k for k in keys}

    stacked = None
    for i, v in enumerate(var):
        part = d.select(*by, F.lit(i).alias("__vi"), F.lit(v).alias("__name"), "__key",
                        value(v).alias("__val"))
        stacked = part if stacked is None else stacked.unionByName(part)
    out = stacked.groupBy(*by, "__vi", "__name").pivot("__key", keys).agg(F.first("__val"))
    for k in keys:
        out = out.withColumnRenamed(k, display[k])
    keys = [display[k] for k in keys]
    if copy:
        # COPY: each BY group has max(nobs, nVAR) output rows; row n carries the
        # COPY values of input row n, and rows past either end are missing-padded
        cw = Window.partitionBy(*by).orderBy("__ord") if by else Window.orderBy("__ord")
        cp = df.withColumn("__ord", F.monotonically_increasing_id()) \
            .select(*[F.col(b).alias(f"__cb{i}") for i, b in enumerate(by)],
                    *[F.col(c).alias(f"__cc{i}") for i, c in enumerate(copy)],
                    (F.row_number().over(cw) - 1).alias("__cvi"))
        # by name only: out and cp share df's lineage, so Column refs would be ambiguous
        cond = [F.col(b).eqNullSafe(F.col(f"__cb{i}")) for i, b in enumerate(by)] + [F.col("__vi") == F.col("__cvi")]
        rest = [c for c in out.columns if c not in by and c != "__vi"]
        out = out.join(cp, cond, "full_outer").select(
            *[F.coalesce(F.col(b), F.col(f"__cb{i}")).alias(b) for i, b in enumerate(by)],
            *[F.col(f"__cc{i}").alias(c) for i, c in enumerate(copy)],
            F.coalesce(F.col("__vi"), F.col("__cvi")).alias("__vi"), *rest)  # BY, COPY, _NAME_, COLs
    out = out.orderBy(*by, "__vi") if sort else out.orderBy("__vi")
    out = out.drop("__vi")
    out = out.drop("__name") if name is None else out.withColumnRenamed("__name", name)
    renames = dict(zip(keys, cols))
    while True:  # one simultaneous rename (a swap works); a clash with another column is skipped
        final = [renames.get(c, c).upper() for c in out.columns]
        clash = [k for k, n in renames.items() if final.count(n.upper()) > 1]
        if not clash:
            break
        log.warning("transpose: COL= cannot rename %s to %s: variable already exists", clash[-1], renames[clash[-1]])
        del renames[clash[-1]]
    out = out.select(*[F.col(f"`{c}`").alias(renames.get(c, c)) for c in out.columns])
    if len(cols) > len(keys):
        log.warning("transpose: COL= lists %d names but there are only %d columns", len(cols), len(keys))
    return out


# ---- %seplist / %squote -----------------------------------------------------
_NEST = {"Q": ("'", "'"), "QQ": ('"', '"'), "P": ("(", ")"), "C": ("{", "}"), "B": ("[", "]")}


def seplist(items: str | Iterable[str], indlm: str = " ", dlm: str = ",", prefix: str = "",
            nest: str | None = None, suffix: str = "", trim: bool = True) -> str:
    """%seplist(a b c, prefix=d.) -> 'd.a,d.b,d.c'."""
    if nest:
        nest = parmv("nest", nest, val="Q QQ P C B")
        prefix, suffix = prefix + _NEST[nest][0], _NEST[nest][1] + suffix
    seq = [i for i in (items.split(indlm) if isinstance(items, str) else items)]
    seq = [i.strip() if trim else i for i in seq if i.strip() != ""]
    return dlm.join(f"{prefix}{i}{suffix}" for i in seq)


def squote(value: str) -> str:
    """%squote(O'Brien) -> 'O''Brien'."""
    return "'" + str(value).replace("'", "''") + "'"


# ---- %varlist / %varexist ---------------------------------------------------
def varlist(df: DataFrame, upcase: bool = False) -> list[str]:
    return [c.upper() if upcase else c for c in df.columns]


def varexist(df: DataFrame, var: str, info: str | None = None):
    """%varexist: 0 when absent, else the 1-based VARNUM, or the attribute named in INFO=
    (NUM, TYPE -> 'N'/'C', LEN -> SAS length: 8 for numerics)."""
    names = [c.upper() for c in df.columns]
    if var.upper() not in names:
        return 0
    i = names.index(var.upper())
    if info is None:
        return i + 1
    info = parmv("info", info, val="NUM LEN FMT INFMT LABEL TYPE")
    dtype = df.schema[i].dataType
    if info == "NUM":
        return i + 1
    if info == "TYPE":
        return "C" if isinstance(dtype, T.StringType) else "N"
    if info == "LEN":
        return 8 if not isinstance(dtype, T.StringType) else None
    return ""  # FMT/INFMT/LABEL have no Spark equivalent


# ---- %get_dups --------------------------------------------------------------
def get_dups(df: DataFrame, varlist: Sequence[str] | str, proc: str = "MEANS") -> DataFrame:
    """%get_dups. Missing key values group together, as with PROC MEANS MISSING / SQL GROUP BY.

    PROC=MEANS: one row per duplicated key: keys, COUNT, then the SUM of every
    other numeric column (``output out=dups sum=``).
    PROC=SQL: every record whose key occurs more than once: COUNT, then all columns
    (``select count(1) as count, * ... group by ... having count > 1``)."""
    keys = varlist.split() if isinstance(varlist, str) else list(varlist)
    proc = parmv("proc", proc, val="MEANS SQL")
    actual = {c.upper(): c for c in df.columns}
    missing = [k for k in keys if k.upper() not in actual]
    if missing:
        raise ParmError(f"The variable {missing[0]} is not present in the dataset")
    keys = [actual[k.upper()] for k in keys]  # SAS names are case-insensitive
    if proc == "SQL":
        w = Window.partitionBy(*keys)
        return (df.withColumn("count", F.count(F.lit(1)).over(w)).where("count > 1")
                .select("count", *df.columns).orderBy(*keys, *[c for c in df.columns if c not in keys]))
    nums = [f.name for f in df.schema if isinstance(f.dataType, T.NumericType) and f.name not in keys]
    return (df.groupBy(*keys).agg(F.count(F.lit(1)).alias("count"), *[F.sum(c).alias(c) for c in nums])
            .where("count > 1").orderBy(*keys))


# ---- %IsNum -----------------------------------------------------------------
_SAS_NUMERIC = r"^\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\s*$"


def is_num(char: str | Column) -> Column:
    """%IsNum(char): struct of IsNum, IsNum2, IsInt, IsFloat, IsNotNeg, IsPos (0/1 ints).

    Mirrors input(char, ?? best32.): only the first 32 characters are read, and
    Spark's extra cast inputs ('NaN', 'Infinity') are rejected by checking SAS
    numeric syntax first. int() is computed with fmod so |x| >= 2**63 works."""
    c = F.col(char) if isinstance(char, str) else char
    c32 = F.substring(c, 1, 32)
    parsed = F.trim(c32).cast("double")
    # values past the double range are missing in SAS, not infinity
    num = F.when(c32.rlike(_SAS_NUMERIC) & (F.abs(parsed) < F.lit(float("inf"))), parsed)
    special = F.trim(c).rlike(r"^(\.|\.[A-Za-z_])?$") | c.isNull()
    b = lambda e: F.coalesce(e, F.lit(False)).cast("int")  # noqa: E731
    ok = num.isNotNull()
    frac = num % F.lit(1.0)  # x - int(x); fmod keeps the sign of x
    return F.struct(
        b(ok).alias("IsNum"),
        b(ok | special).alias("IsNum2"),
        b(ok & (frac == 0)).alias("IsInt"),
        b(ok & (F.abs(frac) > 0)).alias("IsFloat"),
        b(ok & (num >= 0)).alias("IsNotNeg"),
        b(ok & (num > 0)).alias("IsPos"),
    )


# ---- %hash_define + %hash_lookup -------------------------------------------
def hash_lookup(df: DataFrame, lookup: DataFrame, keys: Sequence[str] | str,
                vars: Sequence[str] | str | None = None, rename: dict[str, str] | None = None,
                where: str | Column | None = None, how: str = "left",
                replace: bool = False, multidata: bool = False) -> DataFrame:
    """%hash_define(data=, keys=, vars=, where=, rename=, replace=, multidata=) + %hash_lookup
    as a broadcast join.

    - Duplicate lookup keys: the first row loaded wins (SAS default), the last
      with replace=True (REPLACE=R), every row with multidata=True (MULTIDATA=Y;
      %hash_lookup(lookup=multi) loops over them, which the join returns as rows).
    - Keys match null-safely, as hash find() matches missing to missing.
    - how="left" keeps unmatched rows (find() rc^=0, satellites missing);
      how="inner" keeps only hits. Satellites overwrite same-named columns, as
      find() does on a hit."""
    keys = keys.split() if isinstance(keys, str) else list(keys)
    if isinstance(vars, str):
        vars = lookup.columns if vars.upper() == "_ALL_" else vars.split()
    vars = [v for v in (vars or []) if v not in keys]
    lk = lookup.where(where) if where is not None else lookup
    if not multidata:
        o = F.monotonically_increasing_id()
        lk = lk.withColumn("__ord", o)
        order = F.col("__ord").desc() if replace else F.col("__ord")
        lk = lk.withColumn("__rn", F.row_number().over(Window.partitionBy(*keys).orderBy(order))).where("__rn = 1")
    lk = lk.select(*keys, *vars)
    for old, new in (rename or {}).items():
        lk = lk.withColumnRenamed(old, new)
        keys = [new if k == old else k for k in keys]
    sat = [c for c in lk.columns if c not in keys]
    hk = [f"__hk{i}" for i in range(len(keys))]
    lk = lk.select(*[F.col(k).alias(h) for k, h in zip(keys, hk)], *sat)
    base = df.drop(*[c for c in sat if c in df.columns])
    cond = [base[k].eqNullSafe(lk[h]) for k, h in zip(keys, hk)]
    return base.join(F.broadcast(lk), cond, how).drop(*hk)
