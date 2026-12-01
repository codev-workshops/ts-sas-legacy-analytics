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
def transpose(df: DataFrame, by: Sequence[str] | str | None = None, var: Sequence[str] | str | None = None,
              id: str | None = None, prefix: str | None = None, name: str | None = "_NAME_",
              col: str | None = None, sort: bool = True, copy: Sequence[str] | None = None) -> DataFrame:
    """PROC TRANSPOSE: one output row per BY group x VAR variable.

    - var default: every numeric column not in BY/ID (as PROC TRANSPOSE).
    - columns are COL1..COLn in input order within the BY group, or the ID
      values (with PREFIX=). PREFIX alone gives PREFIX1..n.
    - name=None drops _NAME_; col renames COL1 when there is a single column.
    - BY groups are sorted (SORT=Y) and VAR rows keep the VAR= order.
    """
    by = by.split() if isinstance(by, str) else list(by or [])
    if isinstance(var, str):
        var = var.split()
    excluded = {c.upper() for c in by + ([id] if id else []) + list(copy or [])}
    if not var:
        var = [f.name for f in df.schema if isinstance(f.dataType, T.NumericType)
               and f.name.upper() not in excluded]
    if not var:
        raise ParmError("No numeric variables to transpose")
    types = {f.name.upper(): f.dataType for f in df.schema}
    vtypes = {types[v.upper()] for v in var}
    vtype = T.StringType() if any(isinstance(t, T.StringType) for t in vtypes) else T.DoubleType()

    seq = "__seq"
    d = df.withColumn("__ord", F.monotonically_increasing_id())
    w = Window.partitionBy(*by).orderBy("__ord") if by else Window.orderBy("__ord")
    d = d.withColumn(seq, F.row_number().over(w))
    if id:
        key = F.concat(F.lit(prefix or ""), F.col(id).cast("string"))
    else:
        key = F.concat(F.lit(prefix or "COL"), F.col(seq).cast("string"))
    d = d.withColumn("__key", key)

    stacked = None
    for i, v in enumerate(var):
        part = d.select(*by, F.lit(i).alias("__vi"), F.lit(v).alias("__name"), "__key", seq,
                        F.col(v).cast(vtype).alias("__val"))
        stacked = part if stacked is None else stacked.unionByName(part)
    keys = [r[0] for r in d.groupBy("__key").agg(F.min("__ord").alias("o")).orderBy("o").collect()] if id else [f"{prefix or 'COL'}{i}" for i in
                                    range(1, (d.agg(F.max(seq)).first()[0] or 0) + 1)]
    out = stacked.groupBy(*by, "__vi", "__name").pivot("__key", keys).agg(F.first("__val"))
    if sort:
        out = out.orderBy(*by, "__vi")
    else:
        out = out.orderBy("__vi")
    out = out.drop("__vi")
    out = out.drop("__name") if name is None else out.withColumnRenamed("__name", name)
    if col and len(keys) == 1:
        out = out.withColumnRenamed(keys[0], col)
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
    """%get_dups: PROC=MEANS -> one row per duplicated key with COUNT;
    PROC=SQL -> every record whose key occurs more than once, plus COUNT."""
    keys = varlist.split() if isinstance(varlist, str) else list(varlist)
    proc = parmv("proc", proc, val="MEANS SQL")
    counts = df.groupBy(*keys).agg(F.count(F.lit(1)).alias("count")).where("count > 1")
    if proc == "MEANS":
        return counts.orderBy(*keys)
    return df.join(counts, on=keys, how="inner").orderBy(*keys)


# ---- %IsNum -----------------------------------------------------------------
_SAS_NUMERIC = r"^\s*[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?\s*$"


def is_num(char: str | Column) -> Column:
    """%IsNum(char): struct of IsNum, IsNum2, IsInt, IsFloat, IsNotNeg, IsPos (0/1 ints).

    Mirrors input(char, ?? best32.): Spark's cast also accepts 'NaN'/'Infinity',
    which SAS does not, so the string is checked against SAS numeric syntax first."""
    c = F.col(char) if isinstance(char, str) else char
    num = F.when(c.rlike(_SAS_NUMERIC), F.trim(c).cast("double"))
    special = F.trim(c).rlike(r"^(\.|\.[A-Za-z_])?$") | c.isNull()
    b = lambda e: F.coalesce(e, F.lit(False)).cast("int")  # noqa: E731
    ok = num.isNotNull()
    trunc = F.when(num >= 0, F.floor(num)).otherwise(F.ceil(num))  # SAS int()
    return F.struct(
        b(ok).alias("IsNum"),
        b(ok | special).alias("IsNum2"),
        b(ok & (trunc == num)).alias("IsInt"),
        b(ok & (F.abs(num - trunc) > 0)).alias("IsFloat"),
        b(ok & (num >= 0)).alias("IsNotNeg"),
        b(ok & (num > 0)).alias("IsPos"),
    )


# ---- %hash_define + %hash_lookup -------------------------------------------
def hash_lookup(df: DataFrame, lookup: DataFrame, keys: Sequence[str] | str,
                vars: Sequence[str] | str | None = None, rename: dict[str, str] | None = None,
                where: str | Column | None = None, how: str = "left") -> DataFrame:
    """%hash_define(data=, keys=, vars=) + %hash_lookup -> broadcast join.

    Like a SAS hash object without MULTIDATA, the first row loaded for a key
    wins. how="left" keeps unmatched rows (find() rc^=0, satellites missing);
    how="inner" keeps only hits."""
    keys = keys.split() if isinstance(keys, str) else list(keys)
    if isinstance(vars, str):
        vars = lookup.columns if vars.upper() == "_ALL_" else vars.split()
    vars = [v for v in (vars or []) if v not in keys]
    lk = lookup.where(where) if where is not None else lookup
    lk = lk.withColumn("__ord", F.monotonically_increasing_id())
    lk = (lk.withColumn("__rn", F.row_number().over(Window.partitionBy(*keys).orderBy("__ord")))
          .where("__rn = 1").select(*keys, *vars))
    for old, new in (rename or {}).items():
        lk = lk.withColumnRenamed(old, new)
        keys = [new if k == old else k for k in keys]
    drop_existing = [v for v in lk.columns if v not in keys and v in df.columns]
    return df.drop(*drop_existing).join(F.broadcast(lk), on=keys, how=how)
