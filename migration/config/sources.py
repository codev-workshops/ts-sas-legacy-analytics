"""LIBNAME replacement: read and write LIBREF.MEMBER tables.

- ORA_DW / TERA_DW (SAS/ACCESS)  -> spark.read.format("jdbc"), read-only
- every other libref (BASE paths) -> Delta table at Settings.table_location()
  (a Unity Catalog table when UC_CATALOG is set)
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import schema_for
from .settings import Settings


def _split(table: str) -> tuple[str, str]:
    lib, _, member = table.partition(".")
    if not member:
        raise ValueError(f"expected LIBREF.MEMBER, got {table!r}")
    return lib.upper(), member.upper()


def read_table(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    lib, member = _split(table)
    library = settings.library(lib)
    if library.jdbc:
        return (spark.read.format("jdbc").options(**library.jdbc.options())
                .option("dbtable", f"{library.jdbc.schema}.{member}").load())
    loc = settings.table_location(lib, member)
    return spark.read.table(loc) if settings.catalog else spark.read.format("delta").load(loc)


def table_exists(spark: SparkSession, settings: Settings, table: str) -> bool:
    """SAS %sysfunc(exist(LIB.MEMBER))."""
    lib, member = _split(table)
    library = settings.library(lib)
    if library.jdbc:
        try:
            read_table(spark, settings, table).schema
            return True
        except Exception:  # noqa: BLE001 - JDBC raises driver-specific errors
            return False
    loc = settings.table_location(lib, member)
    if settings.catalog:
        return spark.catalog.tableExists(loc)
    return (Path(loc) / "_delta_log").is_dir()


def write_table(df: DataFrame, settings: Settings, table: str, mode: str = "overwrite",
                allow_read_only: bool = False) -> None:
    """DATA LIB.MEMBER / PROC APPEND equivalent. ACCESS=READONLY libraries refuse writes
    unless allow_read_only (used only by the seed/landing loader)."""
    lib, member = _split(table)
    library = settings.library(lib)
    if library.read_only and not allow_read_only:
        raise PermissionError(f"{lib} is read-only (LIBNAME ... ACCESS=READONLY)")
    if library.jdbc:
        jdbc = library.jdbc
        w = df.write.format("jdbc").options(**jdbc.options()).option("dbtable", f"{jdbc.schema}.{member}")
        if "oracle" in jdbc.url and mode == "overwrite":
            # Spark's Oracle dialect maps DoubleType to NUMBER(19,4); SAS numerics are
            # doubles, so pre-create the table with BINARY_DOUBLE and append into it
            _oracle_create(df, jdbc, f"{jdbc.schema}.{member}")
            mode = "append"
        w.mode(mode).save()
        return
    loc = settings.table_location(lib, member)
    w = df.write.format("delta").mode(mode).option("overwriteSchema", str(mode == "overwrite").lower())
    if settings.catalog:
        w.saveAsTable(loc)
    else:
        w.save(loc)


_ORACLE_TYPES = {"string": "VARCHAR2(4000)", "double": "BINARY_DOUBLE", "date": "DATE",
                 "timestamp": "TIMESTAMP", "integer": "NUMBER(10)", "long": "NUMBER(19)",
                 "boolean": "NUMBER(1)"}


def _oracle_create(df: DataFrame, jdbc, table: str) -> None:
    cols = ", ".join(f'"{f.name.upper()}" {_ORACLE_TYPES.get(f.dataType.typeName(), "VARCHAR2(4000)")}'
                     for f in df.schema)
    jvm = df.sparkSession.sparkContext._jvm
    jvm.org.apache.spark.sql.execution.datasources.jdbc.DriverRegistry.register(jdbc.driver)
    conn = jvm.java.sql.DriverManager.getConnection(jdbc.url, jdbc.user, jdbc.password)
    try:
        stmt = conn.createStatement()
        try:
            stmt.execute(f"DROP TABLE {table} PURGE")
        except Exception:  # noqa: BLE001 - ORA-00942: table does not exist
            pass
        stmt.execute(f"CREATE TABLE {table} ({cols})")
    finally:
        conn.close()


def read_sas_csv(spark: SparkSession, path: str | Path, table: str) -> DataFrame:
    """Read a seed/feed CSV the way the SAS loaders do: DATE9. dates, numerics as doubles,
    empty fields as missing."""
    cols = schema_for(table)
    raw = spark.read.option("header", True).option("inferSchema", False).csv(str(path))
    out = []
    for name, kind in cols:
        c = F.col(name)
        if kind == "D":
            out.append(F.to_date(F.upper(c), "ddMMMyyyy").alias(name))
        elif kind == "N":
            out.append(c.cast("double").alias(name))
        else:
            out.append(F.when(F.trim(c) == "", None).otherwise(c).alias(name))
    return raw.select(*out)
