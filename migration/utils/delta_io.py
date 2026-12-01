"""PROC APPEND / MERGE INTO equivalents on Delta (or JDBC) tables."""
from __future__ import annotations

import logging
import shutil

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, table_exists, write_table

log = logging.getLogger(__name__)


def proc_append(spark: SparkSession, settings, base: str, data: DataFrame, force: bool = True) -> int:
    """PROC APPEND BASE= DATA= FORCE: create BASE from DATA if absent, otherwise
    conform DATA to BASE's columns (extra columns dropped, missing ones null).
    Delta's transaction log replaces %lock around the append."""
    if not table_exists(spark, settings, base):
        write_table(data, settings, base, mode="overwrite")
        return data.count()
    target = read_table(spark, settings, base).schema
    have = {c.upper(): c for c in data.columns}
    extra = sorted(set(have) - {f.name.upper() for f in target})
    if extra and not force:
        raise ValueError(f"PROC APPEND without FORCE: {base} lacks {extra}")
    if extra:
        log.warning("PROC APPEND FORCE: dropping %s not in %s", extra, base)
    conformed = data.select(*[
        (F.col(have[f.name.upper()]) if f.name.upper() in have else F.lit(None)).cast(f.dataType).alias(f.name)
        for f in target])
    write_table(conformed, settings, base, mode="append")
    return conformed.count()


def merge_into(spark: SparkSession, settings, base: str, data: DataFrame, keys: list[str]) -> None:
    """Idempotent upsert (MERGE INTO base USING data ON keys) for Delta tables;
    the re-runnable replacement for PROC APPEND where a rerun must not duplicate rows."""
    from delta.tables import DeltaTable
    if not table_exists(spark, settings, base):
        write_table(data, settings, base, mode="overwrite")
        return
    lib, member = base.split(".", 1)
    loc = settings.table_location(lib, member)
    dt = DeltaTable.forName(spark, loc) if settings.catalog else DeltaTable.forPath(spark, loc)
    cond = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    dt.alias("t").merge(data.alias("s"), cond).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def _delta(spark, settings, table):
    from delta.tables import DeltaTable
    lib, member = table.split(".", 1)
    loc = settings.table_location(lib, member)
    return DeltaTable.forName(spark, loc) if settings.catalog else DeltaTable.forPath(spark, loc)


def table_version(spark: SparkSession, settings, table: str) -> int | None:
    """Current Delta version of LIB.MEMBER; None if the table does not exist."""
    if not table_exists(spark, settings, table):
        return None
    return _delta(spark, settings, table).history(1).collect()[0]["version"]


def restore_version(spark: SparkSession, settings, table: str, version: int | None) -> None:
    """Undo writes made after `version` (RESTORE); version None = the table did not exist, drop it."""
    lib, member = table.split(".", 1)
    if version is None:
        if not table_exists(spark, settings, table):
            return
        loc = settings.table_location(lib, member)
        if settings.catalog:
            spark.sql(f"DROP TABLE IF EXISTS {loc}")
        else:
            shutil.rmtree(loc)
        return
    _delta(spark, settings, table).restoreToVersion(version)
