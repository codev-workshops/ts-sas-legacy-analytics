"""Phase 1: every source table is reachable through config.sources (JDBC / Delta)
with the SAS loader's types, row counts and values. Requires
scripts/load_sources.py to have run and the warehouse containers to be up."""
import pytest
from pyspark.sql import functions as F

from migration.config.schemas import schema_for
from migration.config.settings import REPO_ROOT
from migration.config.sources import read_sas_csv, read_table, table_exists
from migration.scripts.load_sources import CSV_DIRS, seed_tables

TABLES = seed_tables("20240131")
_TYPES = {"C": "string", "N": "double", "D": "date"}


def _csv(table):
    lib, member = table.split(".")
    return REPO_ROOT / "Data" / "csv" / CSV_DIRS[lib] / f"{member}.csv"


@pytest.mark.parametrize("table", TABLES)
def test_reachable_with_sas_types(spark, settings, table):
    assert table_exists(spark, settings, table), f"{table} not reachable"
    df = read_table(spark, settings, table)
    got = {f.name.upper(): f.dataType.simpleString() for f in df.schema}
    want = {c: _TYPES[k] for c, k in schema_for(table)}
    assert got == want


@pytest.mark.parametrize("table", TABLES)
def test_values_match_seed_csv(spark, settings, table):
    src = read_sas_csv(spark, _csv(table), table)
    df = read_table(spark, settings, table).select(*[F.col(c) for c, _ in schema_for(table)])
    assert df.count() == src.count()
    assert df.exceptAll(src).count() == 0
    assert src.exceptAll(df).count() == 0


def test_read_only_librefs_refuse_writes(spark, settings):
    from migration.config.sources import write_table
    df = spark.createDataFrame([(1,)], "X int")
    for lib in ("ORA_DW", "TERA_DW", "RAW_BANK", "RAW_INS", "RAW"):
        with pytest.raises(PermissionError):
            write_table(df, settings, f"{lib}.PROBE")
