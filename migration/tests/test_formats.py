"""Format mappings vs the SAS-generated probe (golden/formats__probe.csv)."""
import csv

import pytest
from pyspark.sql import functions as F

from migration.utils import formats as fx
from migration.utils.formats import FormatCatalog

STANDARD = {"DOLLAR18.2": lambda c: fx.dollar(c, 2), "5.1": lambda c: fx.w_d(c, 1),
            "4.": lambda c: fx.w_d(c, 0), "DATE9.": lambda c: fx.date9(fx.from_sas_date(c))}


@pytest.fixture(scope="module")
def probe(golden):
    path = golden / "formats__probe.csv"
    if not path.exists():
        pytest.skip("formats__probe.csv missing (run docker/sas/export_format_probe.sas)")
    with path.open(newline="") as fh:
        return list(csv.DictReader(fh))


@pytest.fixture(scope="module")
def catalog():
    return FormatCatalog.from_csv()


def _ours(spark, catalog, rows):
    data = [(int(r["VEC_ID"]), r["FMTNAME"], r["TYPE"], r["CVAL"] or None,
             float(r["NVAL"]) if r["NVAL"] not in ("", ".") else None) for r in rows]
    df = spark.createDataFrame(data, "VEC_ID int, FMTNAME string, TYPE string, CVAL string, NVAL double")
    out = []
    for name in sorted({r["FMTNAME"] for r in rows}):
        sub = df.filter(F.col("FMTNAME") == name)
        if name in STANDARD:
            col = STANDARD[name](F.col("NVAL"))
        else:
            col = catalog.column("CVAL" if catalog.type_of(name) == "C" else "NVAL", name)
        out += sub.select("VEC_ID", col.alias("LABEL")).collect()
    return {r.VEC_ID: r.LABEL for r in out}


def test_catalog_covers_every_estate_format(catalog):
    assert set(catalog.names) == {"ACCTTYPE", "ACCTSTAT", "RISKRATE", "TXNCAT", "DELQBKT", "BALRANGE",
                                  "REGION", "CUSTSEG", "LNPURP", "POLTYPE", "CLMSTAT", "RISKCAT",
                                  "COVTYPE", "LOSSRANGE"}


# OpenSAS shows a numeric value that matches no range (and has no OTHER) rounded to
# an integer; SAS 9.4 uses BEST. ("29.5"). We follow SAS 9.4. Only fractional
# DELQBKT inputs hit this, and DAYS_PAST_DUE is integral in every source.
OPENSAS_DIVERGENCES = {("DELQBKT", v) for v in
                       ("-0.5", "-0.01", "0.01", "0.5", "29.5", "59.5", "89.5", "119.5", "179.5")}


def test_every_probe_vector_matches_sas(spark, catalog, probe):
    ours = _ours(spark, catalog, probe)
    diffs = [(r["FMTNAME"], r["CVAL"] or r["NVAL"], r["LABEL"], ours[int(r["VEC_ID"])])
             for r in probe if ours[int(r["VEC_ID"])] != r["LABEL"]
             and (r["FMTNAME"], r["NVAL"]) not in OPENSAS_DIVERGENCES]
    assert not diffs, f"{len(diffs)} mismatches (fmt, value, sas, ours): {diffs[:40]}"


@pytest.mark.parametrize("fmt", ["ACCTTYPE", "TXNCAT", "POLTYPE", "CLMSTAT"])
def test_join_path_equals_when_path(spark, catalog, fmt):
    vals = [(v,) for v in ["CHK", "DEP", "AUTO", "OPEN", "ZZZ", None, "chk", "PAID "]]
    df = spark.createDataFrame(vals, "V string")
    a = catalog.apply(df, "V", fmt, "L", how="when").orderBy("V").collect()
    b = catalog.apply(df, "V", fmt, "L", how="join").orderBy("V").collect()
    assert a == b


def test_opensas_divergences_follow_sas94_best(spark, catalog, probe):
    rows = [r for r in probe if (r["FMTNAME"], r["NVAL"]) in OPENSAS_DIVERGENCES]
    assert len(rows) == len(OPENSAS_DIVERGENCES)
    ours = _ours(spark, catalog, rows)
    for r in rows:
        assert ours[int(r["VEC_ID"])] == str(float(r["NVAL"])).rstrip("0").rstrip("."), r
