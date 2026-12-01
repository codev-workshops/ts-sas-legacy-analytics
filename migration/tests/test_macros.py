"""Phase 2: ported Macro/ utilities vs SAS behaviour.

Reference data: golden/macros__*.csv from docker/sas/export_macro_probe.sas
(OpenSAS runs the SAS step each macro wraps on the same sample data)."""
import csv

import pytest
from pyspark.sql import functions as F

from migration.utils import macros as M
from migration.utils.macros import ParmError

LONG = [("a", "G1", 1.0, 2.0, None), ("a", "G2", 3.0, 4.0, 5.0), ("b", "G1", 6.0, None, 7.0),
        ("c", "G3", 8.0, 9.0, 10.0), ("c", "G3", 8.0, 9.0, 11.0)]


@pytest.fixture(scope="module")
def long(spark):
    return spark.createDataFrame(LONG, "id string, grp string, v1 double, v2 double, v3 double")


def _golden(golden, name):
    path = golden / f"macros__{name}.csv"
    if not path.exists():
        pytest.skip(f"{path} missing - run docker/sas/export_macro_probe.sas")
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


def _norm(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return v


def _rows(df):
    return [{k: _norm(v) for k, v in r.asDict().items()} for r in df.collect()]


@pytest.mark.parametrize("name,kwargs", [
    ("transpose_by", dict(by="id", var="v1 v2")),
    ("transpose_id", dict(by="id", var="v1", id="grp", prefix="val_")),
    ("transpose_all", dict()),
])
def test_transpose_matches_proc_transpose(golden, long, name, kwargs):
    df = long.where("grp <> 'G3'") if name == "transpose_id" else long
    want = [{k: _norm(v) for k, v in r.items()} for r in _golden(golden, name)]
    got = _rows(M.transpose(df, **kwargs))
    assert [list(r) for r in got[:1]] == [list(r) for r in want[:1]]
    assert got == want


def test_transpose_options(long):
    out = M.transpose(long.where("id = 'b'"), by="id", var="v1", name=None, col="value")
    assert out.columns == ["id", "value"] and out.first()["value"] == 6.0
    with pytest.raises(ParmError):
        M.transpose(long.select("id", "grp"))


def test_nobs_and_empty_match_sas(spark, settings, golden, long):
    long.createOrReplaceTempView("long")
    long.limit(0).createOrReplaceTempView("empty")
    want = {r["probe"]: (int(r["nobs"]), r["empty"] == "1") for r in _golden(golden, "counts")}
    cases = {"long": ("WORK.LONG", None), "empty": ("empty", None),
             "long_where_v3_gt_5": ("long", "v3 > 5"), "long_where_none": (long, "grp = 'XX'")}
    for probe, (data, where) in cases.items():
        assert (M.nobs(spark, settings, data, where), M.empty(spark, settings, data, where)) == want[probe]
    with pytest.raises(ParmError, match="does not exist"):
        M.nobs(spark, settings, "WORK.DOESNOTEXIST")
    with pytest.raises(ParmError, match="does not exist"):
        M.empty(spark, settings, "CURATED.DOESNOTEXIST")


def test_nobs_on_lakehouse_and_jdbc(spark, settings):
    assert M.nobs(spark, settings, "RAW_BANK.DAILY_RATES") == 455
    assert M.nobs(spark, settings, "TERA_DW.FRAUD_INDICATORS") == 45
    assert not M.empty(spark, settings, "ORA_DW.CUST_ACCOUNTS")


def test_kill_work(spark, settings, golden):
    want = {(r["step"], r["member"]): r["exists"] == "1" for r in _golden(golden, "kill")}
    for m in ("K1", "K2", "K3", "KEEPME"):
        spark.range(1).createOrReplaceTempView(m)
    assert M.kill(spark, settings, delete="K1") == ["K1"]
    for m in ("K1", "K2", "K3"):
        assert M.exist(spark, settings, m) == want[("delete", m)]
    # SAVE=: OpenSAS ignores PROC DATASETS SAVE (it deletes nothing); SAS 9.4
    # deletes every other member, which is what %kill(save=) relies on.
    keep = [m for m in M._members(spark, settings, "WORK") if m not in ("K2", "K3")]
    M.kill(spark, settings, save=keep)
    assert not M.exist(spark, settings, "K2") and not M.exist(spark, settings, "K3")
    assert M.exist(spark, settings, "KEEPME")
    M.kill(spark, settings, data="KEEPME")
    assert not M.exist(spark, settings, "KEEPME")


def test_kill_lakehouse_and_readonly(spark, settings):
    from migration.config.sources import write_table
    for m in ("KILL_A", "KILL_B"):
        write_table(spark.range(3), settings, f"ARCHIVE.{m}")
    assert M.kill(spark, settings, data="ARCHIVE.KILL_A") == ["KILL_A"]
    assert M.exist(spark, settings, "ARCHIVE.KILL_B") and not M.exist(spark, settings, "ARCHIVE.KILL_A")
    M.kill(spark, settings, lib="ARCHIVE", delete="KILL_B")
    assert not M.exist(spark, settings, "ARCHIVE.KILL_B")
    assert M.kill(spark, settings, lib="RAW_BANK") == []      # readonly: untouched
    assert M.kill(spark, settings, lib="ORA_DW") == []
    assert M.exist(spark, settings, "RAW_BANK.DAILY_RATES")
    with pytest.raises(ParmError, match="Only one of"):
        M.kill(spark, settings, save="A", delete="B")


def test_get_dups_matches_sql(golden, long):
    want = [{k: _norm(v) for k, v in r.items()} for r in _golden(golden, "dups")]
    assert _rows(M.get_dups(long, "id grp")) == want
    assert M.get_dups(long, "id grp", proc="sql").count() == 2
    assert M.get_dups(long, ["id"]).count() == 2  # a and c


def test_varlist_varexist_match_dictionary_columns(golden, long):
    cols = _golden(golden, "columns")
    assert M.varlist(long, upcase=True) == [r["name"] for r in cols]
    for r in cols:
        assert M.varexist(long, r["name"]) == int(r["varnum"])
        assert M.varexist(long, r["name"], "type") == ("C" if r["type"] == "char" else "N")
    assert M.varexist(long, "nope") == 0
    assert M.varlist(long) == ["id", "grp", "v1", "v2", "v3"]


def test_is_num_matches_macro_body(spark, golden):
    want = _golden(golden, "isnum")
    df = spark.createDataFrame([(r["char"],) for r in want] + [("NaN",), ("Infinity",), ("",)], "char string")
    got = {r["char"]: r for r in df.select("char", M.is_num("char").alias("n")).select("char", "n.*").collect()}
    flags = ["IsNum", "IsNum2", "IsInt", "IsFloat", "IsNotNeg", "IsPos"]
    for r in want:
        assert [got[r["char"]][f] for f in flags] == [int(r[f]) for f in flags], r["char"]
    assert got["NaN"]["IsNum"] == 0 and got["Infinity"]["IsNum"] == 0
    assert got[""]["IsNum2"] == 1 and got[""]["IsNum"] == 0


def test_hash_lookup_is_first_wins_broadcast_join(spark):
    facts = spark.createDataFrame([("a", 1), ("b", 2), ("z", 3)], "acct string, amt int")
    dim = spark.createDataFrame([("a", "L1"), ("a", "L2"), ("b", "L3")], "acct string, Lev_Id string")
    out = {r["acct"]: r["Lev_Id"] for r in M.hash_lookup(facts, dim, keys="acct", vars="Lev_Id").collect()}
    assert out == {"a": "L1", "b": "L3", "z": None}
    inner = M.hash_lookup(facts, dim, keys="acct", vars="Lev_Id", how="inner")
    assert inner.count() == 2
    plan = inner._jdf.queryExecution().executedPlan().toString()
    assert "BroadcastHashJoin" in plan or "BroadcastNestedLoopJoin" in plan


# ---- %parmv: behaviour derived from Macro/parmv.sas -------------------------
@pytest.mark.parametrize("value,kw,want", [
    ("ne", dict(val="ALL NE SE MW SW W NW"), "NE"),
    ("", dict(val="ALL NE SE", default="ALL"), "ALL"),
    ("yes", dict(val="0 1"), True), ("off", dict(val="0 1"), False), ("", dict(val="0 1"), False),
    ("12", dict(val="POSITIVE"), 12), ("0", dict(val="NONNEGATIVE"), 0),
    ("Mixed Case", dict(case="N", words=True), "Mixed Case"),
    ("abc", dict(case="L"), "abc"), ("31JAN2024", dict(req=True), "31JAN2024"),
])
def test_parmv_accepts(value, kw, want):
    assert M.parmv("p", value, **kw) == want


@pytest.mark.parametrize("value,kw,match", [
    ("XX", dict(val="ALL NE SE"), "Allowable values are: ALL NE SE"),
    ("", dict(req=True), "A value for the P parameter is required"),
    ("a b", dict(), "may not have multiple values"),
    ("0", dict(val="POSITIVE"), "Only positive integers"),
    ("-1", dict(val="NONNEGATIVE"), "non-negative"),
    ("maybe", dict(val="0 1"), r"0 \(or OFF NO N FALSE F\) 1 \(or ON YES Y TRUE T\)"),
    ("x", dict(msg="Run date is required"), "Run date is required"),
])
def test_parmv_rejects(value, kw, match):
    with pytest.raises(ParmError, match=match):
        M.parmv("p", value, **kw)


def test_seplist_and_squote():
    assert M.seplist("a b c", prefix="d.") == "d.a,d.b,d.c"
    assert M.seplist("a b", nest="QQ") == '"a","b"'
    assert M.seplist("x|y", indlm="|", dlm=" ", nest="p") == "(x) (y)"
    assert M.seplist("Lev1 Lev2", prefix="l.", suffix=" as L") == "l.Lev1 as L,l.Lev2 as L"
    assert M.seplist("") == ""
    assert M.squote("O'Brien") == "'O''Brien'"
    with pytest.raises(ParmError):
        M.seplist("a", nest="X")
