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


IDS = [("A", 1.0, "Q1", 10.0), ("A", 2.0, "Q 2", 20.0), ("A", 10.0, "Q-x", 30.0), ("B", 1.0, "Q1", 40.0)]


@pytest.mark.parametrize("name,kwargs", [
    ("transpose_numid", dict(by="k", var="n", id="tid", prefix="v")),
    ("transpose_badid", dict(by="k", var="n", id="tag")),
])
def test_transpose_id_names_match_proc_transpose(spark, golden, name, kwargs):
    df = spark.createDataFrame(IDS, "k string, tid double, tag string, n double")
    want = [{k: _norm(v) for k, v in r.items()} for r in _golden(golden, name)]
    got = _rows(M.transpose(df, **kwargs))
    assert [list(r) for r in got] == [list(r) for r in want]
    assert got == want


def test_transpose_copy_case_and_dates(spark):
    import datetime as dt
    df = spark.createDataFrame([("g", 1.0, 2.0, "c1"), ("g", 3.0, 4.0, "c2"), ("g", 5.0, 6.0, "c3")],
                               "g string, x double, y double, c string")
    out = M.transpose(df, by="g", var="x y", copy=["c"])
    assert out.columns == ["g", "c", "_NAME_", "COL1", "COL2", "COL3"]  # SAS 9.4 Output 73.10 order
    assert [tuple(r) for r in out.collect()] == [("g", "c1", "x", 1.0, 3.0, 5.0), ("g", "c2", "y", 2.0, 4.0, 6.0),
                                                 ("g", "c3", None, None, None, None)]
    # SAS 9.4 PROC TRANSPOSE Example 6 shape: one VAR, every observation kept
    ex6 = spark.createDataFrame([(s, t, float(t)) for s in ("S1", "S2") for t in range(7)],
                                "subj string, t int, v double")
    assert M.transpose(ex6, by="subj", var="v", copy=["t"]).count() == 14
    ids = spark.createDataFrame([("A", -1.0, 1.0), ("A", 2.5, 2.0), ("A", 3.0, 3.0)], "k string, i double, n double")
    assert M.transpose(ids, by="k", var="n", id="i").columns == ["k", "_NAME_", "_N1", "_2D5", "_3"]
    long_id = spark.createDataFrame([("A", "x" * 40, 1.0)], "k string, tag string, n double")
    assert M.transpose(long_id, by="k", var="n", id="tag").columns[-1] == "x" * 32
    cs = spark.createDataFrame([("A", "q1", 1.0), ("B", "Q1", 2.0)], "k string, tag string, n double")
    assert M.transpose(cs, by="k", var="n", id="tag").columns == ["k", "_NAME_", "q1"]
    with pytest.raises(ParmError, match="occurs twice"):
        M.transpose(spark.createDataFrame([("A", "q1", 1.0), ("A", "Q1", 2.0)], "k string, tag string, n double"),
                    by="k", var="n", id="tag")
    ds = spark.createDataFrame([("A", dt.date(2024, 1, 31), 1.0), ("A", dt.date(2024, 2, 29), 2.0)],
                               "k string, d date, n double")
    assert M.transpose(ds, by="k", var="n", id="d").columns == ["k", "_NAME_", "_31JAN2024", "_29FEB2024"]


def test_is_num_overflow_is_missing(spark):
    r = spark.createDataFrame([("1e400",), ("-1e400",)], "c string").select(M.is_num("c").alias("n")).collect()
    assert all(tuple(x["n"]) == (0, 0, 0, 0, 0, 0) for x in r)


def test_transpose_id_errors_and_missing(spark):
    df = spark.createDataFrame([("A", "Q1", 1.0), ("A", "Q1", 2.0)], "k string, tag string, n double")
    with pytest.raises(ParmError, match='ID value "Q1" occurs twice'):
        M.transpose(df, by="k", var="n", id="tag")
    df = spark.createDataFrame([("A", "Q1", 1.0), ("A", None, 2.0), ("A", " ", 3.0), ("B", "1x", 4.0)],
                               "k string, tag string, n double")
    out = M.transpose(df, by="k", var="n", id="tag")
    assert out.columns == ["k", "_NAME_", "Q1", "_1x"]  # missing IDs left out (SAS 9.4)
    mixed = spark.createDataFrame([("A", "x", 1.0), ("A", "y", 2.5)], "k string, c string, n double")
    assert [list(r) for r in M.transpose(mixed, by="k", var="c n").collect()] == \
        [["A", "c", "x", "y"], ["A", "n", "1", "2.5"]]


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


DUPSRC = [("p", 1.0, 10.0), ("p", 1.0, 20.0), ("q", 2.0, 5.0), (None, None, 40.0), (None, None, 50.0)]


def _miss(v):
    return None if v in (None, "", ".") else _norm(v)


@pytest.mark.parametrize("proc,name", [("SQL", "dups_sql"), ("MEANS", "dups_means")])
def test_get_dups_matches_macro_bodies(spark, golden, proc, name):
    df = spark.createDataFrame(DUPSRC, "a string, b double, x double")
    want = [{k: _miss(v) for k, v in r.items()} for r in _golden(golden, name)]
    got = [{k: _miss(v) for k, v in r.asDict().items()} for r in M.get_dups(df, "a b", proc=proc).collect()]
    assert [list(r) for r in got[:1]] == [list(r) for r in want[:1]]
    assert got == want


def test_get_dups_matches_sql(golden, long):
    want = [{k: _norm(v) for k, v in r.items()} for r in _golden(golden, "dups")]
    assert _rows(M.get_dups(long, "id grp").select("id", "grp", "count")) == want
    assert M.get_dups(long, "id grp", proc="sql").count() == 2
    with pytest.raises(ParmError, match="not present"):
        M.get_dups(long, "nope")
    assert M.get_dups(long, "ID GRP").columns == M.get_dups(long, "id grp").columns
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
    last = {r["acct"]: r["Lev_Id"] for r in M.hash_lookup(facts, dim, "acct", "Lev_Id", replace=True).collect()}
    assert last == {"a": "L2", "b": "L3", "z": None}
    multi = M.hash_lookup(facts, dim, "acct", "Lev_Id", multidata=True, how="inner")
    assert sorted((r["acct"], r["Lev_Id"]) for r in multi.collect()) == [("a", "L1"), ("a", "L2"), ("b", "L3")]
    nk = M.hash_lookup(spark.createDataFrame([(None, 1)], "acct string, amt int"),
                       spark.createDataFrame([(None, "LN")], "acct string, Lev_Id string"), "acct", "Lev_Id")
    assert nk.first()["Lev_Id"] == "LN"  # find() matches missing to missing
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


def test_best_matches_sas_put(golden):
    from migration.utils.formats import best_str
    rows = _golden(golden, "best")
    assert len(rows) >= 20
    bad = [(r["xs"], r["b12"], best_str(float(r["xs"]), 12), r["b8"], best_str(float(r["xs"]), 8))
           for r in rows
           if (best_str(float(r["xs"]), 12), best_str(float(r["xs"]), 8)) != (r["b12"], r["b8"])]
    assert not bad, bad


def test_transpose_tiny_numeric_ids_are_distinct(spark):
    df = spark.createDataFrame([("A", 1e-11, 1.0), ("A", 2e-11, 2.0)], "k string, i double, n double")
    assert M.transpose(df, by="k", var="n", id="i").columns == ["k", "_NAME_", "_1EN11", "_2EN11"]


def test_transpose_col_renames_like_macro(spark, caplog):
    df = spark.createDataFrame([("g", 1.0), ("g", 2.0), ("g", 3.0)], "g string, x double")
    assert M.transpose(df, by="g", var="x", col="measures").columns == ["g", "_NAME_", "measures", "COL2", "COL3"]
    assert M.transpose(df, by="g", var="x", col=["a", "b", "c"]).columns == ["g", "_NAME_", "a", "b", "c"]
    assert M.transpose(df, by="g", var="x", prefix="v", col="a b").columns == ["g", "_NAME_", "a", "b", "v3"]
    with caplog.at_level("WARNING"):
        M.transpose(df, by="g", var="x", col="a b c d")
    assert "only 3 columns" in caplog.text
    with pytest.raises(ParmError, match="Only one of COL or ID"):
        M.transpose(df, by="g", var="x", id="x", col="a")


def test_transpose_mixed_missing_numeric_is_dot(spark):
    df = spark.createDataFrame([("A", None, "c")], "g string, x double, c string")
    assert [tuple(r) for r in M.transpose(df, by="g", var="x c").collect()] == [("A", "x", "."), ("A", "c", "c")]


def test_transpose_col_collisions_are_skipped(spark, caplog):
    df = spark.createDataFrame([("A", 1.0, 2.0), ("A", 3.0, 4.0), ("A", 5.0, 6.0), ("B", 7.0, 8.0)],
                               "g string, x double, y double")
    swap = M.transpose(df, by="g", var="x y", col="COL2 COL1")
    assert swap.columns == ["g", "_NAME_", "COL2", "COL1", "COL3"]
    assert [tuple(r) for r in swap.where("g = 'A'").collect()][0] == ("A", "x", 1.0, 3.0, 5.0)
    with caplog.at_level("WARNING"):
        for c, cols in [("COL2", ["g", "_NAME_", "COL1", "COL2", "COL3"]),
                        ("g", ["g", "_NAME_", "COL1", "COL2", "COL3"]),
                        ("_name_", ["g", "_NAME_", "COL1", "COL2", "COL3"]),
                        ("a a", ["g", "_NAME_", "a", "COL2", "COL3"])]:
            out = M.transpose(df, by="g", var="x y", col=c)
            assert out.columns == cols, c
            assert len({n.upper() for n in out.columns}) == len(out.columns)
    assert "already exists" in caplog.text


def test_transpose_date_and_timestamp_vars(spark):
    import datetime as dt
    df = spark.createDataFrame([("A", dt.date(2024, 1, 31), dt.datetime(2024, 1, 31, 10, 20, 30), 5.0, "c")],
                               "g string, d date, t timestamp, x double, c string")
    out = {r["_NAME_"]: r["COL1"] for r in M.transpose(df, by="g", var="d t x").collect()}
    assert out == {"d": 23406.0, "t": 2022315630.0, "x": 5.0}  # OpenSAS values
    assert {r["_NAME_"] for r in M.transpose(df, by="g").collect()} == {"d", "t", "x"}
    mixed = {r["_NAME_"]: r["COL1"] for r in M.transpose(df, by="g", var="d t c").collect()}
    assert mixed == {"d": "31JAN2024", "t": "31JAN2024:10:20:30", "c": "c"}
    with pytest.raises(ParmError, match="Unsupported VAR type"):
        M.transpose(spark.createDataFrame([("A", True)], "g string, b boolean"), by="g", var="b")


def test_transpose_timestamp_keeps_fractional_seconds(spark):
    import datetime as dt
    vals = [dt.datetime(2024, 1, 31, 10, 20, 30, 500000), dt.datetime(1955, 3, 15, 23, 59, 59, 250000),
            dt.datetime(1969, 12, 31, 23, 59, 59, 999000)]
    df = spark.createDataFrame([("A", t) for t in vals], "g string, t timestamp")
    got = M.transpose(df, by="g", var="t").first()
    assert [got["COL1"], got["COL2"], got["COL3"]] == pytest.approx([2022315630.5, -151372800.75, 315619199.999])
