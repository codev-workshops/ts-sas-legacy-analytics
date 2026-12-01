"""Phase 3: SAS semantics of the migrated jobs on small inputs, plus the golden harness."""
import os
import subprocess
import sys
from datetime import date

import pytest
from pyspark.sql import functions as F

from migration.jobs.banking import daily_transaction_processing as D
from migration.jobs.banking import monthly_regulatory_reporting as M
from migration.jobs.hierarchy import parent_child_index as P
from migration.jobs.insurance import claims_processing as C
from migration.utils.sasdates import intck_month, intnx_month, le, lt
from migration.utils.summary import proc_summary


def test_running_balance_retain_by_group(spark):
    df = spark.createDataFrame(
        [("A", date(2024, 1, 2), "T2", "WDR", 30.0, 100.0), ("A", date(2024, 1, 1), "T1", "DEP", 50.0, 100.0),
         ("A", date(2024, 1, 2), "T3", "TRF", -5.0, 100.0), ("B", date(2024, 1, 1), "T4", "FEE", -2.0, 10.0),
         ("O", date(2024, 1, 1), "T5", "DEP", 1.0, None), ("O", date(2024, 1, 2), "T6", "DEP", 1.0, None)],
        "ACCOUNT_ID string, TRANSACTION_DATE date, TRANSACTION_ID string, TRANSACTION_TYPE string, "
        "TRANSACTION_AMOUNT double, PRE_TXN_BALANCE double")
    got = {r.TRANSACTION_ID: r.RUNNING_BALANCE for r in D.running_balance(df).collect()}
    assert got == {"T1": 150.0, "T2": 120.0, "T3": 115.0, "T4": 8.0, "T5": None, "T6": None}


def test_anomaly_missing_balance_is_overdraft(spark):
    wb = spark.createDataFrame([("X", "DEP", 10.0, None, None, None)],
                               "ACCOUNT_ID string, TRANSACTION_TYPE string, TRANSACTION_AMOUNT double, "
                               "PRE_TXN_BALANCE double, RUNNING_BALANCE double, CUSTOMER_ID string")
    st = spark.createDataFrame([], "ACCOUNT_ID string, AVG_TXN_AMT double, STD_TXN_AMT double")
    assert [r.ANOMALY_TYPE for r in D.anomalies(wb, st).collect()] == ["OVERDRAFT"]  # SAS: . < 0


def test_validate_first_failing_rule_wins(spark):
    feed = spark.createDataFrame(
        [("T1", "A", "XXX", 2e7, date(2024, 1, 1)), ("T2", "A", "XXX", 1.0, date(2024, 3, 1)),
         ("T3", "", "DEP", 1.0, date(2024, 1, 1)), ("T4", "A", "DEP", 1.0, date(2024, 1, 31))],
        "TRANSACTION_ID string, ACCOUNT_ID string, TRANSACTION_TYPE string, TRANSACTION_AMOUNT double, "
        "TRANSACTION_DATE date")
    ok, rej = D.validate(feed, date(2024, 1, 31))
    reasons = {r.TRANSACTION_ID: r.REJECT_REASON for r in rej.collect()}
    assert reasons == {"T1": "Amount exceeds threshold: $20,000,000.00", "T2": "Invalid transaction type: XXX",
                       "T3": "Missing ACCOUNT_ID"}
    assert [r.TRANSACTION_ID for r in ok.collect()] == ["T4"]


def test_mtg_missing_ltv_gets_035_weight(spark):
    df = spark.createDataFrame([("MTG", None), ("MTG", 0.9), ("CD", None)], "ACCOUNT_TYPE string, LTV double")
    assert [r.w for r in df.select(M.risk_weight().alias("w")).collect()] == [0.35, 0.50, 0.0]


def test_sas_missing_comparisons(spark):
    df = spark.createDataFrame([(None, 1.0), (2.0, None), (1.0, 1.0)], "x double, y double")
    rows = df.select(lt("x", "y").alias("lt"), le("x", "y").alias("le")).collect()
    assert [(r.lt, r.le) for r in rows] == [(True, True), (False, False), (False, True)]


def test_intck_intnx_month(spark):
    r = spark.range(1).select(intck_month(F.lit(date(2023, 12, 31)), F.lit(date(2024, 1, 1))).alias("a"),
                              intnx_month(F.lit(date(2024, 1, 31)), 3).alias("b")).first()
    assert (r.a, r.b) == (1, date(2024, 4, 1))


def test_proc_summary_types_and_order(spark):
    df = spark.createDataFrame([("a", "x", 1.0), ("a", "y", 2.0), ("b", "x", 4.0)], "g string, h string, v double")
    rows = [tuple(r) for r in proc_summary(df, ["g", "h"], ["v"], types=[["g"], ["h"], []]).collect()]
    assert rows == [(None, None, 0.0, 3.0, 7.0), (None, "x", 1.0, 2.0, 5.0), (None, "y", 1.0, 1.0, 2.0),
                    ("a", None, 2.0, 2.0, 3.0), ("b", None, 2.0, 1.0, 4.0)]


def test_hierarchy_cycle_and_duplicates_raise(spark):
    with pytest.raises(P.HierarchyError):
        P.ancestry(P.source_df(spark, [("A", "B", 1), ("B", "A", 1)])).collect()
    with pytest.raises(P.HierarchyError):
        P.source_df(spark, [("A", None, 1), ("A", None, 2)])


def test_hierarchy_depth_is_data_driven(spark):
    out = P.run_code(spark, [("R", None, 1), ("C1", "R", 1), ("C2", "C1", 1), ("C3", "C2", 1)])
    assert out["max_hier"] == 4
    assert out["dim_acct"].columns == ["Lev1", "Lev2", "Lev3", "Lev4", "acct"]
    assert tuple(out["dim_acct"].where("acct = 'C1'").first()) == ("R", "C1", "C1", "C1", "C1")


def test_claims_adjudication_rules(spark):
    fc = spark.createDataFrame(
        [("H", 90.0, 1000.0, 1e5, 100.0, "AUTO"), ("S", 10.0, 1000.0, 1e5, 1500.0, "HOME"),
         ("T", None, 20000.0, 1e5, 100.0, "WL"), ("P", 60.0, 60000.0, 1e5, 100.0, "WL")],
        "CLAIM_ID string, FRAUD_SCORE double, CLAIMED_AMOUNT double, SUM_INSURED double, DEDUCTIBLE double, "
        "POLICY_TYPE string")
    fc = fc.withColumn("FRAUD_RISK", F.when(F.col("FRAUD_SCORE") >= 80, "HIGH")
                       .when(F.col("FRAUD_SCORE") >= 50, "MEDIUM").otherwise("LOW"))
    got = {r.CLAIM_ID: (r.ADJUDICATION_RESULT, r.ADJUDICATION_REASON, r.APPROVED_AMOUNT)
           for r in C.adjudicate(fc).collect()}
    assert got == {"H": ("DENY", "High fraud risk - SIU referral", 0.0),
                   "S": ("APPR", "Auto-approved: low risk, small claim", 0.0),
                   "T": ("APPR", "Auto-approved: within 25% of sum insured", 19900.0),
                   "P": ("PEND", "Medium fraud risk; Large claim; Exceeds 25% threshold", None)}


def test_feed_missing_aborts(spark, settings):
    with pytest.raises(D.FeedMissing):
        D.run(spark, settings, txn_date=date(1999, 1, 1))


@pytest.mark.skipif(not os.environ.get("PHASE3_GOLDEN"), reason="set PHASE3_GOLDEN=1 (full harness, ~5 min)")
def test_phase3_golden_harness(tmp_path):
    env = {**os.environ, "LAKEHOUSE_ROOT": str(tmp_path / "lh")}
    r = subprocess.run([sys.executable, "-m", "migration.scripts.run_phase3", "--json", str(tmp_path / "o.json")],
                       env=env, capture_output=True, text=True)
    fails = [ln for ln in r.stdout.splitlines() if ln.startswith("FAIL")]
    assert r.returncode == 0 and not fails, fails or r.stderr[-2000:]
