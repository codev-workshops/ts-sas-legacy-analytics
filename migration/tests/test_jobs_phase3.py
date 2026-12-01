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


# --- SAS missing-value semantics (Phase 3 gate attempt 1, D1) ---------------------------------

def test_sas_gt_ge(spark):
    from migration.utils.sasdates import ge, gt
    df = spark.createDataFrame([(1.0, None), (None, 1.0), (None, None), (2.0, 2.0)], "x double, y double")
    assert [(r.gt, r.ge) for r in df.select(gt("x", "y").alias("gt"), ge("x", "y").alias("ge")).collect()] == \
        [(True, True), (False, False), (False, True), (False, True)]


def _claims_frames(spark):
    feed = spark.createDataFrame(
        [("C1", "P1", "K", date(2024, 1, 10), 500.0), ("C2", "P2", "K", date(2024, 1, 10), 500.0),
         ("C3", "P3", "K", date(2024, 1, 10), 500.0)],
        "CLAIM_ID string, POLICY_ID string, CLAIMANT_ID string, LOSS_DATE date, CLAIMED_AMOUNT double")
    pol = spark.createDataFrame(
        [("P1", "ACTIVE", "AUTO", 1e5, 100.0, date(2023, 1, 1), None),
         ("P2", "ACTIVE", "AUTO", None, 100.0, date(2023, 1, 1), date(2025, 1, 1)),
         ("P3", "ACTIVE", "AUTO", 1e5, 100.0, None, date(2025, 1, 1))],
        "POLICY_ID string, STATUS string, POLICY_TYPE string, SUM_INSURED double, DEDUCTIBLE double, "
        "EFFECTIVE_DATE date, EXPIRATION_DATE date")
    return feed, pol


def test_claims_missing_expiry_and_sum_insured_rejected(spark):
    feed, pol = _claims_frames(spark)
    ok, bad = C.validate(feed, pol)
    assert {r["CLAIM_ID"]: r["__err"] for r in bad.collect()} == {"C1": "outside period", "C2": "exceeds SI"}
    assert [r.CLAIM_ID for r in ok.collect()] == ["C3"]      # . < LOSS_DATE: not before a missing start


def test_pend_reason_missing_sum_insured(spark):
    fc = spark.createDataFrame([("X", 10.0, 100.0, None, 0.0, "WL", "MEDIUM")],
                               "CLAIM_ID string, FRAUD_SCORE double, CLAIMED_AMOUNT double, SUM_INSURED double, "
                               "DEDUCTIBLE double, POLICY_TYPE string, FRAUD_RISK string")
    assert C.adjudicate(fc).first().ADJUDICATION_REASON == "Medium fraud risk; Exceeds 25% threshold"


def test_policy_missing_effective_is_in_force_and_blank_class_dropped(spark):
    from migration.jobs.insurance import policy_valuation as V
    pol = spark.createDataFrame(
        [("Q1", "C", "AUTO", None, date(2024, 6, 30), 1200.0, "ACTIVE"),
         ("Q2", "C", None, date(2023, 1, 1), date(2024, 6, 30), 1200.0, "ACTIVE"),
         ("Q3", "C", "AUTO", date(2023, 1, 1), None, 1200.0, "ACTIVE")],
        "POLICY_ID string, CUSTOMER_ID string, POLICY_TYPE string, EFFECTIVE_DATE date, EXPIRATION_DATE date, "
        "ANNUAL_PREMIUM double, STATUS string")
    for c in ["SUM_INSURED", "DEDUCTIBLE"]:
        pol = pol.withColumn(c, F.lit(None).cast("double"))
    for c in ["RISK_CATEGORY", "UNDERWRITING_CLASS", "AGENT_ID", "BRANCH_CODE"]:
        pol = pol.withColumn(c, F.lit(None).cast("string"))
    inf = V.inforce(pol, date(2024, 1, 31), "ALL")
    assert sorted(r.POLICY_ID for r in inf.collect()) == ["Q1", "Q2"]
    assert inf.where("POLICY_ID = 'Q1'").first().POLICY_AGE_MONTHS is None
    pv = inf.withColumn("TOTAL_INCURRED", F.lit(1.0)).withColumn("TOTAL_PAID", F.lit(0.0)) \
        .withColumn("TOTAL_RESERVE", F.lit(0.0)).withColumn("IBNR_ESTIMATE", F.lit(0.0))
    assert [r.POLICY_TYPE for r in V.loss_ratio_summary(pv).collect()] == ["AUTO"]


def test_neg_bal_missing_balance_and_missing_open_date(spark):
    from migration.jobs.banking import load_customer_accounts as L
    a = spark.createDataFrame(
        [("A1", "U1", "CHK", None, "A", None), ("A2", "U1", "SAV", -5.0, "A", date(2020, 1, 1)),
         ("A3", "U1", "SAV", 5.0, "C", date(2020, 1, 1))],
        "ACCOUNT_ID string, CUSTOMER_ID string, ACCOUNT_TYPE string, CURRENT_BALANCE double, ACCOUNT_STATUS string, "
        "OPEN_DATE date")
    d = spark.createDataFrame([("U1", "NE")], "CUSTOMER_ID string, REGION_CODE string")
    j = L.join_filter(a, d, date(2024, 1, 31))
    assert sorted(r["ACCOUNT_ID"] for r in j.select("a.ACCOUNT_ID").collect()) == ["A1", "A2"]
    der = j.select("a.*").withColumn("UTILIZATION_PCT", F.lit(None).cast("double")) \
        .withColumn("RISK_RATING", F.lit(1.0))
    rules = L.exceptions(der).where("__rule = 1")
    assert sorted(r.ACCOUNT_ID for r in rules.collect()) == ["A1", "A2"]


def test_bureau_latest_missing_score_date_matches(spark):
    from migration.jobs.banking import credit_risk_scoring as R
    cols = ", ".join(f"{c} double" for c in R.BUREAU if c != "SCORE_DATE")
    b = spark.createDataFrame([], f"CUSTOMER_ID string, SCORE_DATE date, {cols}")
    rows = [("U1", date(2023, 12, 1)), ("U1", date(2024, 1, 15)), ("U1", date(2024, 3, 1)), ("U2", None),
            ("U3", date(2024, 5, 1))]
    b = spark.createDataFrame([(c, d_, float(i)) + (None,) * (len(b.columns) - 3) for i, (c, d_) in enumerate(rows)],
                              b.schema)
    got = sorted((r.CUSTOMER_ID, r.FICO_SCORE) for r in R.bureau_latest(b, date(2024, 1, 31)).collect())
    assert got == [("U1", 1.0), ("U2", 3.0)]   # U3: max is missing and it has no missing-date row


def test_hierarchy_orphan_parent_raises(spark):
    with pytest.raises(P.HierarchyError, match="not in source"):
        P.ancestry(P.source_df(spark, [("A", None, 1), ("B", "Z", 1)])).collect()


# --- Phase 3 gate attempt 2: D3 null-safe SQL joins, D4 formatted CLASS grouping ----------------

def test_sql_join_matches_missing_keys(spark):
    from migration.utils.sasdates import sql_join
    a = spark.createDataFrame([("A1", 1.0), (None, 2.0)], "ACCOUNT_ID string, X double")
    b = spark.createDataFrame([("A1", 10.0), (None, 20.0)], "ACCOUNT_ID string, Y double")
    assert sorted((r.ACCOUNT_ID or "", r.Y) for r in sql_join(a, b, "ACCOUNT_ID", "left").collect()) == \
        [("", 20.0), ("A1", 10.0)]


def test_migration_matrix_null_account_id(spark):
    from migration.jobs.banking import credit_risk_scoring as R
    s = spark.createDataFrame([(None, 3.0, 0.1, 5.0)], "ACCOUNT_ID string, NEW_RISK_RATING double, PD double, "
                                                        "EXPECTED_LOSS double")
    a = spark.createDataFrame([(None, 2.0, date(2024, 1, 31))], "ACCOUNT_ID string, RISK_RATING double, "
                                                                 "SNAPSHOT_DATE date")
    assert [r.MIGRATION_DIRECTION for r in R.migration_matrix(s, a, date(2024, 1, 31)).collect()] == ["DOWNGRADE"]


def test_loss_ratio_summary_groups_formatted_policy_type(spark):
    from migration.jobs.insurance import policy_valuation as V
    pv = spark.createDataFrame(
        [("TRVL", 100.0, 10.0), ("PET", 50.0, 5.0), ("AUTO", 10.0, 1.0), ("", 1.0, 1.0)],
        "POLICY_TYPE string, YTD_EARNED_PREMIUM double, TOTAL_INCURRED double")
    for c in ["TOTAL_PAID", "TOTAL_RESERVE", "IBNR_ESTIMATE"]:
        pv = pv.withColumn(c, F.lit(0.0))
    got = [(r.POLICY_TYPE, r.N_POLICIES, r.TOTAL_EARNED) for r in V.loss_ratio_summary(pv).collect()]
    assert got == [("AUTO", 1.0, 10.0), ("PET", 2.0, 150.0)]   # PET+TRVL -> $POLTYPE. 'Unknown'


def test_risk_summary_groups_formatted_account_type(spark):
    from migration.jobs.banking import credit_risk_scoring as R
    sc = spark.createDataFrame([("ZZ1", 1.0, 0.1, 0.5, 10.0, 1.0), ("ZZ2", 1.0, 0.3, 0.5, 10.0, 1.0),
                                ("CC", 1.0, 0.2, 0.5, 10.0, 1.0)],
                               "ACCOUNT_TYPE string, NEW_RISK_RATING double, PD double, LGD double, EAD double, "
                               "EXPECTED_LOSS double")
    got = [(r.ACCOUNT_TYPE, r.N_ACCOUNTS, round(r.AVG_PD, 6)) for r in R.risk_summary(sc).collect()]
    assert got == [("CC", 1.0, 0.2), ("ZZ1", 2.0, 0.2)]
