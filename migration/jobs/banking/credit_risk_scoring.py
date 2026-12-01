"""Programs/Banking/credit_risk_scoring.sas -> PySpark (model CRM-2023-Q4-v2).

STG_BANK.CUST_ACCOUNTS_DAILY + ORA_DW bureau/payment/collateral -> scorecard
-> CURATED.RISK_SCORES, CURATED.RISK_MIGRATION (append), REPORTS.RISK_SUMMARY.
"""
from __future__ import annotations

from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, write_table
from migration.utils.delta_io import proc_append
from migration.utils.sasdates import gt, le, lt, sql_join
from migration.utils.summary import class_groupby

MODEL_ID = "CRM-2023-Q4-v2"
SCORED_TYPES = ["MTG", "AUTO", "PERS", "CC", "LOC", "HELC"]
SECURED = ["MTG", "AUTO", "HELC"]
REVOLVING = ["CC", "LOC", "HELC"]
BUREAU = ["FICO_SCORE", "VANTAGE_SCORE", "BUREAU_INQS_6MO", "BUREAU_TRADES_OPEN", "BUREAU_DEROGS",
          "BUREAU_UTIL_PCT", "BUREAU_OLDEST_TRADE_MO"]
PAYMENT = ["PMT_ONTIME_12MO", "PMT_LATE_30_12MO", "PMT_LATE_60_12MO", "PMT_LATE_90_12MO",
           "MAX_DAYS_PAST_DUE_EVER", "MONTHS_SINCE_LAST_DPD", "AVG_PMT_RATIO_12MO"]
ACCT = ["ACCOUNT_ID", "CUSTOMER_ID", "ACCOUNT_TYPE", "CURRENT_BALANCE", "CREDIT_LIMIT", "ACCT_AGE_MONTHS",
        "DAYS_INACTIVE", "UTILIZATION_PCT", "CUSTOMER_SEGMENT", "REGION_CODE"]
INPUT_COLS = ACCT + BUREAU + PAYMENT + ["COLLATERAL_VALUE", "LAST_APPRAISAL_DATE", "LTV"]
SCORED_COLS = INPUT_COLS + ["PD", "LGD", "EAD", "EXPECTED_LOSS", "NEW_RISK_RATING", "SCORE_DATE", "MODEL_ID",
                            "SCORE_TIMESTAMP"]

# (lower bound, WOE) checked top-down, as the SAS IF/ELSE IF ladders
WOE_FICO = [(760, -1.204), (720, -0.812), (680, -0.356), (640, 0.198), (600, 0.654)], 1.102, 0.198
WOE_UTIL = [(10, -0.956), (30, -0.521), (50, -0.102), (70, 0.334), (90, 0.789)], 1.245, 0.0   # upper bounds
WOE_AGE = [(120, -0.534), (60, -0.289), (24, 0.045)], 0.456, 0.0
WOE_LTV = [(0.60, -0.712), (0.80, -0.234), (1.00, 0.356)], 0.889, 0.0                           # upper bounds
PD_BANDS = [(0.005, 1), (0.01, 2), (0.03, 3), (0.07, 4), (0.15, 5), (0.30, 6)]


def _ladder(c, bands, other, missing, upper: bool):
    col = F.col(c)
    expr = None
    for bound, woe in bands:
        cond = col <= bound if upper else col >= bound
        expr = F.when(cond, woe) if expr is None else expr.when(cond, woe)
    return F.when(col.isNull(), F.lit(missing)).otherwise(expr.otherwise(other))


def bureau_latest(b: DataFrame, score_date: date) -> DataFrame:
    """ON b.SCORE_DATE = (select max(SCORE_DATE) ... where SCORE_DATE <= d): every bureau
    row on the latest date joins. SAS SQL `=` is true for . = ., so when a customer has
    no dated score <= d the max is missing and rows with a missing SCORE_DATE join."""
    latest = b.groupBy(F.col("CUSTOMER_ID").alias("__cid")).agg(
        F.max(F.when(le("SCORE_DATE", F.lit(score_date)), F.col("SCORE_DATE"))).alias("__max"))
    j = b.join(latest, F.col("CUSTOMER_ID").eqNullSafe(F.col("__cid")))
    return j.where(F.col("SCORE_DATE").eqNullSafe(F.col("__max"))).select("CUSTOMER_ID", *BUREAU)


def score_input(spark: SparkSession, settings, score_date: date) -> DataFrame:
    a = read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY").where(
        (F.col("SNAPSHOT_DATE") == F.lit(score_date)) & F.col("ACCOUNT_TYPE").isin(*SCORED_TYPES)).select(*ACCT)
    b = read_table(spark, settings, "ORA_DW.BUREAU_SCORES")
    b = bureau_latest(b, score_date)
    p = read_table(spark, settings, "ORA_DW.PAYMENT_HISTORY").select("ACCOUNT_ID", *PAYMENT)
    c = read_table(spark, settings, "ORA_DW.COLLATERAL").select("ACCOUNT_ID", "COLLATERAL_VALUE",
                                                                  "LAST_APPRAISAL_DATE")
    df = sql_join(sql_join(sql_join(a, b, "CUSTOMER_ID", "left"), p, "ACCOUNT_ID", "left"), c, "ACCOUNT_ID", "left")
    df = df.withColumn("LTV", F.when(F.col("COLLATERAL_VALUE") > 0,
                                     F.col("CURRENT_BALANCE") / F.col("COLLATERAL_VALUE")))
    return df.select(*INPUT_COLS)


def score(inp: DataFrame, score_date: date, score_ts: datetime, model_id: str = MODEL_ID) -> DataFrame:
    typ = F.col("ACCOUNT_TYPE")
    late90 = F.col("PMT_LATE_90_12MO")
    woe_dpd = F.when(late90.isNull(), 0.0).when(late90 == 0, -0.678).when(late90 == 1, 0.445).otherwise(1.567)
    woe_ltv = F.when(typ.isin(*SECURED), _ladder("LTV", *WOE_LTV, upper=True)).otherwise(0.0)
    log_odds = (F.lit(-3.2145) + 0.412 * _ladder("FICO_SCORE", *WOE_FICO, upper=False)
                + 0.198 * _ladder("UTILIZATION_PCT", *WOE_UTIL, upper=True) + 0.289 * woe_dpd
                + 0.067 * _ladder("ACCT_AGE_MONTHS", *WOE_AGE, upper=False) + 0.134 * woe_ltv)
    pd_ = F.lit(1.0) / (1 + F.exp(-log_odds))
    ltv = F.col("LTV")
    lgd = (F.when(typ.isin(*SECURED), F.when(ltv.isNull(), 0.40)
                  .otherwise(F.greatest(F.lit(0.0), F.least(F.lit(1.0), (ltv - 0.5) * 0.8))))
           .when(typ == "CC", 0.75).otherwise(0.50))
    bal, lim = F.col("CURRENT_BALANCE"), F.col("CREDIT_LIMIT")
    ead = F.when(typ.isin(*REVOLVING), bal + 0.50 * (lim - bal)).otherwise(bal)
    rating = None
    for bound, r in PD_BANDS:
        rating = F.when(lt("PD", bound), r) if rating is None else rating.when(lt("PD", bound), r)
    return (inp.withColumn("PD", pd_).withColumn("LGD", lgd).withColumn("EAD", ead)
            .withColumn("EXPECTED_LOSS", F.col("PD") * F.col("LGD") * F.col("EAD"))
            .withColumn("NEW_RISK_RATING", rating.otherwise(7).cast("double"))
            .withColumn("SCORE_DATE", F.lit(score_date)).withColumn("MODEL_ID", F.lit(model_id))
            .withColumn("SCORE_TIMESTAMP", F.lit(score_ts).cast("timestamp")).select(*SCORED_COLS))


def migration_matrix(scored: DataFrame, accts: DataFrame, score_date: date) -> DataFrame:
    a = accts.where(F.col("SNAPSHOT_DATE") == F.lit(score_date)).select("ACCOUNT_ID", "RISK_RATING")
    j = sql_join(scored.select("ACCOUNT_ID", "NEW_RISK_RATING", "PD", "EXPECTED_LOSS"), a, "ACCOUNT_ID", "inner")
    prev, curr = F.col("RISK_RATING"), F.col("NEW_RISK_RATING")
    return (j.where(prev.isNull() | ~prev.eqNullSafe(curr))                  # SAS ne / is null
            .select(F.lit(score_date).alias("SCORE_DATE"), "ACCOUNT_ID", prev.alias("PREV_RATING"),
                    curr.alias("CURR_RATING"),
                    F.when(prev.isNull(), "NEW").when(lt(curr, prev), "UPGRADE").when(gt(curr, prev), "DOWNGRADE")
                    .otherwise("STABLE").alias("MIGRATION_DIRECTION"), "PD", "EXPECTED_LOSS"))


def risk_summary(scored: DataFrame) -> DataFrame:
    """PROC MEANS NWAY class ACCOUNT_TYPE NEW_RISK_RATING; n= names the first VAR (PD).
    ACCOUNT_TYPE carries $ACCTTYPE. from the snapshot step, so it groups formatted."""
    return class_groupby(scored, {"ACCOUNT_TYPE": "ACCTTYPE", "NEW_RISK_RATING": None}, [
        F.count("PD").cast("double").alias("N_ACCOUNTS"), F.avg("PD").alias("AVG_PD"),
        F.avg("LGD").alias("AVG_LGD"), F.sum("EAD").alias("TOTAL_EAD"),
        F.sum("EXPECTED_LOSS").alias("TOTAL_EL")])


def run(spark: SparkSession, settings, score_date: date | None = None, model_id: str = MODEL_ID,
        score_ts: datetime | None = None) -> dict:
    score_date = score_date or settings.business_date
    score_ts = score_ts or datetime.now(timezone.utc).replace(tzinfo=None)
    scored = score(score_input(spark, settings, score_date), score_date, score_ts, model_id)
    scored = scored.localCheckpoint(eager=True)
    accts = read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY")
    mig = migration_matrix(scored, accts, score_date).localCheckpoint(eager=True)
    n = proc_append(spark, settings, "CURATED.RISK_SCORES", scored)
    n_mig = proc_append(spark, settings, "CURATED.RISK_MIGRATION", mig)
    write_table(risk_summary(scored), settings, "REPORTS.RISK_SUMMARY")
    return {"scored": n, "migrations": n_mig}
