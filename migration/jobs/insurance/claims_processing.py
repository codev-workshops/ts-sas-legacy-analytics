"""Programs/Insurance/claims_processing.sas -> PySpark.

RAW_INS.CLAIMS_FEED_yyyymmdd -> policy check (declare hash -> broadcast join)
-> fraud screen (TERA_DW.FRAUD_INDICATORS) -> auto-adjudication
-> STG_INS.CLAIMS_REGISTER / CLAIMS_REVIEW_QUEUE / FRAUD_ALERTS (PROC APPEND).
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, table_exists
from migration.utils.alerting import notify
from migration.utils.delta_io import proc_append
from migration.utils.formats import w_d
from migration.utils.macros import hash_lookup
from migration.utils.sasdates import gt, le, lt

POLICY_VARS = ["POLICY_TYPE", "SUM_INSURED", "DEDUCTIBLE", "EFFECTIVE_DATE", "EXPIRATION_DATE"]
SMALL_CLAIM_TYPES = ["AUTO", "HOME", "RENT"]


class FeedMissing(RuntimeError):
    pass


def validate(feed: DataFrame, policies: DataFrame) -> tuple[DataFrame, DataFrame]:
    """h_pol.find() on ACTIVE policies; first row per POLICY_ID wins (hash load)."""
    active = policies.where(F.col("STATUS") == "ACTIVE").select("POLICY_ID", *POLICY_VARS)
    j = hash_lookup(feed.withColumn("__found", F.lit(True)),
                    active.withColumn("__hit", F.lit(True)), keys="POLICY_ID", vars=POLICY_VARS + ["__hit"])
    loss, eff, exp_ = F.col("LOSS_DATE"), F.col("EFFECTIVE_DATE"), F.col("EXPIRATION_DATE")
    err = (F.when(F.col("__hit").isNull(), "not found")
           .when(lt(loss, eff) | gt(loss, exp_), "outside period")
           .when(gt("CLAIMED_AMOUNT", "SUM_INSURED"), "exceeds SI"))
    j = j.withColumn("__err", err)
    cols = feed.columns + POLICY_VARS
    return j.where(F.col("__err").isNull()).select(*cols), j.where(F.col("__err").isNotNull())


def fraud_check(valid: DataFrame, fraud: DataFrame) -> DataFrame:
    f = fraud.select("POLICY_ID", "CLAIMANT_ID", "FRAUD_SCORE", "INDICATOR_FLAGS")
    f = F.broadcast(f.withColumnRenamed("POLICY_ID", "__p").withColumnRenamed("CLAIMANT_ID", "__c"))
    j = valid.join(f, F.col("POLICY_ID").eqNullSafe(F.col("__p")) & F.col("CLAIMANT_ID").eqNullSafe(F.col("__c")),
                   "left")  # SAS SQL join: missing keys match
    s = F.col("FRAUD_SCORE")
    risk = F.when(s >= 80, "HIGH").when(s >= 50, "MEDIUM").otherwise("LOW")
    return j.select(*valid.columns, "FRAUD_SCORE", "INDICATOR_FLAGS", risk.alias("FRAUD_RISK"))


def fraud_alerts(fc: DataFrame, proc_date: date) -> DataFrame:
    flags = F.when(F.trim("INDICATOR_FLAGS") != "", F.trim("INDICATOR_FLAGS"))
    reason = F.concat_ws("; ", F.concat_ws(" ", F.lit("Fraud score:"), F.trim(w_d(F.col("FRAUD_SCORE"), 0))), flags)
    return (fc.where(F.col("FRAUD_RISK") == "HIGH")
            .withColumn("ALERT_REASON", reason).withColumn("ALERT_DATE", F.lit(proc_date)))


def adjudicate(fc: DataFrame) -> DataFrame:
    risk, amt, si, typ = F.col("FRAUD_RISK"), F.col("CLAIMED_AMOUNT"), F.col("SUM_INSURED"), F.col("POLICY_TYPE")
    net = F.greatest(F.lit(0.0), amt - F.col("DEDUCTIBLE"))        # SAS max() skips missing
    small = (risk == "LOW") & le(amt, 5000) & typ.isin(*SMALL_CLAIM_TYPES)
    std = (risk == "LOW") & le(amt, si * 0.25) & le(amt, 50000)
    pend_reason = F.concat_ws("; ", F.when(risk == "MEDIUM", "Medium fraud risk"),
                              F.when(gt(amt, 50000), "Large claim"),
                              F.when(gt(amt, si * 0.25), "Exceeds 25% threshold"))
    result = F.when(risk == "HIGH", "DENY").when(small | std, "APPR").otherwise("PEND")
    reason = (F.when(risk == "HIGH", "High fraud risk - SIU referral")
              .when(small, "Auto-approved: low risk, small claim")
              .when(std, "Auto-approved: within 25% of sum insured").otherwise(pend_reason))
    approved = F.when(risk == "HIGH", 0.0).when(small | std, F.coalesce(net, F.lit(0.0)))
    return (fc.withColumn("ADJUDICATION_RESULT", result).withColumn("ADJUDICATION_REASON", reason)
            .withColumn("APPROVED_AMOUNT", approved.cast("double")))


def run(spark: SparkSession, settings, proc_date: date | None = None) -> dict:
    proc_date = proc_date or settings.business_date
    feed_name = f"RAW_INS.CLAIMS_FEED_{proc_date:%Y%m%d}"
    if not table_exists(spark, settings, feed_name):
        raise FeedMissing(f"{feed_name} not found")
    feed = read_table(spark, settings, feed_name)
    valid, invalid = validate(feed, read_table(spark, settings, "RAW_INS.POLICIES"))
    fc = fraud_check(valid, read_table(spark, settings, "TERA_DW.FRAUD_INDICATORS")).localCheckpoint(eager=True)
    alerts = fraud_alerts(fc, proc_date).localCheckpoint(eager=True)
    adj = adjudicate(fc).localCheckpoint(eager=True)
    auto = adj.where(F.col("ADJUDICATION_RESULT") == "APPR")
    review = adj.where(F.col("ADJUDICATION_RESULT") != "APPR")
    combined = (auto.unionByName(review).withColumn("PROCESSING_DATE", F.lit(proc_date))
                .withColumn("CLAIM_STATUS", F.col("ADJUDICATION_RESULT")))
    n_reg = proc_append(spark, settings, "STG_INS.CLAIMS_REGISTER", combined)
    n_rev = proc_append(spark, settings, "STG_INS.CLAIMS_REVIEW_QUEUE", review)
    n_fraud = alerts.count()
    sent = None
    if n_fraud:
        proc_append(spark, settings, "STG_INS.FRAUD_ALERTS", alerts)
        sent = notify(settings, to=settings.email_oncall, severity="CRITICAL", job="claims_processing",
                   subject=f"SIU ALERT: {n_fraud} high-risk claims on {settings.curr_dt}",
                   body=f"{n_fraud} claims flagged for SIU review. See STG_INS.FRAUD_ALERTS.")
    return {"feed": feed.count(), "invalid": invalid.count(), "registered": n_reg, "review": n_rev,
            "fraud_alerts": n_fraud, "alert_sent": sent}
