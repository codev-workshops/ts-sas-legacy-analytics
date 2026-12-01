"""Programs/Insurance/policy_valuation.sas -> PySpark.

RAW_INS.POLICIES/CLAIMS/PREMIUMS -> STG_INS.POLICY_VALUATION, REPORTS.LOSS_RATIO_SUMMARY.
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, write_table
from migration.utils.macros import parmv
from migration.utils.summary import class_groupby
from migration.utils.sasdates import ge, intck_month, intnx_month, le, year_begin

POLICY_COLS = ["POLICY_ID", "CUSTOMER_ID", "POLICY_TYPE", "EFFECTIVE_DATE", "EXPIRATION_DATE", "ANNUAL_PREMIUM",
               "SUM_INSURED", "DEDUCTIBLE", "RISK_CATEGORY", "UNDERWRITING_CLASS", "AGENT_ID", "BRANCH_CODE"]
OPEN_STATUSES = ["OPEN", "INV", "ADJ", "PEND"]


def inforce(policies: DataFrame, val: date, lob: str) -> DataFrame:
    v = F.lit(val)
    p = policies.where((F.col("STATUS") == "ACTIVE") & le("EFFECTIVE_DATE", v)    # SAS: . <= d true
                       & ge("EXPIRATION_DATE", v))
    if lob != "ALL":
        p = p.where(F.col("POLICY_TYPE") == lob)
    months = F.least(F.lit(12), intck_month(F.greatest(F.col("EFFECTIVE_DATE"), year_begin(v)),
                                            F.least(v, F.col("EXPIRATION_DATE"))))
    return p.select(*POLICY_COLS,
                    intck_month(F.col("EFFECTIVE_DATE"), v).cast("double").alias("POLICY_AGE_MONTHS"),
                    intck_month(v, F.col("EXPIRATION_DATE")).cast("double").alias("MONTHS_TO_EXPIRY"),
                    F.when(le("EXPIRATION_DATE", intnx_month(v, 3)), "Y").otherwise("N")
                    .alias("RENEWAL_DUE_FLAG"),
                    (F.col("ANNUAL_PREMIUM") / 12 * months).alias("YTD_EARNED_PREMIUM"))


def claims_exp(claims: DataFrame, val: date) -> DataFrame:
    c = claims.where((F.col("LOSS_DATE") >= intnx_month(F.lit(val), -12)) & (F.col("LOSS_DATE") <= F.lit(val)))
    return c.groupBy("POLICY_ID").agg(
        F.countDistinct("CLAIM_ID").cast("double").alias("NUM_CLAIMS"),
        F.sum("INCURRED_AMOUNT").alias("TOTAL_INCURRED"), F.sum("PAID_AMOUNT").alias("TOTAL_PAID"),
        F.sum("RESERVED_AMOUNT").alias("TOTAL_RESERVED"), F.max("LOSS_DATE").alias("LAST_CLAIM_DATE"),
        F.sum(F.when(F.col("CLAIM_STATUS").isin(*OPEN_STATUSES), F.col("RESERVED_AMOUNT")).otherwise(0.0))
        .alias("OPEN_RESERVES"),
        F.sum(F.when(F.col("CLAIM_STATUS") == "DENY", 1).otherwise(0)).cast("double").alias("DENIED_CLAIMS"))


def premium_coll(prem: DataFrame, val: date) -> DataFrame:
    p = prem.where((F.col("PAYMENT_DATE") >= year_begin(F.lit(val))) & (F.col("PAYMENT_DATE") <= F.lit(val)))
    return p.groupBy("POLICY_ID").agg(
        F.sum("PREMIUM_AMOUNT").alias("COLLECTED_PREMIUM"),
        F.sum(F.when(F.col("PAYMENT_STATUS") == "RETURNED", F.col("PREMIUM_AMOUNT")).otherwise(0.0))
        .alias("RETURNED_PREMIUM"),
        F.max("PAYMENT_DATE").alias("LAST_PAYMENT_DATE"),
        F.count(F.when(F.col("PAYMENT_STATUS") == "LATE", 1)).cast("double").alias("LATE_PAYMENTS"))


def valuation(inf: DataFrame, ce: DataFrame, pc: DataFrame, val: date) -> DataFrame:
    """MERGE ... BY POLICY_ID; IF A  ->  left joins on the in-force set."""
    ce, pc = ce.withColumnRenamed("POLICY_ID", "__c"), pc.withColumnRenamed("POLICY_ID", "__p")
    m = (inf.join(ce, F.col("POLICY_ID").eqNullSafe(F.col("__c")), "left")        # MERGE BY: missing matches
         .join(pc, F.col("POLICY_ID").eqNullSafe(F.col("__p")), "left"))
    ytd = F.col("YTD_EARNED_PREMIUM")
    lr = F.when(ytd > 0, F.coalesce(F.col("TOTAL_INCURRED"), F.lit(0.0)) / ytd)
    m = m.withColumn("LOSS_RATIO", lr).withColumn("COMBINED_RATIO", F.when(ytd > 0, F.col("LOSS_RATIO") + 0.30))
    cr = F.col("COMBINED_RATIO")
    m = (m.withColumn("PREMIUM_ADEQUATE", F.when(cr.isNull() | (cr > 1.0), "N").otherwise("Y"))
         .withColumn("IBNR_ESTIMATE", F.greatest(F.lit(0.0), ytd * 0.15 - F.coalesce(F.col("TOTAL_PAID"), F.lit(0.0))))
         .withColumn("TOTAL_RESERVE", F.coalesce(F.col("OPEN_RESERVES"), F.lit(0.0)) + F.col("IBNR_ESTIMATE"))
         .withColumn("VALUATION_DATE", F.lit(val)))
    return m.select(*inf.columns, *[c for c in ce.columns if c != "__c"],
                    *[c for c in pc.columns if c != "__p"], "LOSS_RATIO", "COMBINED_RATIO",
                    "PREMIUM_ADEQUATE", "IBNR_ESTIMATE", "TOTAL_RESERVE", "VALUATION_DATE").orderBy("POLICY_ID")


def loss_ratio_summary(pv: DataFrame) -> DataFrame:
    """PROC MEANS NWAY class POLICY_TYPE (formatted $POLTYPE., OTHER='Unknown'); n= names
    the first VAR (YTD_EARNED_PREMIUM)."""
    s = class_groupby(pv, {"POLICY_TYPE": "POLTYPE"}, [
        F.count("YTD_EARNED_PREMIUM").cast("double").alias("N_POLICIES"),
        F.sum("YTD_EARNED_PREMIUM").alias("TOTAL_EARNED"), F.sum("TOTAL_INCURRED").alias("TOTAL_INCURRED"),
        F.sum("TOTAL_PAID").alias("TOTAL_PAID"), F.sum("TOTAL_RESERVE").alias("TOTAL_RESERVES"),
        F.sum("IBNR_ESTIMATE").alias("TOTAL_IBNR")])
    lr = F.when(F.col("TOTAL_EARNED") > 0, F.col("TOTAL_INCURRED") / F.col("TOTAL_EARNED"))
    return (s.withColumn("AGG_LOSS_RATIO", lr).withColumn("AGG_COMBINED_RATIO", F.col("AGG_LOSS_RATIO") + 0.30)
            .orderBy("POLICY_TYPE"))


def run(spark: SparkSession, settings, val_date: date | None = None, lob: str = "ALL") -> dict:
    val = val_date or settings.business_date
    lob = parmv("lob", lob, val="ALL AUTO HOME WL TL UL HLTH", default="ALL")
    pv = valuation(inforce(read_table(spark, settings, "RAW_INS.POLICIES"), val, lob),
                   claims_exp(read_table(spark, settings, "RAW_INS.CLAIMS"), val),
                   premium_coll(read_table(spark, settings, "RAW_INS.PREMIUMS"), val), val)
    write_table(pv, settings, "STG_INS.POLICY_VALUATION")
    pv = read_table(spark, settings, "STG_INS.POLICY_VALUATION")
    write_table(loss_ratio_summary(pv), settings, "REPORTS.LOSS_RATIO_SUMMARY")
    return {"valued": pv.count(), "lobs": read_table(spark, settings, "REPORTS.LOSS_RATIO_SUMMARY").count()}
