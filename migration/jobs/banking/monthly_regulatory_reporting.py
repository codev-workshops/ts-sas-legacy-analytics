"""Programs/Banking/monthly_regulatory_reporting.sas -> PySpark (aggregates).

REPORTS.MONTHLY_RWA, DELINQUENCY_AGING, LLP_COVERAGE, CAPITAL_ADEQUACY.
The REG_REPORT_yyyymm.xlsx export (%export_xlsx) is Phase 4 (jobs/reports).
"""
from __future__ import annotations

import calendar
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, write_table
from migration.utils.macros import parmv
from migration.utils.sasdates import sql_join

LOAN_TYPES = ["MTG", "AUTO", "PERS", "CC", "LOC", "HELC"]
BUCKETS = ["Current", "1-29", "30-59", "60-89", "90-119", "120-179", "180+"]
CET1, TIER1, TOTAL = 50_000_000.0, 65_000_000.0, 80_000_000.0


def month_end(report_month: str) -> date:
    y, m = int(report_month[:4]), int(report_month[4:6])
    return date(y, m, calendar.monthrange(y, m)[1])


def _snapshot(spark, settings, report_month: str, loans_how: str = "left") -> DataFrame:
    a = read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY").where(
        F.col("SNAPSHOT_DATE") == F.lit(month_end(report_month)))
    l = read_table(spark, settings, "ORA_DW.LOAN_DETAILS").select(
        "ACCOUNT_ID", "LTV", "DAYS_PAST_DUE", "PAST_DUE_AMOUNT", "ALLOWANCE_AMT")
    return sql_join(a, l, "ACCOUNT_ID", loans_how)


def risk_weight():
    t, ltv = F.col("ACCOUNT_TYPE"), F.col("LTV")
    # SAS: a missing LTV compares lower than any number, so `LTV <= 0.80` is true
    return (F.when(t.isin("CHK", "SAV", "MMA", "CD"), 0.00)
            .when((t == "MTG") & (ltv.isNull() | (ltv <= 0.80)), 0.35)
            .when((t == "MTG") & (ltv > 0.80), 0.50)
            .when(t == "HELC", 0.50).when(t.isin("AUTO", "PERS", "CC"), 0.75).otherwise(1.00))


def monthly_rwa(snap: DataFrame, report_month: str) -> DataFrame:
    return (snap.withColumn("RISK_WEIGHT", risk_weight())
            .groupBy(F.lit(report_month).alias("REPORT_MONTH"), "ACCOUNT_TYPE", "CUSTOMER_SEGMENT", "RISK_WEIGHT")
            .agg(F.count(F.lit(1)).cast("double").alias("N_ACCOUNTS"),
                 F.sum("CURRENT_BALANCE").alias("TOTAL_EXPOSURE"),
                 F.sum(F.col("CURRENT_BALANCE") * F.col("RISK_WEIGHT")).alias("RWA"))
            .orderBy("ACCOUNT_TYPE", "CUSTOMER_SEGMENT"))


def delinquency_aging(snap: DataFrame, report_month: str) -> DataFrame:
    d = F.col("DAYS_PAST_DUE")
    bucket = (F.when(d == 0, "Current").when(d.between(1, 29), "1-29").when(d.between(30, 59), "30-59")
              .when(d.between(60, 89), "60-89").when(d.between(90, 119), "90-119")
              .when(d.between(120, 179), "120-179").when(d >= 180, "180+").otherwise("Unknown"))
    order = F.coalesce(*[F.when(F.col("DELINQ_BUCKET") == b, i) for i, b in enumerate(BUCKETS)], F.lit(7))
    return (snap.where(F.col("ACCOUNT_TYPE").isin(*LOAN_TYPES)).withColumn("DELINQ_BUCKET", bucket)
            .groupBy(F.lit(report_month).alias("REPORT_MONTH"), "ACCOUNT_TYPE", "REGION_CODE", "DELINQ_BUCKET")
            .agg(F.count(F.lit(1)).cast("double").alias("N_ACCOUNTS"),
                 F.sum("CURRENT_BALANCE").alias("TOTAL_BALANCE"), F.sum("PAST_DUE_AMOUNT").alias("TOTAL_PAST_DUE"))
            .orderBy("ACCOUNT_TYPE", "REGION_CODE", order))


def llp_coverage(snap_inner: DataFrame, report_month: str) -> DataFrame:
    g = (snap_inner.where(F.col("ACCOUNT_TYPE").isin(*LOAN_TYPES))
         .groupBy(F.lit(report_month).alias("REPORT_MONTH"), "ACCOUNT_TYPE")
         .agg(F.count(F.lit(1)).cast("double").alias("N_LOANS"), F.sum("CURRENT_BALANCE").alias("GROSS_LOANS"),
              F.sum("ALLOWANCE_AMT").alias("TOTAL_ALLOWANCE"),
              F.sum(F.when(F.col("DAYS_PAST_DUE") >= 90, F.col("CURRENT_BALANCE")).otherwise(0.0))
              .alias("NPL_BALANCE")))
    return g.select("REPORT_MONTH", "ACCOUNT_TYPE", "N_LOANS", "GROSS_LOANS", "TOTAL_ALLOWANCE",
                    F.when(F.col("GROSS_LOANS") > 0, F.col("TOTAL_ALLOWANCE") / F.col("GROSS_LOANS") * 100)
                    .otherwise(0.0).alias("COVERAGE_PCT"), "NPL_BALANCE",
                    F.when(F.col("NPL_BALANCE") > 0, F.col("TOTAL_ALLOWANCE") / F.col("NPL_BALANCE") * 100)
                    .otherwise(0.0).alias("NPL_COVERAGE_PCT"))


def capital_adequacy(rwa: DataFrame, report_month: str) -> DataFrame:
    total = F.sum("RWA")
    def ratio(cap): return F.when(total > 0, F.lit(cap) / total * 100)
    def status(cap, minimum):
        return F.when(total == 0, "PASS").when(F.lit(cap) / total * 100 >= minimum, "PASS").otherwise("FAIL")
    return rwa.agg(F.lit(report_month).alias("REPORT_MONTH"), total.alias("TOTAL_RWA"),
                   F.lit(CET1).alias("CET1_CAPITAL"), F.lit(TIER1).alias("TIER1_CAPITAL"),
                   F.lit(TOTAL).alias("TOTAL_CAPITAL"), ratio(CET1).alias("CET1_RATIO"),
                   ratio(TIER1).alias("TIER1_RATIO"), ratio(TOTAL).alias("TOTAL_CAPITAL_RATIO"),
                   status(CET1, 4.5).alias("CET1_STATUS"), status(TIER1, 6.0).alias("TIER1_STATUS"),
                   status(TOTAL, 8.0).alias("TOTAL_CAPITAL_STATUS"))


def run(spark: SparkSession, settings, report_month: str | None = None) -> dict:
    report_month = parmv("report_month", report_month or settings.prev_ym, req=True)
    snap = _snapshot(spark, settings, report_month)
    rwa = monthly_rwa(snap, report_month).localCheckpoint(eager=True)
    write_table(rwa, settings, "REPORTS.MONTHLY_RWA")
    write_table(delinquency_aging(snap, report_month), settings, "REPORTS.DELINQUENCY_AGING")
    write_table(llp_coverage(_snapshot(spark, settings, report_month, "inner"), report_month), settings,
                "REPORTS.LLP_COVERAGE")
    write_table(capital_adequacy(rwa, report_month), settings, "REPORTS.CAPITAL_ADEQUACY")
    return {t: read_table(spark, settings, f"REPORTS.{t}").count()
            for t in ("MONTHLY_RWA", "DELINQUENCY_AGING", "LLP_COVERAGE", "CAPITAL_ADEQUACY")}
