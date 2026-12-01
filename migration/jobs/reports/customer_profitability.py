"""Programs/Reports/customer_profitability.sas -> PySpark.

REPORTS.CUSTOMER_PNL, SEGMENT_PROFITABILITY, BRANCH_PROFITABILITY and
PROFITABILITY_yyyymm.xlsx (sheet By_Segment).
"""
from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, write_table
from migration.jobs.banking.monthly_regulatory_reporting import month_end
from migration.utils.export import export_xlsx
from migration.utils.macros import parmv
from migration.utils.sasdates import ge, gt, le, sql_join
from migration.utils.summary import class_groupby

log = logging.getLogger(__name__)
LENDING = ["MTG", "AUTO", "PERS", "CC", "LOC", "HELC"]
DEPOSIT = ["CHK", "SAV", "MMA", "CD", "IRA"]
DOLLAR = ["LENDING_INCOME", "DEPOSIT_COST", "NET_INTEREST_INCOME", "TOTAL_RELATIONSHIP", "FEE_INCOME",
          "INT_CREDITED", "TOTAL_ECL", "OPERATING_COST", "TOTAL_REVENUE", "NET_PROFIT", "AVG_PROFIT_PER_CUSTOMER"]
FORMATS = {**{c: "dollar18.2" for c in DOLLAR}, "ROA": "percent8.4"}
PNL_COLS = ["CUSTOMER_ID", "CUSTOMER_SEGMENT", "REGION_CODE", "BRANCH_ID", "LENDING_INCOME", "DEPOSIT_COST",
            "NET_INTEREST_INCOME", "NUM_ACCOUNTS", "TOTAL_RELATIONSHIP", "FEE_INCOME", "INT_CREDITED", "TXN_VOLUME",
            "TOTAL_ECL", "OPERATING_COST", "TOTAL_REVENUE", "NET_PROFIT", "ROA", "PROFIT_TIER", "REPORT_MONTH"]


def interest_income(accts: DataFrame, me: date) -> DataFrame:
    """Step 1 (PROC SQL group by CUSTOMER_ID)."""
    t, inc = F.col("ACCOUNT_TYPE"), F.col("CURRENT_BALANCE") * F.col("INTEREST_RATE") / 12
    return (accts.where(F.col("SNAPSHOT_DATE") == F.lit(me)).groupBy("CUSTOMER_ID")
            .agg(F.max("CUSTOMER_SEGMENT").alias("CUSTOMER_SEGMENT"), F.max("REGION_CODE").alias("REGION_CODE"),
                 F.max("BRANCH_ID").alias("BRANCH_ID"),
                 F.sum(F.when(t.isin(*LENDING), inc).otherwise(0.0)).alias("LENDING_INCOME"),
                 F.sum(F.when(t.isin(*DEPOSIT), inc).otherwise(0.0)).alias("DEPOSIT_COST"),
                 F.countDistinct("ACCOUNT_ID").cast("double").alias("NUM_ACCOUNTS"),
                 F.sum("CURRENT_BALANCE").alias("TOTAL_RELATIONSHIP"))
            .withColumn("NET_INTEREST_INCOME", F.col("LENDING_INCOME") - F.col("DEPOSIT_COST"))
            .select(*PNL_COLS[:9]))


def with_customer_id(spark: SparkSession, settings, txns: DataFrame) -> DataFrame:
    """OVR-002: PROC APPEND FORCE drops CUSTOMER_ID from CURATED.DAILY_TRANSACTIONS, so derive it
    from the account master exactly as docker/sas/env_overrides_extended.sas does (left join)."""
    if "CUSTOMER_ID" in txns.columns:
        return txns
    accts = read_table(spark, settings, "ORA_DW.CUST_ACCOUNTS").select("ACCOUNT_ID", "CUSTOMER_ID")
    return sql_join(txns, accts, "ACCOUNT_ID", "left")


def fee_income(txns: DataFrame, ms: date, me: date) -> DataFrame:
    """Step 2."""
    t, amt = F.col("TRANSACTION_TYPE"), F.abs(F.col("TRANSACTION_AMOUNT"))
    return (txns.where(F.col("TRANSACTION_DATE").between(F.lit(ms), F.lit(me))).groupBy("CUSTOMER_ID")
            .agg(F.sum(F.when(t == "FEE", amt).otherwise(0.0)).alias("FEE_INCOME"),
                 F.sum(F.when(t == "INT", amt).otherwise(0.0)).alias("INT_CREDITED"),
                 F.count(F.lit(1)).cast("double").alias("TXN_VOLUME")))


def ecl(scores: DataFrame, me: date) -> DataFrame:
    """Step 3. If no SCORE_DATE <= month end exists the subquery is missing, and SAS
    `SCORE_DATE = .` then selects the rows whose SCORE_DATE is missing."""
    mx = scores.where(le("SCORE_DATE", F.lit(me))).agg(F.max("SCORE_DATE")).first()[0]
    return (scores.where(F.col("SCORE_DATE").eqNullSafe(F.lit(mx).cast("date"))).groupBy("CUSTOMER_ID")
            .agg(F.sum("EXPECTED_LOSS").alias("TOTAL_ECL")))


def pnl(ii: DataFrame, fee: DataFrame, el: DataFrame, report_month: str) -> DataFrame:
    """Step 4: MERGE ... BY CUSTOMER_ID; if a; (every input has one row per CUSTOMER_ID)."""
    m = sql_join(sql_join(ii, fee, "CUSTOMER_ID", "left"), el, "CUSTOMER_ID", "left")
    np_ = F.col("NET_PROFIT")
    return (m.withColumn("OPERATING_COST", F.col("NUM_ACCOUNTS") * 15)
            .withColumn("TOTAL_REVENUE", F.coalesce("NET_INTEREST_INCOME", F.lit(0.0)) +
                        F.coalesce("FEE_INCOME", F.lit(0.0)))                      # sum(a, b, 0)
            .withColumn("NET_PROFIT", F.col("TOTAL_REVENUE") - F.col("OPERATING_COST") -
                        F.coalesce("TOTAL_ECL", F.lit(0.0)))
            .withColumn("ROA", F.when(gt("TOTAL_RELATIONSHIP", 0), np_ * 12 / F.col("TOTAL_RELATIONSHIP")))
            .withColumn("PROFIT_TIER", F.when(ge(np_, 500), "Highly Profitable").when(ge(np_, 100), "Profitable")
                        .when(ge(np_, 0), "Marginal").otherwise("Unprofitable"))
            .withColumn("REPORT_MONTH", F.lit(report_month))
            .select(*PNL_COLS).orderBy(F.col("CUSTOMER_ID").asc_nulls_first()))


def segment_profitability(p: DataFrame) -> DataFrame:
    """PROC MEANS NWAY class CUSTOMER_SEGMENT; n=N_CUSTOMERS (first VAR) sum= mean(NET_PROFIT)=."""
    var = ["TOTAL_REVENUE", "OPERATING_COST", "TOTAL_ECL", "NET_PROFIT", "TOTAL_RELATIONSHIP"]
    return class_groupby(p, {"CUSTOMER_SEGMENT": None}, [
        F.count(var[0]).cast("double").alias("N_CUSTOMERS"), *[F.sum(v).alias(v) for v in var],
        F.avg("NET_PROFIT").alias("AVG_PROFIT_PER_CUSTOMER")])


def branch_profitability(p: DataFrame) -> DataFrame:
    """PROC MEANS NWAY class BRANCH_ID REGION_CODE; n=N_CUSTOMERS sum=."""
    var = ["TOTAL_REVENUE", "OPERATING_COST", "TOTAL_ECL", "NET_PROFIT"]
    return class_groupby(p, {"BRANCH_ID": None, "REGION_CODE": None}, [
        F.count(var[0]).cast("double").alias("N_CUSTOMERS"), *[F.sum(v).alias(v) for v in var]])


def run(spark: SparkSession, settings, report_month: str | None = None, out_dir: Path | None = None) -> dict:
    report_month = parmv("report_month", report_month or settings.prev_ym, req=True)
    me = month_end(report_month)
    ms = me.replace(day=1)
    ii = interest_income(read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY"), me)
    txns = with_customer_id(spark, settings, read_table(spark, settings, "CURATED.DAILY_TRANSACTIONS"))
    p = pnl(ii, fee_income(txns, ms, me), ecl(read_table(spark, settings, "CURATED.RISK_SCORES"), me),
            report_month).localCheckpoint(eager=True)
    write_table(p, settings, "REPORTS.CUSTOMER_PNL")
    seg = segment_profitability(p).localCheckpoint(eager=True)
    write_table(seg, settings, "REPORTS.SEGMENT_PROFITABILITY")
    write_table(branch_profitability(p), settings, "REPORTS.BRANCH_PROFITABILITY")
    xlsx = Path(out_dir or settings.report_path) / f"PROFITABILITY_{report_month}.xlsx"
    export_xlsx(seg, xlsx, sheet="By_Segment", formats=FORMATS)
    n = read_table(spark, settings, "REPORTS.CUSTOMER_PNL").count()
    log.info("customer_profitability completed; customers analyzed: %d", n)
    return {"CUSTOMER_PNL": n, "SEGMENT_PROFITABILITY": seg.count(),
            "BRANCH_PROFITABILITY": read_table(spark, settings, "REPORTS.BRANCH_PROFITABILITY").count(),
            "xlsx": str(xlsx)}
