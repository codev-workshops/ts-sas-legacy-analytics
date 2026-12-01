"""Programs/Banking/load_customer_accounts.sas -> PySpark.

ORA_DW.CUST_ACCOUNTS + CUST_DEMOGRAPHICS -> STG_BANK.CUST_ACCOUNTS_DAILY,
rule hits -> STG_BANK.ACCT_EXCEPTIONS (append), > 100 hits -> ONCALL alert.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from migration.config.sources import read_table, write_table
from migration.utils.alerting import notify
from migration.utils.macros import ParmError, parmv
from migration.utils.sasdates import le, lt
from migration.utils.summary import class_groupby

log = logging.getLogger(__name__)

ACCT_COLS = ["ACCOUNT_ID", "CUSTOMER_ID", "ACCOUNT_TYPE", "ACCOUNT_STATUS", "OPEN_DATE", "CLOSE_DATE",
             "CURRENT_BALANCE", "AVAILABLE_BALANCE", "CREDIT_LIMIT", "INTEREST_RATE", "BRANCH_ID",
             "OFFICER_ID", "LAST_ACTIVITY_DATE"]
DEMO_COLS = ["FIRST_NAME", "LAST_NAME", "SSN_HASH", "DATE_OF_BIRTH", "CUSTOMER_SEGMENT", "RISK_RATING",
             "REGION_CODE", "PRIMARY_EMAIL", "PHONE_NUMBER"]
DERIVED = ["ACCT_AGE_MONTHS", "DAYS_INACTIVE", "UTILIZATION_PCT", "DORMANCY_FLAG", "HIGH_BALANCE_FLAG"]
OUT_COLS = ACCT_COLS + DEMO_COLS + DERIVED + ["SNAPSHOT_DATE", "LOAD_TIMESTAMP"]
EXCEPTION_ALERT_THRESHOLD = 100


def intck_month(start, end):
    """intck('month', start, end): month boundaries crossed."""
    return (F.year(end) - F.year(start)) * 12 + (F.month(end) - F.month(start))


def extract(spark: SparkSession, settings, run_date: date, region: str) -> DataFrame:
    raw = join_filter(read_table(spark, settings, "ORA_DW.CUST_ACCOUNTS"),
                      read_table(spark, settings, "ORA_DW.CUST_DEMOGRAPHICS"), run_date, region)
    return raw.select(*[F.col(f"a.{c}") for c in ACCT_COLS], *[F.col(f"d.{c}") for c in DEMO_COLS])


def join_filter(a: DataFrame, d: DataFrame, run_date: date, region: str = "ALL") -> DataFrame:
    """SQL inner join + WHERE; SAS SQL matches missing keys and `. <= date` is true."""
    a, d = a.alias("a"), d.alias("d")
    raw = (a.join(d, F.col("a.CUSTOMER_ID").eqNullSafe(F.col("d.CUSTOMER_ID")), "inner")
           .where(~F.coalesce(F.col("a.ACCOUNT_STATUS").isin("W", "C"), F.lit(False))
                  & le(F.col("a.OPEN_DATE"), F.lit(run_date))))
    if region != "ALL":
        raw = raw.where(F.col("d.REGION_CODE") == region)
    return raw


def derive(raw: DataFrame, run_date: date) -> DataFrame:
    rd = F.lit(run_date)
    revolving = F.col("ACCOUNT_TYPE").isin("CC", "LOC", "HELC") & (F.col("CREDIT_LIMIT") > 0)
    return (raw
            .withColumn("ACCT_AGE_MONTHS", intck_month(F.col("OPEN_DATE"), rd).cast("double"))
            .withColumn("DAYS_INACTIVE", F.datediff(rd, F.col("LAST_ACTIVITY_DATE")).cast("double"))
            .withColumn("UTILIZATION_PCT",
                        F.when(revolving, F.col("CURRENT_BALANCE") / F.col("CREDIT_LIMIT") * 100))
            # SAS: missing DAYS_INACTIVE > 365 is false
            .withColumn("DORMANCY_FLAG", F.when((F.col("DAYS_INACTIVE") > 365) & (F.col("ACCOUNT_STATUS") == "A"),
                                                "Y").otherwise("N"))
            .withColumn("HIGH_BALANCE_FLAG", F.when(F.col("CURRENT_BALANCE") >= 250000, "Y").otherwise("N")))


def exceptions(derived: DataFrame) -> DataFrame:
    """One row per rule hit (run() orders by CUSTOMER_ID, ACCOUNT_ID, rule = SAS output
    order). The DATA step outputs exceptions
    before SNAPSHOT_DATE/LOAD_TIMESTAMP are set, and its DROP removes the code,
    so the rows are the snapshot columns with those two missing."""
    rules = [
        (1, F.col("ACCOUNT_TYPE").isin("CHK", "SAV", "MMA", "CD") & lt("CURRENT_BALANCE", 0)),  # SAS: . < 0
        (2, F.col("UTILIZATION_PCT") > 95),
        (3, F.col("RISK_RATING").isNull()),
    ]
    hits = None
    for n, cond in rules:
        part = derived.where(F.coalesce(cond, F.lit(False))).withColumn("__rule", F.lit(n))
        hits = part if hits is None else hits.unionByName(part)
    return (hits.withColumn("SNAPSHOT_DATE", F.lit(None).cast("date"))
            .withColumn("LOAD_TIMESTAMP", F.lit(None).cast("timestamp")))


def run(spark: SparkSession, settings, run_date: date | None = None, region: str = "ALL",
        load_ts: datetime | None = None) -> dict:
    run_date = run_date or settings.business_date
    region = parmv("region", region, val="ALL NE SE MW SW W NW", default="ALL")
    raw = extract(spark, settings, run_date, region).orderBy("CUSTOMER_ID", "ACCOUNT_ID")
    raw = raw.cache()
    if raw.limit(1).count() == 0:
        log.warning("No records extracted. Aborting.")
        return {"rows": 0, "exceptions": 0}
    derived = derive(raw, run_date)
    load_ts = load_ts or datetime.now(timezone.utc).replace(tzinfo=None)
    snapshot = (derived.withColumn("SNAPSHOT_DATE", F.lit(run_date))
                .withColumn("LOAD_TIMESTAMP", F.lit(load_ts).cast("timestamp")).select(*OUT_COLS))
    exc = exceptions(derived).orderBy("CUSTOMER_ID", "ACCOUNT_ID", "__rule").select(*OUT_COLS)
    write_table(snapshot.orderBy("CUSTOMER_ID", "ACCOUNT_ID"), settings, "STG_BANK.CUST_ACCOUNTS_DAILY")
    n_exc = exc.count()
    if n_exc:
        log.warning("%d data quality exceptions found", n_exc)
        write_table(exc, settings, "STG_BANK.ACCT_EXCEPTIONS", mode="append")
        if n_exc > EXCEPTION_ALERT_THRESHOLD:
            notify(settings, to=settings.email_oncall, severity="ERROR", job="load_customer_accounts",
                       subject=f"ALERT: {n_exc} account exceptions on {settings.curr_dt}",
                       body="Critical volume of account exceptions. Review STG_BANK.ACCT_EXCEPTIONS.")
    n = snapshot.count()
    raw.unpersist()
    return {"rows": n, "exceptions": n_exc}


def summary(spark: SparkSession, settings) -> DataFrame:
    """Step 4 PROC MEANS NWAY: class ACCOUNT_TYPE ($ACCTTYPE.) REGION_CODE ($REGION.)."""
    s = read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY")
    return class_groupby(s, {"ACCOUNT_TYPE": "ACCTTYPE", "REGION_CODE": "REGION"}, [
        F.count("CURRENT_BALANCE").cast("double").alias("N_ACCOUNTS"), F.sum("CURRENT_BALANCE").alias("TOTAL_BALANCE"),
        F.avg("CURRENT_BALANCE").alias("AVG_BALANCE"), F.avg("UTILIZATION_PCT").alias("AVG_UTILIZATION"),
        F.avg("ACCT_AGE_MONTHS").alias("AVG_AGE_MONTHS")])


__all__ = ["run", "summary", "ParmError"]
