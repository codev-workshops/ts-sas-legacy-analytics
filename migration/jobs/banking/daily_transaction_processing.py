"""Programs/Banking/daily_transaction_processing.sas -> PySpark.

RAW_BANK.TXN_FEED_yyyymmdd -> validate -> enrich (STG_BANK.CUST_ACCOUNTS_DAILY)
-> running balance (RETAIN / first.ACCOUNT_ID as a window) -> anomalies
-> CURATED.DAILY_TRANSACTIONS / TXN_ANOMALIES (append), CURATED.RUNNING_BALANCES.
"""
from __future__ import annotations

import logging
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from migration.config.sources import read_table, table_exists, write_table
from migration.utils.delta_io import proc_append

log = logging.getLogger(__name__)

VALID_TYPES = ["DEP", "WDR", "TRF", "PMT", "FEE", "INT", "ADJ", "REV", "CHG", "REF"]
CREDIT = ["DEP", "INT", "REF", "REV"]
DEBIT = ["WDR", "PMT", "FEE", "CHG"]
SIGNED = ["TRF", "ADJ"]
ORDER = ["ACCOUNT_ID", "TRANSACTION_DATE", "TRANSACTION_ID"]
# RAW_BANK.TXN_FEED_* column order as Data/load_seed_data.sas defines it
FEED_COLS = ["TRANSACTION_ID", "ACCOUNT_ID", "TRANSACTION_TYPE", "CHANNEL", "MERCHANT_CATEGORY", "DESCRIPTION",
             "CURRENCY_CODE", "TRANSACTION_DATE", "TRANSACTION_AMOUNT", "POST_DATE"]


class FeedMissing(RuntimeError):
    """%goto ABORT: the day's feed is absent."""


def _missing(c: str):
    col = F.col(c)
    return col.isNull() | (F.trim(col.cast("string")) == "")


def validate(feed: DataFrame, run_date: date) -> tuple[DataFrame, DataFrame]:
    """Rules in SAS order; the first failing rule sets REJECT_REASON (RETURN)."""
    from migration.utils.formats import dollar
    reason = (F.when(_missing("TRANSACTION_ID"), "Missing TRANSACTION_ID")
              .when(_missing("ACCOUNT_ID"), "Missing ACCOUNT_ID")
              .when(F.col("TRANSACTION_AMOUNT").isNull(), "Missing TRANSACTION_AMOUNT")
              .when(F.abs("TRANSACTION_AMOUNT") > 10_000_000,
                    F.concat_ws(" ", F.lit("Amount exceeds threshold:"), F.trim(dollar(F.col("TRANSACTION_AMOUNT"), 2))))
              .when(~F.coalesce(F.col("TRANSACTION_TYPE").isin(*VALID_TYPES), F.lit(False)),
                    F.concat_ws(" ", F.lit("Invalid transaction type:"), F.trim("TRANSACTION_TYPE")))
              .when(F.col("TRANSACTION_DATE") > F.lit(run_date),
                    F.concat_ws(" ", F.lit("Future dated:"), F.upper(F.date_format("TRANSACTION_DATE", "ddMMMyyyy")))))
    tagged = feed.withColumn("REJECT_REASON", reason)
    return (tagged.where(F.col("REJECT_REASON").isNull()).drop("REJECT_REASON"),
            tagged.where(F.col("REJECT_REASON").isNotNull()))


def _apply(base, typ, amt):
    return (F.when(typ.isin(*CREDIT), base + amt).when(typ.isin(*DEBIT), base - F.abs(amt))
            .when(typ.isin(*SIGNED), base + amt))


def enrich(valid: DataFrame, accts: DataFrame) -> DataFrame:
    a = accts.select("ACCOUNT_ID", "ACCOUNT_TYPE", "CUSTOMER_ID", "CUSTOMER_SEGMENT", "REGION_CODE", "BRANCH_ID",
                     F.col("CURRENT_BALANCE").alias("PRE_TXN_BALANCE"), "RISK_RATING")
    e = valid.join(F.broadcast(a), "ACCOUNT_ID", "left")
    typ, amt, pre = F.col("TRANSACTION_TYPE"), F.col("TRANSACTION_AMOUNT"), F.col("PRE_TXN_BALANCE")
    e = e.withColumn("POST_TXN_BALANCE", F.coalesce(_apply(pre, typ, amt), pre))
    cols = valid.columns + ["ACCOUNT_TYPE", "CUSTOMER_ID", "CUSTOMER_SEGMENT", "REGION_CODE", "BRANCH_ID",
                            "PRE_TXN_BALANCE", "POST_TXN_BALANCE", "RISK_RATING"]
    return e.select(*cols)


def running_balance(enriched: DataFrame) -> DataFrame:
    """RETAIN RUNNING_BALANCE; first.ACCOUNT_ID resets it to PRE_TXN_BALANCE.
    Each row adds its signed delta, so the balance is PRE + cumulative delta over
    the BY order. SAS sum propagates missing: once a delta is missing (unknown
    type never reaches here; missing PRE for orphan accounts does) the rest of
    the group stays missing, which the null-propagating sum reproduces."""
    typ, amt = F.col("TRANSACTION_TYPE"), F.col("TRANSACTION_AMOUNT")
    delta = F.when(typ.isin(*CREDIT + SIGNED), amt).when(typ.isin(*DEBIT), -F.abs(amt)).otherwise(F.lit(0.0))
    w = Window.partitionBy("ACCOUNT_ID").orderBy(*ORDER).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    # null-propagating cumulative sum: any missing so far -> missing
    any_null = F.max(F.when(F.col("__d").isNull() | F.col("PRE_TXN_BALANCE").isNull(), 1).otherwise(0)).over(w)
    return (enriched.withColumn("__d", delta)
            .withColumn("RUNNING_BALANCE",
                        F.when(any_null == 1, F.lit(None).cast("double"))
                        .otherwise(F.first("PRE_TXN_BALANCE").over(w) + F.sum("__d").over(w)))
            .drop("__d"))


def txn_stats(history: DataFrame, run_date: date) -> DataFrame:
    return (history.where(F.col("TRANSACTION_DATE") >= F.lit(run_date - timedelta(days=90)))
            .groupBy("ACCOUNT_ID")
            .agg(F.avg(F.abs("TRANSACTION_AMOUNT")).alias("AVG_TXN_AMT"),
                 F.stddev_samp(F.abs("TRANSACTION_AMOUNT")).alias("STD_TXN_AMT"),
                 F.count(F.lit(1)).alias("TXN_COUNT")))


def anomalies(with_bal: DataFrame, stats: DataFrame) -> DataFrame:
    s = stats.select("ACCOUNT_ID", "AVG_TXN_AMT", "STD_TXN_AMT")
    e = with_bal.join(F.broadcast(s), "ACCOUNT_ID", "left")
    z = F.when(F.col("STD_TXN_AMT") > 0,
               (F.abs("TRANSACTION_AMOUNT") - F.col("AVG_TXN_AMT")) / F.col("STD_TXN_AMT"))
    e = e.withColumn("Z_SCORE", z)
    t = (F.when(F.col("Z_SCORE") > 3, "HIGH_AMOUNT")
         .when(F.col("RUNNING_BALANCE").isNull() | (F.col("RUNNING_BALANCE") < 0), "OVERDRAFT")  # SAS: . < 0
         .when((F.col("TRANSACTION_TYPE") == "WDR")
               & (F.abs("TRANSACTION_AMOUNT") > F.coalesce(F.col("PRE_TXN_BALANCE"), F.lit(float("-inf"))) * 0.9),
               "LARGE_WITHDRAWAL")
         .when(_missing("CUSTOMER_ID"), "ORPHAN_ACCOUNT"))
    return (e.withColumn("ANOMALY_TYPE", t).where(F.col("ANOMALY_TYPE").isNotNull())
            .select(*with_bal.columns, "AVG_TXN_AMT", "STD_TXN_AMT", "Z_SCORE", "ANOMALY_TYPE"))


def run(spark: SparkSession, settings, txn_date: date | None = None) -> dict:
    txn_date = txn_date or settings.business_date
    feed_name = f"RAW_BANK.TXN_FEED_{txn_date:%Y%m%d}"
    if not table_exists(spark, settings, feed_name):
        raise FeedMissing(f"{feed_name} not found")
    feed = read_table(spark, settings, feed_name).select(*FEED_COLS)
    valid, rejected = validate(feed, txn_date)
    accts = read_table(spark, settings, "STG_BANK.CUST_ACCOUNTS_DAILY")
    # Materialise before the append: TXN_STATS must see the pre-append history,
    # and a lazy plan would re-read CURATED.DAILY_TRANSACTIONS after it changes.
    with_bal = running_balance(enrich(valid, accts)).localCheckpoint(eager=True)
    history = read_table(spark, settings, "CURATED.DAILY_TRANSACTIONS")
    stats = txn_stats(history, txn_date).localCheckpoint(eager=True)
    anom = anomalies(with_bal, stats).localCheckpoint(eager=True)
    n_anom = anom.count()
    n_valid = proc_append(spark, settings, "CURATED.DAILY_TRANSACTIONS", with_bal.orderBy(*ORDER))
    if n_anom:
        proc_append(spark, settings, "CURATED.TXN_ANOMALIES", anom)
    write_table(with_bal.select(*ORDER, "RUNNING_BALANCE").orderBy(*ORDER), settings, "CURATED.RUNNING_BALANCES")
    out = {"feed": feed.count(), "valid": n_valid, "rejected": rejected.count(), "anomalies": n_anom}
    return out
