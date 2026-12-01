"""Phase 5 end-to-end harness: the batch workflows on a fresh lakehouse, the full parity check
against /data/sas/golden, and the failure/alert paths. Writes the final parity report.

    LAKEHOUSE_ROOT=/tmp/p5lh python -m migration.scripts.run_phase5 [--json out.json] [--report out.md]

Scenarios (alerts go to a moto SNS with SQS subscribers, so every notification is inspected):
  S1  daily_banking, daily_insurance, monthly_reports for 31JAN2024; credit_risk_scoring gets one
      injected transient error (retried); every output vs SAS golden / export golden / reference
  S2  rerun of all three for 31JAN2024: every step SKIPPED, no output table changes (no duplicates)
  S3  daily_banking 01FEB2024 with no TXN_FEED_20240201: step 2 FeedMissing -> abort, steps 3-4 not
      run, on-call BATCH FAILURE alert, DL summary 1 pass / 1 fail
  S4  daily_insurance 01FEB2024 through the CLI with no claims feed: exit status 1, on-call alert
  S5  the feed arrives; daily_banking 01FEB2024 rerun: step 1 SKIPPED (already passed), 2-4 PASS
  S6  SNS on-call topic gone + a transient error after claims_processing's appends: the SIU alert
      failure is logged, the failed attempt is rolled back, the retry passes, rows appended once
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from dataclasses import replace
from datetime import date
from pathlib import Path

from migration.config.settings import load_settings
from migration.config.sources import read_table, table_exists
from migration.config.spark import get_spark
from migration.scripts.compare_golden import compare
from migration.scripts.run_phase3 import BANKING, INSURANCE, PCI, REFERENCE, gx001_llp, seed
from migration.scripts.run_phase4 import EXPORTS, REPORTS, check_sheet, gx002_order
from migration.workflows.runner import HISTORY, run_batch
from migration.workflows.tasks import DAILY_BANKING, DAILY_INSURANCE, MONTHLY_REPORTS

D1, D2 = date(2024, 1, 31), date(2024, 2, 1)
# banking outputs the OpenSAS harness does not export: reference re-derived from the golden inputs
BANKING_EXTRA = {"reports__capital_adequacy": ("REPORTS.CAPITAL_ADEQUACY", ["REPORT_MONTH"]),
                 "reports__risk_summary": ("REPORTS.RISK_SUMMARY", ["ACCOUNT_TYPE", "NEW_RISK_RATING"]),
                 "curated__risk_migration": ("CURATED.RISK_MIGRATION", ["ACCOUNT_ID"]),
                 "curated__running_balances": ("CURATED.RUNNING_BALANCES", ["TRANSACTION_ID"])}
OUTPUTS = ([t for t, *_ in BANKING.values()] + [t for t, _ in INSURANCE.values()] +
           [t for t, _ in REPORTS.values()] + [f"CURATED.PCI_{k.upper()}" for k in PCI] +
           [t for t, _ in BANKING_EXTRA.values()])


class Sns:
    """moto SNS topics per distribution list, each with an SQS subscriber."""

    def __init__(self):
        import boto3
        from moto import mock_aws
        for k, v in {"AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing",
                     "AWS_DEFAULT_REGION": "us-east-1", "ALERT_BACKEND": "sns"}.items():
            os.environ[k] = v
        self.mock = mock_aws()
        self.mock.start()
        sns, self.sqs = boto3.client("sns", region_name="us-east-1"), boto3.client("sqs", region_name="us-east-1")
        self.q = {}
        for lst, env in (("ONCALL", "ALERT_TOPIC_ONCALL"), ("DL", "ALERT_TOPIC_DL"), ("DEFAULT", "ALERT_TOPIC_ARN")):
            arn = sns.create_topic(Name=f"sas-{lst.lower()}")["TopicArn"]
            os.environ[env] = arn
            url = self.sqs.create_queue(QueueName=f"q-{lst.lower()}")["QueueUrl"]
            qarn = self.sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
            sns.subscribe(TopicArn=arn, Protocol="sqs", Endpoint=qarn)
            self.q[lst] = url

    def drain(self) -> dict[str, list[str]]:
        out = {}
        for lst, url in self.q.items():
            msgs = []
            while True:
                got = self.sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10).get("Messages", [])
                if not got:
                    break
                for m in got:
                    msgs.append(json.loads(m["Body"]).get("Subject", ""))
                    self.sqs.delete_message(QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
            out[lst] = msgs
        return out


def flaky_once(task):
    state = {"n": 0}

    def fn(spark, s):
        state["n"] += 1
        if state["n"] == 1:
            raise ConnectionError("injected transient JDBC failure")
        return task.fn(spark, s)
    return replace(task, fn=fn, retry_delay_s=0)


def counts(spark, settings) -> dict[str, int]:
    return {t: read_table(spark, settings, t).count() for t in OUTPUTS + [HISTORY]
            if table_exists(spark, settings, t)}


def parity(spark, settings) -> list[dict]:
    rows = []

    def add(d, source, note=""):
        j = json.loads(d.to_json())
        rows.append({"dataset": j["table"], "source": source, "rows": j["rows_ours"], "expected": j["rows_golden"],
                     "ok": j["ok"], "note": note, "detail": {k: j[k] for k in ("mismatches", "missing_cols",
                                                                              "extra_cols", "max_abs_err")}})
    for g, (t, k, p) in BANKING.items():
        if g == "reports__llp_coverage":
            add(gx001_llp(spark, settings), "SAS golden", "GX-001")
        else:
            add(compare(read_table(spark, settings, t), f"{g}.csv", table=t, keys=k, presence_only=p), "SAS golden",
                "per-run timestamps presence-only" if p else "")
    for g, (t, k) in BANKING_EXTRA.items():
        add(compare(read_table(spark, settings, t), REFERENCE / f"{g}.csv", table=t, keys=k),
            "reference from SAS golden inputs")
    for g, (t, k) in INSURANCE.items():
        add(compare(read_table(spark, settings, t), REFERENCE / f"{g}.csv", table=t, keys=k), "independent reference")
    for g, (t, k) in REPORTS.items():
        add(compare(read_table(spark, settings, t), REFERENCE / f"{g}.csv", table=t, keys=k), "independent reference")
    for k in PCI:
        add(compare(read_table(spark, settings, f"CURATED.PCI_{k.upper()}"), REFERENCE / f"pci__{k}.csv",
                    table=f"CURATED.PCI_{k.upper()}"), "independent reference")
    out = settings.report_path
    money = ("TOTAL_EXPOSURE", "RWA", "TOTAL_BALANCE", "TOTAL_PAST_DUE", "GROSS_LOANS", "TOTAL_ALLOWANCE",
             "NPL_BALANCE", "TOTAL_REVENUE", "NET_PROFIT")
    for s in ("RWA", "Delinquency", "LLP_Coverage"):
        c = check_sheet(out / "REG_REPORT_202401.xlsx", s, EXPORTS / f"REG_REPORT_202401_{s}.csv",
                        gx001=s == "LLP_Coverage", money=money, resort=gx002_order if s == "Delinquency" else None)
        rows.append({"dataset": c["check"], "source": "SAS export golden", "ok": c["ok"], "detail": c["problems"],
                     "note": {"Delinquency": "GX-002", "LLP_Coverage": "GX-001"}.get(s, "")})
    c = check_sheet(out / "PROFITABILITY_202401.xlsx", "By_Segment",
                    REFERENCE / "reports__segment_profitability.csv", money=money)
    rows.append({"dataset": c["check"], "source": "independent reference", "ok": c["ok"], "detail": c["problems"],
                 "note": ""})
    from openpyxl import load_workbook
    names = load_workbook(out / "REG_REPORT_202401.xlsx").sheetnames
    rows.append({"dataset": "REG_REPORT_202401.xlsx sheets", "source": "estate call order", "note": "EX-002",
                 "ok": names == ["RWA", "Delinquency", "LLP_Coverage"], "detail": names})
    return rows


def check(results, name, ok, detail):
    results.append({"scenario": name, "ok": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + " " + json.dumps(detail, default=str)[:600])


def statuses(r):
    return [(s.task.step, s.status) for s in r.steps]


def report_md(par, scen, path):
    lines = ["# Final parity report: SAS estate -> PySpark", "",
             "Generated by `python -m migration.scripts.run_phase5` (end-to-end run of the batch workflows "
             "on a fresh lakehouse, run date 31JAN2024).", "",
             "Expected sources: **SAS golden** = `/data/sas/golden/*.csv` from the OpenSAS Docker harness; "
             "**SAS export golden** = the harness's own `%export_xlsx` files (`/data/sas/golden/exports`); "
             "**independent reference** = `build_reference.py`, plain Python, not SAS-generated, for the programs "
             "OpenSAS cannot run faithfully. Exceptions are defined in `migration_decisions.md`.", "",
             f"Datasets: {sum(r['ok'] for r in par)} / {len(par)} match.", "",
             "| Dataset | Expected source | Rows (port / expected) | Result | Exception |", "|---|---|---|---|---|"]
    for r in par:
        n = f"{r['rows']} / {r['expected']}" if "rows" in r else "-"
        lines.append(f"| {r['dataset']} | {r['source']} | {n} | {'match' if r['ok'] else 'MISMATCH'} | "
                     f"{r['note'] or '-'} |")
    lines += ["", "## Workflow scenarios", "", "| Scenario | Result |", "|---|---|"]
    lines += [f"| {s['scenario']} | {'pass' if s['ok'] else 'FAIL'} |" for s in scen]
    Path(path).write_text("\n".join(lines) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    ap.add_argument("--report")
    a = ap.parse_args()
    base = load_settings(business_date=D1)
    if not str(base.lakehouse).startswith("/tmp/"):
        raise SystemExit("set LAKEHOUSE_ROOT to a scratch path under /tmp")
    seed(base)
    settings = replace(base, data_root=base.lakehouse / "_data_root")       # reports/output under scratch
    spark = get_spark(settings, "phase5")
    sns = Sns()
    res: list[dict] = []

    banking = replace(DAILY_BANKING, tasks=tuple(flaky_once(t) if t.key == "credit_risk_scoring" else t
                                                 for t in DAILY_BANKING.tasks))
    rb = run_batch(banking, spark, settings, D1, sleep=lambda s: None)
    ri = run_batch(DAILY_INSURANCE, spark, settings, D1)
    rr = run_batch(MONTHLY_REPORTS, spark, settings, D1)
    attempts = {s.task.key: s.attempts for s in rb.steps}
    alerts = sns.drain()
    check(res, "S1 batches pass for 31JAN2024", rb.ok and ri.ok and rr.ok,
          {"banking": statuses(rb), "insurance": statuses(ri), "reports": statuses(rr)})
    check(res, "S1 transient error retried once", attempts.get("credit_risk_scoring") == 2, attempts)
    check(res, "S1 alerts: DL summary, SIU to on-call, no failure alert",
          alerts["DL"] == [f"Batch {rb.batch_id}: 4 pass / 0 fail of 4 steps"]
          and alerts["ONCALL"] == ["SIU ALERT: 7 high-risk claims on 31JAN2024"] and not alerts["DEFAULT"], alerts)
    par = parity(spark, settings)
    check(res, "S1 parity: every output matches", all(r["ok"] for r in par),
          [r for r in par if not r["ok"]] or f"{len(par)} datasets")
    hist = [(r.BATCH_ID, r.STEP_NUM, r.STATUS, r.ATTEMPTS) for r in read_table(spark, settings, HISTORY).collect()]
    check(res, "S1 ARCHIVE.BATCH_HISTORY", len(hist) == 8 and {h[2] for h in hist} == {"PASS"}, hist)

    before = counts(spark, settings)
    again = [run_batch(w, spark, settings, D1) for w in (DAILY_BANKING, DAILY_INSURANCE, MONTHLY_REPORTS)]
    after = counts(spark, settings)
    changed = {t: (before.get(t), n) for t, n in after.items() if t != HISTORY and before.get(t) != n}
    check(res, "S2 rerun 31JAN2024: all SKIPPED, no duplicates",
          all(r.ok and {s.status for s in r.steps} == {"SKIPPED"} for r in again) and not changed,
          {"statuses": [statuses(r) for r in again], "changed": changed})
    sns.drain()

    fb = run_batch(DAILY_BANKING, spark, settings, D2)
    alerts = sns.drain()
    check(res, "S3 missing TXN feed 01FEB2024: abort + on-call alert",
          fb.aborted and statuses(fb) == [(1, "PASS"), (2, "FAIL")] and "FeedMissing" in fb.steps[1].error
          and alerts["ONCALL"] == [f"BATCH FAILURE: {fb.batch_id} at step 2"]
          and alerts["DL"] == [f"Batch {fb.batch_id}: 1 pass / 1 fail of 2 steps"],
          {"steps": statuses(fb), "error": fb.steps[-1].error, "alerts": alerts})

    env = {**os.environ, "BUSINESS_DATE": "2024-02-01", "DATA_ROOT": str(settings.data_root),
           "ALERT_BACKEND": "log"}
    p = subprocess.run([sys.executable, "-m", "migration.workflows", "daily_insurance", "--run-date", "2024-02-01"],
                       env=env, capture_output=True, text=True)
    out = p.stdout.strip().splitlines()[-1] if p.stdout.strip() else ""
    check(res, "S4 CLI missing claims feed: exit 1 + on-call alert",
          p.returncode == 1 and '"STATUS": "FAIL"' in out and "BATCH FAILURE: INS_20240201_" in p.stderr
          and "at step 1" in p.stderr, {"rc": p.returncode, "out": out[-300:]})

    from pyspark.sql import functions as F
    feed = read_table(spark, settings, "RAW_BANK.TXN_FEED_20240131")
    # the upstream feed delivery (RAW_BANK is read-only to the jobs)
    (feed.withColumn("TRANSACTION_ID", F.concat(F.lit("F"), F.col("TRANSACTION_ID")))
                .withColumn("TRANSACTION_DATE", F.date_add("TRANSACTION_DATE", 1))
                .withColumn("POST_DATE", F.date_add("POST_DATE", 1))
                .write.format("delta").mode("overwrite").save(settings.table_location("RAW_BANK", "TXN_FEED_20240201")))
    rs = run_batch(DAILY_BANKING, spark, settings, D2)
    check(res, "S5 feed arrives, rerun 01FEB2024 resumes at step 2",
          rs.ok and statuses(rs) == [(1, "SKIPPED"), (2, "PASS"), (3, "PASS"), (4, "PASS")], statuses(rs))
    os.environ.pop("ALERT_TOPIC_ONCALL")
    os.environ.pop("ALERT_TOPIC_ARN")
    claims = DAILY_INSURANCE.task("claims_processing")
    state = {"n": 0}

    def fail_after_appends(spark_, s):
        out = claims.fn(spark_, s)
        state["n"] += 1
        if state["n"] == 1:
            raise ConnectionError("injected failure after the appends")
        return out
    before = counts(spark, settings)
    r6 = run_batch(replace(DAILY_INSURANCE, tasks=(replace(claims, fn=fail_after_appends, retry_delay_s=0),)),
                   spark, settings, D1, force=True, sleep=lambda s: None)
    after = counts(spark, settings)
    delta = {t: after[t] - before.get(t, 0) for t in claims.outputs}
    check(res, "S6 alert transport down + failure after appends: rolled back, appended once",
          r6.ok and r6.steps[0].attempts == 2 and r6.steps[0].stats.get("alert_sent") is False
          and delta == {"STG_INS.CLAIMS_REGISTER": 68, "STG_INS.CLAIMS_REVIEW_QUEUE": 26, "STG_INS.FRAUD_ALERTS": 7},
          {"steps": statuses(r6), "attempts": r6.steps[0].attempts, "stats": r6.steps[0].stats, "appended": delta})
    sns.mock.stop()

    ok = all(r["ok"] for r in res)
    if a.json:
        Path(a.json).write_text(json.dumps({"scenarios": res, "parity": par}, indent=2, default=str))
    if a.report:
        report_md(par, res, a.report)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
