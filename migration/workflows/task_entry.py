"""Databricks task entry point: one workflow step per Databricks task (see databricks.yml).

    task_entry.py --workflow daily_banking --task credit_risk_scoring --run-date 2024-01-31 --batch-id ...
    task_entry.py --workflow daily_banking --summary --run-date ... --batch-id ...

A failed step raises, so Databricks marks the task failed, skips the dependent tasks
(ABORT_ON_ERR=Y) and sends the job's on-failure notification (%sendmail to &EMAIL_ONCALL).
Databricks retries the task (max_retries); the in-process retry is therefore disabled here.
The summary task (run_if ALL_DONE) sends the banking DL summary from ARCHIVE.BATCH_HISTORY."""
from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import replace


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workflow", required=True)
    ap.add_argument("--task")
    ap.add_argument("--summary", action="store_true")
    ap.add_argument("--run-date", default="")
    ap.add_argument("--batch-id", required=True, help="job-run-scoped id, e.g. {{job.run_id}}")
    ap.add_argument("--force", default="false")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    from pyspark.sql import functions as F

    from migration.config.settings import load_settings
    from migration.config.sources import read_table
    from migration.config.spark import get_spark
    from migration.utils.alerting import send_alert
    from migration.workflows.runner import HISTORY, DeltaHistory, batch_prefix, run_step
    from migration.workflows.tasks import WORKFLOWS
    wf = WORKFLOWS[a.workflow]
    settings = load_settings(business_date=a.run_date or None)
    spark = get_spark(settings, a.workflow)
    batch_id = batch_prefix(wf, settings.business_date) + a.batch_id
    if a.summary:
        rows = (read_table(spark, settings, HISTORY).where(F.col("BATCH_ID") == batch_id)
                .where(F.col("STATUS") != "SKIPPED").collect())
        p, f = sum(r.STATUS == "PASS" for r in rows), sum(r.STATUS == "FAIL" for r in rows)
        send_alert(settings, settings.email_dl, f"Batch {batch_id}: {p} pass / {f} fail of {len(rows)} steps",
                   "See ARCHIVE.BATCH_HISTORY for details.", "ERROR" if f else "INFO", a.workflow)
        return 0
    task = replace(wf.task(a.task), max_retries=0)
    res = run_step(task, spark, settings, settings.business_date, DeltaHistory(spark, settings), batch_id,
                   force=a.force.lower() == "true")
    if res.status == "FAIL":
        raise SystemExit(f"step {task.step} ({task.name}) failed: {res.error}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
