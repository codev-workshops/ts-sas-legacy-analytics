"""Databricks task entry point: one workflow step per Databricks task (see databricks.yml).

    task_entry.py --workflow daily_banking --task credit_risk_scoring --run-date 2024-01-31 --batch-id ...
    task_entry.py --workflow daily_banking --summary --run-date ... --batch-id ...

Same semantics as the local runner: rerun guard, in-process retries of transient errors only
(the Databricks task itself has max_retries 0, so a FeedMissing is never retried), atomic
rollback, one control row per step. A failed step sends the on-call BATCH FAILURE alert and
exits non-zero, so Databricks skips the dependent tasks (ABORT_ON_ERR=Y). The banking summary
task (run_if ALL_DONE) sends the DL summary and exits non-zero when any step failed, so the job
run ends Failed and the job's on_failure notifications fire."""
from __future__ import annotations

import argparse
import logging
import sys

from migration.workflows.runner import _alert, run_step

log = logging.getLogger("migration.workflows")


def latest_by_step(rows: list[dict]) -> list[dict]:
    """The last control row of each step in this BATCH_ID (a Databricks repair run reruns a
    failed task under the same job run id), SKIPPED steps excluded."""
    last: dict[float, dict] = {}
    for r in sorted(rows, key=lambda r: r["END_TIME"]):
        last[r["STEP_NUM"]] = r
    return [r for _, r in sorted(last.items()) if r["STATUS"] != "SKIPPED"]


def summary(settings, batch_id: str, rows: list[dict], workflow: str, sender,
            steps: tuple[int, ...] = ()) -> int:
    """DL batch summary; exit 1 if any step failed or if a step in `steps` wrote no control row
    without an earlier failure explaining it (task died: OOM, cluster loss, cancel, or the
    history append itself failing), so the job run ends Failed and on_failure fires."""
    ran = latest_by_step(rows)
    p, f = sum(r["STATUS"] == "PASS" for r in ran), sum(r["STATUS"] == "FAIL" for r in ran)
    seen = {int(r["STEP_NUM"]) for r in rows}
    lost = [] if f else [n for n in steps if n not in seen]
    subject = f"Batch {batch_id}: {p} pass / {f} fail of {len(ran)} steps"
    body = "See ARCHIVE.BATCH_HISTORY for details."
    if lost:
        subject += f"; {len(lost)} step(s) did not report"
        body = f"Steps {', '.join(map(str, lost))} have no control row (task crashed or was cancelled). " + body
    _alert(settings, settings.email_dl, subject, body, "ERROR" if f or lost else "INFO", workflow, sender)
    return 1 if f or lost else 0


def run_task(wf, key: str, spark, settings, history, batch_id: str, force: bool, sender) -> int:
    task = wf.task(key)
    res = run_step(task, spark, settings, settings.business_date, history, batch_id, force=force)
    if res.status != "FAIL":
        return 0
    if settings.abort_on_err:
        _alert(settings, settings.email_oncall, f"BATCH FAILURE: {batch_id} at step {task.step}",
               f"Step {task.step} ({task.name}) failed with {res.error}. Batch halted. "
               f"Repair the run from task {task.key}.", "CRITICAL", wf.name, sender)
    log.error("step %s (%s) failed: %s", task.step, task.name, res.error)
    return 1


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
    from migration.config.sources import read_table, table_exists
    from migration.config.spark import get_spark
    from migration.utils.alerting import send_alert
    from migration.workflows.runner import HISTORY, DeltaHistory, batch_prefix
    from migration.workflows.tasks import WORKFLOWS
    wf = WORKFLOWS[a.workflow]
    settings = load_settings(business_date=a.run_date or None)
    spark = get_spark(settings, a.workflow)
    batch_id = batch_prefix(wf, settings.business_date) + a.batch_id
    if a.summary:
        rows = ([r.asDict() for r in read_table(spark, settings, HISTORY).where(F.col("BATCH_ID") == batch_id)
                 .collect()] if table_exists(spark, settings, HISTORY) else [])
        return summary(settings, batch_id, rows, wf.name, send_alert, tuple(t.step for t in wf.tasks))
    return run_task(wf, a.task, spark, settings, DeltaHistory(spark, settings), batch_id,
                    a.force.lower() == "true", send_alert)


if __name__ == "__main__":
    sys.exit(main())
