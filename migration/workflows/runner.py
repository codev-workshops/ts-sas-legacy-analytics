"""Batch runner replacing BatchJobs/run_daily_*.sas (%run_step, WORK.BATCH_CONTROL, %sendmail).

SAS                                         | here
--------------------------------------------|-----------------------------------------------
%run_step(n, name, program) + %include      | `run_step(task, ctx)`: one Python job call
&SYSCC > 4 after the %include               | the job raised an exception
ABORT_ON_ERR=Y: %sendmail(&EMAIL_ONCALL),   | `send_alert(email_oncall, CRITICAL)`, later steps
  _batch_abort=1                            |   are not run (Databricks: depends_on)
restart_from=n                              | `restart_from=n` (earlier steps skipped, no row)
WORK.BATCH_CONTROL -> PROC APPEND           | one row per step appended to ARCHIVE.BATCH_HISTORY
  ARCHIVE.BATCH_HISTORY at the end          |   as soon as the step ends (survives a crash)
summary %sendmail(&EMAIL_DL) (banking only) | `send_alert(email_dl)` when `workflow.summary_alert`
Control-M rerun                             | rerun guard: a step that already PASSED for the same
                                            |   workflow and run date is SKIPPED unless force=True,
                                            |   so a rerun does not append its rows twice
(none)                                      | retries: transient errors are retried `max_retries`
                                            |   times; deterministic errors fail at once
partial PROC APPENDs left by a failed step  | atomic steps: a failed attempt's Delta outputs are
                                            |   restored to their pre-attempt versions (`outputs`)
"""
from __future__ import annotations

import logging
import time
import traceback
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import Callable

log = logging.getLogger("migration.workflows")

CONTROL_COLUMNS = ["BATCH_ID", "STEP_NUM", "STEP_NAME", "PROGRAM_PATH", "STATUS", "START_TIME", "END_TIME",
                   "DURATION", "ERROR_MSG", "ATTEMPTS"]
HISTORY = "ARCHIVE.BATCH_HISTORY"


@dataclass(frozen=True)
class Task:
    step: int
    key: str                                   # Databricks task_key
    name: str                                  # SAS step name
    program: str                               # SAS program it replaces
    fn: Callable                               # fn(spark, settings) -> dict, settings.business_date = run date
    max_retries: int = 2
    retry_delay_s: float = 30.0
    outputs: tuple[str, ...] = ()              # Delta tables the step writes; rolled back if it fails


@dataclass(frozen=True)
class Workflow:
    name: str
    prefix: str                                # BATCH_ID prefix (BANK_, INS_)
    tasks: tuple[Task, ...]
    summary_alert: bool = False
    schedule: str = ""                         # Quartz cron for the Databricks job

    def task(self, key: str) -> Task:
        for t in self.tasks:
            if t.key == key:
                return t
        raise KeyError(f"{self.name} has no task {key!r}")


def non_retryable() -> tuple[type, ...]:
    """Errors a retry cannot fix: missing feed, bad parameters, bad data, programming errors."""
    from migration.jobs.banking.daily_transaction_processing import FeedMissing as BankFeedMissing
    from migration.jobs.insurance.claims_processing import FeedMissing as InsFeedMissing
    from migration.utils.macros import ParmError
    out: tuple[type, ...] = (BankFeedMissing, InsFeedMissing, ParmError, ValueError, KeyError, TypeError,
                             AttributeError, NameError, AssertionError)
    try:
        from pyspark.errors import AnalysisException
        out += (AnalysisException,)
    except ImportError:                                            # pragma: no cover
        pass
    return out


@dataclass
class StepResult:
    task: Task
    status: str                                # PASS | FAIL | SKIPPED
    start: datetime
    end: datetime
    attempts: int = 0
    error: str = ""
    stats: dict = field(default_factory=dict)

    def row(self, batch_id: str) -> dict:
        return {"BATCH_ID": batch_id, "STEP_NUM": float(self.task.step), "STEP_NAME": self.task.name,
                "PROGRAM_PATH": self.task.program, "STATUS": self.status, "START_TIME": self.start,
                "END_TIME": self.end, "DURATION": (self.end - self.start).total_seconds(),
                "ERROR_MSG": self.error[:500], "ATTEMPTS": float(self.attempts)}


@dataclass
class BatchResult:
    workflow: str
    batch_id: str
    run_date: date
    steps: list[StepResult]
    aborted: bool = False

    @property
    def ok(self) -> bool:
        return not self.aborted and all(s.status != "FAIL" for s in self.steps)

    def counts(self) -> tuple[int, int, int]:
        ran = [s for s in self.steps if s.status != "SKIPPED"]
        return (sum(s.status == "PASS" for s in ran), sum(s.status == "FAIL" for s in ran), len(ran))


class DeltaHistory:
    """ARCHIVE.BATCH_HISTORY on Delta (PROC APPEND ... FORCE)."""

    def __init__(self, spark, settings):
        self.spark, self.settings = spark, settings

    def append(self, rows: list[dict]) -> None:
        from pyspark.sql import types as T

        from migration.utils.delta_io import proc_append
        schema = T.StructType([T.StructField(c, T.TimestampType() if c in ("START_TIME", "END_TIME") else
                                             T.DoubleType() if c in ("STEP_NUM", "DURATION", "ATTEMPTS") else
                                             T.StringType()) for c in CONTROL_COLUMNS])
        df = self.spark.createDataFrame([tuple(r[c] for c in CONTROL_COLUMNS) for r in rows], schema)
        proc_append(self.spark, self.settings, HISTORY, df)

    def passed(self, batch_prefix: str) -> dict[int, str]:
        """step -> BATCH_ID of an earlier PASS whose BATCH_ID starts with `batch_prefix`."""
        from pyspark.sql import functions as F

        from migration.config.sources import read_table, table_exists
        if not table_exists(self.spark, self.settings, HISTORY):
            return {}
        rows = (read_table(self.spark, self.settings, HISTORY)
                .where(F.col("BATCH_ID").startswith(batch_prefix) & (F.col("STATUS") == "PASS"))
                .select("STEP_NUM", "BATCH_ID").collect())
        return {int(r.STEP_NUM): r.BATCH_ID for r in rows}


class MemoryHistory:
    def __init__(self):
        self.rows: list[dict] = []

    def append(self, rows: list[dict]) -> None:
        self.rows.extend(rows)

    def passed(self, batch_prefix: str) -> dict[int, str]:
        return {int(r["STEP_NUM"]): r["BATCH_ID"] for r in self.rows
                if r["BATCH_ID"].startswith(batch_prefix) and r["STATUS"] == "PASS"}


def batch_prefix(workflow: Workflow, run_date: date) -> str:
    return f"{workflow.prefix}_{run_date:%Y%m%d}_"


def new_batch_id(workflow: Workflow, run_date: date, now: datetime | None = None) -> str:
    return batch_prefix(workflow, run_date) + f"{now or datetime.now():%Y%m%dT%H%M%S}"


def _alert(settings, to, subject, body, severity, job, sender):
    try:
        sender(settings, to=to, subject=subject, body=body, severity=severity, job=job)
    except Exception:                                              # noqa: BLE001 - never mask the step result
        log.exception("alert failed: %s", subject)


def snapshot(spark, settings, tables) -> dict[str, int | None]:
    """Delta version of each Delta output before an attempt (JDBC outputs are not versioned)."""
    if spark is None or not tables:
        return {}
    from migration.utils.delta_io import table_version
    return {t: table_version(spark, settings, t) for t in tables
            if settings.library(t.split(".", 1)[0]).jdbc is None}


def rollback(spark, settings, snap: dict[str, int | None]) -> list[str]:
    """Return every output to its pre-attempt version, so a failed attempt leaves no partial
    appends and a retry or rerun does not duplicate rows. Returns the tables restored."""
    from migration.utils.delta_io import restore_version, table_version
    done = []
    for t, v in snap.items():
        if table_version(spark, settings, t) != v:
            restore_version(spark, settings, t, v)
            done.append(t)
    if done:
        log.warning("rolled back %s", ", ".join(f"{t}@{snap[t]}" for t in done))
    return done


def run_step(task: Task, spark, settings, run_date: date, history, batch_id: str, force: bool = False,
             sleep=time.sleep) -> StepResult:
    """Run one step with the rerun guard and retries, and append its control row."""
    start = datetime.now()
    done = {} if force else history.passed(batch_id.rsplit("_", 1)[0] + "_")
    if task.step in done:
        res = StepResult(task, "SKIPPED", start, datetime.now(), error=f"already PASSED in {done[task.step]}")
        log.info("step %s (%s) skipped: %s", task.step, task.name, res.error)
        history.append([res.row(batch_id)])
        return res
    step_settings = replace(settings, business_date=run_date)
    fatal = non_retryable()
    attempt = 0
    while True:
        attempt += 1
        log.info("step %s (%s) attempt %s, run date %s", task.step, task.name, attempt, run_date)
        snap = snapshot(spark, step_settings, task.outputs)
        try:
            stats = task.fn(spark, step_settings) or {}
            res = StepResult(task, "PASS", start, datetime.now(), attempt, stats=stats)
            break
        except Exception as e:                                     # noqa: BLE001 - SYSCC > 4
            msg = f"{type(e).__name__}: {e}"
            try:
                rollback(spark, step_settings, snap)
            except Exception as rb:                                # noqa: BLE001 - cannot retry safely
                msg += f" | ROLLBACK FAILED: {type(rb).__name__}: {rb}"
                log.error("step %s (%s) rollback failed: %s", task.step, task.name, rb)
                attempt = task.max_retries + 1
            if isinstance(e, fatal) or attempt > task.max_retries:
                log.error("step %s (%s) FAILED: %s\n%s", task.step, task.name, msg, traceback.format_exc())
                res = StepResult(task, "FAIL", start, datetime.now(), attempt, error=msg)
                break
            log.warning("step %s (%s) transient failure, retrying in %ss: %s", task.step, task.name,
                        task.retry_delay_s, msg)
            sleep(task.retry_delay_s)
    history.append([res.row(batch_id)])
    return res


def run_batch(workflow: Workflow, spark, settings, run_date: date | None = None, restart_from: int | None = None,
              force: bool = False, history=None, sender=None, sleep=time.sleep,
              batch_id: str | None = None) -> BatchResult:
    """%run_daily_banking(run_date=, restart_from=) / %run_daily_insurance(...)."""
    from migration.utils.alerting import send_alert
    sender = sender or send_alert
    run_date = run_date or settings.business_date
    history = history if history is not None else DeltaHistory(spark, settings)
    batch_id = batch_id or new_batch_id(workflow, run_date)
    t0 = time.monotonic()
    log.info("%s batch %s started, run date %s, restart from %s", workflow.name, batch_id, run_date,
             restart_from or "BEGINNING")
    result = BatchResult(workflow.name, batch_id, run_date, [])
    for task in sorted(workflow.tasks, key=lambda t: t.step):
        if restart_from and task.step < restart_from:
            log.info("skipping step %s (%s): restart from %s", task.step, task.name, restart_from)
            continue
        res = run_step(task, spark, settings, run_date, history, batch_id, force, sleep)
        result.steps.append(res)
        if res.status == "FAIL" and settings.abort_on_err:
            _alert(settings, settings.email_oncall, f"BATCH FAILURE: {batch_id} at step {task.step}",
                   f"Step {task.step} ({task.name}) failed with {res.error}. Batch halted. "
                   f"Restart with restart_from={task.step}.", "CRITICAL", workflow.name, sender)
            result.aborted = True
            break
    if workflow.summary_alert:
        p, f, n = result.counts()
        dur = time.monotonic() - t0
        _alert(settings, settings.email_dl, f"Batch {batch_id}: {p} pass / {f} fail of {n} steps",
               f"See ARCHIVE.BATCH_HISTORY for details. Duration: {int(dur // 3600):02d}:"
               f"{int(dur % 3600 // 60):02d}:{int(dur % 60):02d}", "ERROR" if f else "INFO", workflow.name, sender)
    p, f, n = result.counts()
    log.info("%s batch %s completed: steps %s | pass %s | fail %s", workflow.name, batch_id, n, p, f)
    return result
