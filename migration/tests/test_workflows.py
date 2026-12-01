"""Phase 5: batch runner semantics vs BatchJobs/run_daily_*.sas (no Spark needed)."""
from dataclasses import replace
from datetime import date

import pytest

from migration.jobs.banking.daily_transaction_processing import FeedMissing
from migration.workflows import bundle
from migration.workflows.runner import MemoryHistory, Task, Workflow, run_batch
from migration.workflows.tasks import DAILY_BANKING, DAILY_INSURANCE, WORKFLOWS

D = date(2024, 1, 31)


class Calls:
    def __init__(self):
        self.ran, self.alerts = [], []

    def task(self, step, fail=None, times=1):
        state = {"n": 0}

        def fn(spark, s):
            self.ran.append((step, s.business_date))
            state["n"] += 1
            if fail and state["n"] <= times:
                raise fail
            return {"step": step}
        return Task(step, f"t{step}", f"Step {step}", f"/p/s{step}.sas", fn, max_retries=2, retry_delay_s=0)

    def send(self, settings, to, subject, body, severity, job):
        self.alerts.append((to, subject, severity))


def wf(*tasks, summary=True):
    return Workflow("w", "BANK", tuple(tasks), summary_alert=summary)


def test_steps_run_in_order_with_run_date_and_control_rows(settings):
    c, h = Calls(), MemoryHistory()
    r = run_batch(wf(c.task(2), c.task(1)), None, settings, run_date=date(2024, 2, 1), history=h, sender=c.send)
    assert r.ok and c.ran == [(1, date(2024, 2, 1)), (2, date(2024, 2, 1))]
    assert [(x["STEP_NUM"], x["STATUS"], x["ATTEMPTS"]) for x in h.rows] == [(1.0, "PASS", 1.0), (2.0, "PASS", 1.0)]
    assert r.batch_id.startswith("BANK_20240201_") and {x["BATCH_ID"] for x in h.rows} == {r.batch_id}
    assert c.alerts == [(settings.email_dl, f"Batch {r.batch_id}: 2 pass / 0 fail of 2 steps", "INFO")]


def test_missing_feed_aborts_alerts_oncall_and_is_not_retried(settings):
    c, h = Calls(), MemoryHistory()
    r = run_batch(wf(c.task(1), c.task(2, FeedMissing("RAW_BANK.TXN_FEED_20240131 not found")), c.task(3)),
                  None, settings, run_date=D, history=h, sender=c.send)
    assert not r.ok and r.aborted and [s for s, _ in c.ran] == [1, 2]
    assert [x["STATUS"] for x in h.rows] == ["PASS", "FAIL"] and h.rows[1]["ATTEMPTS"] == 1.0
    assert "FeedMissing" in h.rows[1]["ERROR_MSG"]
    assert c.alerts[0] == (settings.email_oncall, f"BATCH FAILURE: {r.batch_id} at step 2", "CRITICAL")
    assert c.alerts[1] == (settings.email_dl, f"Batch {r.batch_id}: 1 pass / 1 fail of 2 steps", "ERROR")


def test_abort_on_err_n_continues(settings):
    c, h = Calls(), MemoryHistory()
    r = run_batch(wf(c.task(1, ValueError("bad")), c.task(2)), None, replace(settings, abort_on_err=False),
                  run_date=D, history=h, sender=c.send)
    assert not r.ok and not r.aborted and [x["STATUS"] for x in h.rows] == ["FAIL", "PASS"]
    assert [a[0] for a in c.alerts] == [settings.email_dl]


def test_transient_errors_retry_then_pass_or_fail(settings):
    c, h = Calls(), MemoryHistory()
    r = run_batch(wf(c.task(1, ConnectionError("jdbc reset"), times=2)), None, settings, run_date=D, history=h,
                  sender=c.send)
    assert r.ok and h.rows[0]["ATTEMPTS"] == 3.0 and len(h.rows) == 1
    c, h = Calls(), MemoryHistory()
    r = run_batch(wf(c.task(1, ConnectionError("down"), times=9)), None, settings, run_date=D, history=h,
                  sender=c.send)
    assert not r.ok and h.rows[0]["ATTEMPTS"] == 3.0 and h.rows[0]["STATUS"] == "FAIL"


def test_rerun_guard_restart_and_force(settings):
    c, h = Calls(), MemoryHistory()
    t2 = c.task(2, OSError("disk"), times=3)
    w = wf(c.task(1), t2, c.task(3))
    assert not run_batch(w, None, settings, run_date=D, history=h, sender=c.send).ok
    c.ran.clear()
    r = run_batch(w, None, settings, run_date=D, history=h, sender=c.send)        # rerun: step 1 skipped
    assert r.ok and [s for s, _ in c.ran] == [2, 3]
    assert [x.status for x in r.steps] == ["SKIPPED", "PASS", "PASS"] and "already PASSED" in r.steps[0].error
    c.ran.clear()
    assert run_batch(w, None, settings, run_date=D, history=h, sender=c.send).counts() == (0, 0, 0)
    assert c.ran == []
    run_batch(w, None, settings, run_date=D, history=h, sender=c.send, force=True, restart_from=3)
    assert [s for s, _ in c.ran] == [3]
    c.ran.clear()
    run_batch(w, None, settings, run_date=date(2024, 2, 1), history=h, sender=c.send)  # other date: all run
    assert [s for s, _ in c.ran] == [1, 2, 3]


def test_alert_failure_does_not_mask_step_result(settings):
    c, h = Calls(), MemoryHistory()

    def broken(*a, **k):
        raise RuntimeError("sns down")
    r = run_batch(wf(c.task(1, FeedMissing("x"))), None, settings, run_date=D, history=h, sender=broken)
    assert r.aborted and h.rows[0]["STATUS"] == "FAIL"


def test_task_graphs_mirror_batchjobs():
    assert [(t.step, t.program.rsplit("/", 1)[1]) for t in DAILY_BANKING.tasks] == [
        (1, "load_customer_accounts.sas"), (2, "daily_transaction_processing.sas"), (3, "credit_risk_scoring.sas"),
        (4, "monthly_regulatory_reporting.sas")]
    assert [t.program.rsplit("/", 1)[1] for t in DAILY_INSURANCE.tasks] == ["claims_processing.sas",
                                                                             "policy_valuation.sas"]
    assert DAILY_BANKING.summary_alert and not DAILY_INSURANCE.summary_alert


def test_bundle_is_generated_and_chains_tasks():
    assert bundle.main(["--check"]) == 0
    j = bundle.job(DAILY_BANKING)
    keys = [t["task_key"] for t in j["tasks"]]
    assert keys == [t.key for t in DAILY_BANKING.tasks] + ["batch_summary"]
    assert all(t["depends_on"] == [{"task_key": keys[i]}] for i, t in enumerate(j["tasks"][1:4]))
    assert j["tasks"][-1]["run_if"] == "ALL_DONE" and j["max_concurrent_runs"] == 1
    assert set(WORKFLOWS) == {"daily_banking", "daily_insurance", "monthly_reports"}


def test_notify_logs_transport_failure_and_jobs_alert_oncall(settings, monkeypatch):
    import re
    from pathlib import Path

    from migration.utils.alerting import notify
    monkeypatch.setenv("ALERT_BACKEND", "sns")
    for k in ("ALERT_TOPIC_ONCALL", "ALERT_TOPIC_DL", "ALERT_TOPIC_ARN"):
        monkeypatch.delenv(k, raising=False)
    assert notify(settings, to=settings.email_oncall, subject="s", sns_client=object()) is False
    with pytest.raises(ValueError):
        notify(settings, to="", subject="s")
    jobs = Path(__file__).resolve().parents[1] / "jobs"
    for p in jobs.rglob("*.py"):
        src = p.read_text()
        assert "send_alert(" not in src, f"{p.name}: in-job alerts go through notify()"
        assert not re.search(r'to="[A-Z]+"', src), f"{p.name}: use settings.email_* (SAS &EMAIL_*)"


def test_task_outputs_cover_every_job_write():
    import inspect
    import re
    from migration.workflows.tasks import MONTHLY_REPORTS, PCI_OUTPUTS
    from migration.scripts.run_phase3 import PCI
    assert set(PCI_OUTPUTS) == {f"CURATED.PCI_{k.upper()}" for k in PCI}
    for wf_ in (DAILY_BANKING, DAILY_INSURANCE, MONTHLY_REPORTS):
        for t in wf_.tasks:
            src = inspect.getsource(inspect.getmodule(__import__(f"migration.jobs.{_pkg(t.key)}.{t.key}",
                                                                 fromlist=["run"])))
            written = set(re.findall(r'(?:write_table|proc_append)\((?:[^()]|\([^()]*\))*?"([A-Z_]+\.[A-Z0-9_]+)"', src))
            assert written <= set(t.outputs), (t.key, written - set(t.outputs))


def _pkg(key):
    return {"claims_processing": "insurance", "policy_valuation": "insurance", "customer_profitability": "reports",
            "parent_child_index": "hierarchy"}.get(key, "banking")


def test_failed_attempt_is_rolled_back_so_retry_appends_once(spark, settings, tmp_path):
    from migration.config.sources import read_table, table_exists, write_table
    s = replace(settings, lakehouse=tmp_path)
    write_table(spark.range(3).toDF("X"), s, "CURATED.RB_BASE")
    calls = {"n": 0}

    def fn(sp, st):
        calls["n"] += 1
        write_table(sp.range(2).toDF("X"), st, "CURATED.RB_BASE", mode="append")
        write_table(sp.range(1).toDF("X"), st, "CURATED.RB_NEW", mode="append")
        if calls["n"] < 3:
            raise ConnectionError("reset after the appends")
        return {}
    t = Task(1, "t", "T", "/p.sas", fn, max_retries=2, retry_delay_s=0, outputs=("CURATED.RB_BASE", "CURATED.RB_NEW"))
    r = run_batch(wf(t, summary=False), spark, s, run_date=D, history=MemoryHistory(), sender=Calls().send)
    assert r.ok and r.steps[0].attempts == 3
    assert read_table(spark, s, "CURATED.RB_BASE").count() == 5 and read_table(spark, s, "CURATED.RB_NEW").count() == 1
    t = replace(t, fn=lambda sp, st: (write_table(sp.range(2).toDF("X"), st, "CURATED.RB_BASE", mode="append"),
                                      write_table(sp.range(1).toDF("X"), st, "CURATED.RB_NEW2", mode="append"),
                                      1 / 0), outputs=("CURATED.RB_BASE", "CURATED.RB_NEW2"))
    r = run_batch(wf(t, summary=False), spark, s, run_date=D, history=MemoryHistory(), sender=Calls().send)
    assert not r.ok and read_table(spark, s, "CURATED.RB_BASE").count() == 5
    assert not table_exists(spark, s, "CURATED.RB_NEW2")


def test_task_entry_failure_alert_and_summary_exit(settings):
    from datetime import datetime

    from migration.workflows import task_entry
    c, h = Calls(), MemoryHistory()
    w = wf(c.task(1), c.task(2, FeedMissing("no feed")))
    s = replace(settings, business_date=D)
    assert task_entry.run_task(w, "t1", None, s, h, "BANK_20240131_99", False, c.send) == 0
    assert task_entry.run_task(w, "t2", None, s, h, "BANK_20240131_99", False, c.send) == 1
    assert h.rows[-1]["ATTEMPTS"] == 1.0 and c.alerts == [(s.email_oncall, "BATCH FAILURE: BANK_20240131_99 at step 2",
                                                          "CRITICAL")]
    assert task_entry.summary(s, "BANK_20240131_99", h.rows, "w", c.send) == 1
    assert c.alerts[-1] == (s.email_dl, "Batch BANK_20240131_99: 1 pass / 1 fail of 2 steps", "ERROR")
    later = {**h.rows[-1], "STATUS": "PASS", "END_TIME": datetime(2999, 1, 1)}         # repair run
    assert task_entry.summary(s, "BANK_20240131_99", h.rows + [later], "w", c.send) == 0
    assert c.alerts[-1][1] == "Batch BANK_20240131_99: 2 pass / 0 fail of 2 steps"


def test_task_entry_summary_fails_when_a_step_never_reported(settings):
    from migration.workflows import task_entry
    c, h = Calls(), MemoryHistory()
    w = wf(c.task(1), c.task(2))
    s = replace(settings, business_date=D)
    assert task_entry.run_task(w, "t1", None, s, h, "B", False, c.send) == 0     # step 2 dies, no row
    assert task_entry.summary(s, "B", h.rows, "w", c.send, (1, 2)) == 1
    assert c.alerts[-1] == (s.email_dl, "Batch B: 1 pass / 0 fail of 1 steps; 1 step(s) did not report", "ERROR")
    assert task_entry.summary(s, "B", [], "w", c.send, (1, 2)) == 1              # nothing reported
    assert task_entry.run_task(w, "t2", None, s, h, "B", False, c.send) == 0     # repair run
    assert task_entry.summary(s, "B", h.rows, "w", c.send, (1, 2)) == 0


def test_bundle_retries_in_process_and_wires_alert_topics():
    j = bundle.job(DAILY_BANKING)
    assert all(t["max_retries"] == 0 for t in j["tasks"])
    env = j["job_clusters"][0]["new_cluster"]["spark_env_vars"]
    assert {"ALERT_TOPIC_ONCALL", "ALERT_TOPIC_DL", "ALERT_TOPIC_ARN"} <= set(env) and env["ALERT_BACKEND"] == "sns"
    assert "depends_on" not in bundle.job(DAILY_INSURANCE)["tasks"][0]
