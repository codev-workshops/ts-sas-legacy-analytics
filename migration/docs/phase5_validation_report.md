# Phase 5 validation report: batch workflows and final parity (independent testing sub-agent, attempt 3)

- Branch `devin/1796119094-pyspark-phase5`, HEAD `cc3499e` ("Phase 5: batch_summary fails when a step never wrote a control row"). This report replaces the attempt-2 report, which was written against `2c7e810` and ended `SIGN-OFF: NO` because of F-6.
- **What changed since `2c7e810`** (`git diff 2c7e810 HEAD --stat`):
  - `migration/workflows/task_entry.py`: +20/−5, the F-6 fix.
  - `migration/tests/test_workflows.py`: +13, one new test.
  - `migration/docs/migration_decisions.md`: +2/−1, the F-6 row and O-2.
  - No other code changed. `runner.py`, `tasks.py`, `bundle.py`, `databricks.yml`, `__main__.py`, `migration/utils`, `migration/jobs`, `migration/scripts` and `final_parity_report.md` are all unchanged.
  - Even so, I re-ran every criterion end to end on fresh scratch roots, not just the F-6 parts.
- **Scratch roots.** Every run used `/tmp/qa5c/*` for both `LAKEHOUSE_ROOT` and `DATA_ROOT`. `find /data/sas/lakehouse /data/sas/reports -newer /tmp/qa5c/start_marker` returned 0 files.
- **What I did not touch.** I did not commit, push, switch branches or stop any containers. Oracle (:1521) and Postgres (:5433) were left running.
- **One file I did not write.** The working tree has an uncommitted change to `migration/docs/phase3_validation_report.md`, made by another process before this attempt (mtime 08:51). I did not touch it.
- **Independence of my checks.** My checks are my own scripts under `/tmp/qa5c/`, carried over from attempt 2 with their paths updated, plus a new `probe3.py`. None of them use the migration's comparison helpers:
  - `diff_all.py`, `tol.py`, `tol_rwa.py`: parity diffs.
  - `rb_check.py`: independent `RUNNING_BALANCES` derivation.
  - `probe.py`: attempt-2 probes A–G, re-run.
  - `probe3.py`: new F-6 probes C–C7, plus A, through the real `task_entry.main` with moto SNS→SQS.

## Result per acceptance criterion

| # | Criterion | Result | Evidence (summary) |
|---|---|---|---|
| 1 | End-to-end | **PASS** | Harness: 10/10 scenarios PASS, exit 0. Fresh-lakehouse seed plus the 3 workflow CLIs: all exit 0. My independent diff covers 39 outputs/sheets: row counts are equal everywhere and the set of flagged items is identical to attempt 2. The only differences are GX-001 and float rounding of ≤3.3e-9 relative. My own `RUNNING_BALANCES` derivation matches 610/610 |
| 2 | Orchestration fidelity | **PASS** | `runner.py` and `tasks.py` are unchanged since `2c7e810`. I re-read `run_daily_banking.sas` lines 12–160 against them, including `job_count` counting only executed steps, which matches `of {len(ran)} steps`. The attempt-2 line-by-line evidence still holds, and harness S1–S6 re-confirm it |
| 3 | Failure and alert paths | **PASS** | Re-run on a fresh lakehouse over moto SNS: missing feed (both batches) aborts with an on-call alert, downstream steps do not run, and the CLI exits 1. Transient errors are retried (`ATTEMPTS=2`) and deterministic ones are not. A dead transport gives `alert_sent=false` and the step still passes. A failed attempt is rolled back, and the rerun appends exactly once |
| 4 | Databricks bundle | **PASS** | `bundle --check` is up to date. Graph, `run_if`, `max_retries: 0`, notifications, schedules and topic variables are correct. **F-6 is fixed:** a step task that dies without a control row now makes `batch_summary` exit 1 with an ERROR DL mail naming the missing steps. There are no false failures on an all-SKIPPED rerun, after a repair run, or after an ordinary FAIL |
| 5 | Final parity report | **PASS** | `migration/docs/final_parity_report.md` is identical (ignoring timestamps) to the report my harness run produced: 40/40 rows, each with expected source and exception. Every row count equals my independent CLI run |
| 6 | Tests and regressions | **PASS** | pytest: **145 passed**, 1 skipped (attempt 2 had 144, plus the new F-6 test). Phase 3 harness: 28/28. Phase 4 harness: 8/8. Estate diff is empty. Golden is unchanged (57/57 SHA-256, identical to the attempt-2 baseline) |

Checks: **24 passed, 0 failed.**

| Check | Result |
|---|---|
| 1. `run_phase5` harness, 10 scenarios | pass |
| 2. Fresh lakehouse: `load_sources` (7/7 reachable) and the 3 workflow CLIs, rc 0 | pass |
| 3. Independent diff, 39 outputs/sheets vs golden/reference | pass (GX-001, rounding) |
| 4. Independent `RUNNING_BALANCES` derivation, plus re-check of the 3 other new reference CSVs | pass |
| 5. Step order and run-date propagation | pass |
| 6. SYSCC, `ABORT_ON_ERR` Y/N, `restart_from` | pass |
| 7. `BATCH_CONTROL` / `ARCHIVE.BATCH_HISTORY` columns, batch ID format | pass |
| 8. `%sendmail` subjects and recipients (failure, summary, SIU, account exceptions) | pass |
| 9. Documented deviations (rerun guard, retries, per-step rows, `ATTEMPTS`, rollback, O-2) | pass |
| 10. Missing feed: abort, on-call alert, no downstream steps, non-zero exit (both batches) | pass |
| 11. Transient error retried, deterministic error not retried | pass |
| 12. In-job alert to on-call topic; dead transport logged, step not masked (F-1) | pass |
| 13. Failed attempt rolled back; rerun resumes and appends once | pass |
| 14. `bundle --check` | pass |
| 15. Bundle graph, `run_if`, `max_retries: 0`, notifications, schedules, topic vars (F-3, F-4) | pass |
| 16. `task_entry` normal failure: alert, rc 1, summary rc 1 (F-2) | pass |
| 17. `task_entry` summary when a step task crashed without a control row (**F-6**) | **pass (fixed)** |
| 18. F-6 edge cases: no false failure on an all-SKIPPED rerun, repair clears the failure, skipped downstream steps not counted after a FAIL, first-step crash, nothing reported | pass |
| 19. Final parity report covers every output and agrees with my run (F-5) | pass |
| 20. pytest `migration/tests` | pass |
| 21. Phase 3 harness | pass |
| 22. Phase 4 harness | pass |
| 23. `git diff origin/main --stat -- Programs Macro BatchJobs Formats Config` is empty | pass |
| 24. Golden unchanged; nothing written to `/data/sas/lakehouse` or `/data/sas/reports` | pass |

## Re-verification of earlier findings

| ID | Finding | Status | How verified (attempt 3) |
|---|---|---|---|
| F-1 | In-job alerts went to DEFAULT; a failure after the appends duplicated rows on retry | fixed (still) | Probe D: "SIU ALERT: 7 high-risk claims on 31JAN2024" reaches the ONCALL queue, `alert_sent=true`. Probe E (ONCALL topic deleted): PASS, 1 attempt, appended once (68/26/7), `alert_sent=false`. Probe F: deterministic error after the appends leaves counts unchanged (136/52/14 → 136/52/14). The rerun appends exactly 68/26/7 (→ 204/78/21) and `POLICY_VALUATION` 278; a third run SKIPs and counts stay unchanged. Harness S6 (transient variant) passes |
| F-2 | Databricks run ended green after a failed step | fixed (still) | Probe B: step 2 rc 1 with on-call "BATCH FAILURE: BANK_20240201_502 at step 2"; summary rc 1 with DL "1 pass / 1 fail of 2 steps". Probe A: insurance rc 1 with on-call alert |
| F-3 | Platform retries double-ran steps | fixed (still) | Every task has `max_retries: 0`. Probe G: `ConnectionError` gives rc 0, `ATTEMPTS=2`, 1 row; `ValueError` gives rc 1, `ATTEMPTS=1`, on-call alert |
| F-4 | Alert-topic env vars not wired into the bundle | fixed (still) | All 3 job clusters set `ALERT_BACKEND`, `ALERT_TOPIC_ONCALL`, `ALERT_TOPIC_DL`, `ALERT_TOPIC_ARN` and `AWS_REGION` from bundle variables |
| F-5 | 4 banking outputs had no parity coverage | fixed (still) | `CAPITAL_ADEQUACY` 1/1, `RISK_SUMMARY` 12/12, `RISK_MIGRATION` 195/195, `RUNNING_BALANCES` 610/610, in both the harness and my independent derivation |
| **F-6** | `batch_summary` passed when a step task died without a control row | **fixed** | See below |

### F-6 verification

**The code** (`migration/workflows/task_entry.py`):
- Lines 32–47:
  - `seen` is the set of every `STEP_NUM` with a row in this `BATCH_ID`, including SKIPPED rows.
  - `lost = [] if f else [n for n in steps if n not in seen]`.
  - When `lost` is non-empty, the subject gains `; k step(s) did not report`, severity becomes ERROR and the return value is 1.
- Line 88: `main --summary` passes `tuple(t.step for t in wf.tasks)`.
- The guard's SKIPPED path in `runner.run_step` still appends a row, so a rerun whose steps were all skipped is not counted as lost.

**Results.** `probe3.py` drives the real `task_entry.main` with a Delta `ARCHIVE.BATCH_HISTORY` on `/tmp/qa5c/probe/lh` and moto SNS. The queue output includes the severity attribute and the body.

| Probe | Scenario | Result |
|---|---|---|
| C | Steps 1–2 PASS (rc 0, 0). Step 3 raises and its history append dies ("py4j gateway gone"), so no row and no on-call mail. Step 4 never runs | `--summary` **rc 1**. DL gets "Batch BANK_20240131_701: 2 pass / 0 fail of 2 steps; 2 step(s) did not report" with severity **ERROR** and body "Steps 3, 4 have no control row (task crashed or was cancelled)…". Attempt 2 gave rc 0 and "2 pass / 0 fail of 2 steps" (re-confirmed: the old probe C, which omits `steps`, still gives rc 0) |
| C3 | Repair run with the same `run_id`: steps 3 and 4 run for real (rc 0, 0) | Summary rc 0, INFO "4 pass / 0 fail of 4 steps" |
| C4 | New job run 702 for the already-complete 31JAN: all 4 steps SKIPPED, with SKIPPED rows "already PASSED in BANK_20240131_701" | Summary **rc 0**, INFO "0 pass / 0 fail of 0 steps". No false failure |
| C5 | No row at all for the run | rc 1, ERROR "0 pass / 0 fail of 0 steps; 4 step(s) did not report" |
| C6 | Ordinary failure: step 2 FAIL on a missing 01FEB TXN feed | On-call CRITICAL "BATCH FAILURE: BANK_20240201_704 at step 2"; summary rc 1 with "1 pass / 1 fail of 2 steps". The steps Databricks skipped are **not** counted as lost, the same as a SAS abort |
| C7 | First step crashes with no row | rc 1, "…; 4 step(s) did not report" |

**Effect in Databricks.** `batch_summary` is the only leaf task, so when it exits 1 the run ends **Failed** rather than "Succeeded with failures". The job's `on_failure` email and webhook notifications then fire to on-call. That closes the silent false success from attempt 2.

**Subject length.** SNS truncates subjects to 100 characters. The worst case, a 16-digit run id with the suffix, is about 90 characters, so the suffix is not cut off.

**Tests.** The new test `test_task_entry_summary_fails_when_a_step_never_reported` (`migration/tests/test_workflows.py:204`) passes.

## Evidence

### 1. End-to-end

**Harness.** Command:

```
LAKEHOUSE_ROOT=/tmp/qa5c/e2e/lh DATA_ROOT=/tmp/qa5c/e2e/dr ~/venvs/pyspark/bin/python -m migration.scripts.run_phase5 --json /tmp/qa5c/e2e/out.json --report /tmp/qa5c/e2e/report.md
```

Exit 0. All scenarios PASS:

| Scenario | Result |
|---|---|
| S1 | Banking 1–4, insurance 1–2 and reports 1–2 all PASS. Step 3 transient retry, `ATTEMPTS=2`. Alerts: ONCALL "SIU ALERT: 7 high-risk claims on 31JAN2024"; DL "Batch BANK_20240131_20261201T111107: 4 pass / 0 fail of 4 steps"; DEFAULT none. Parity 40 datasets. History rows present |
| S2 | All SKIPPED, no table changed |
| S3 | Missing TXN feed 01FEB: on-call alert and abort |
| S4 | CLI rc 1 with on-call alert |
| S5 | Resume: `[1 SKIPPED, 2 PASS, 3 PASS, 4 PASS]` |
| S6 | Transport down plus failure after the appends: 2 attempts, appended once, `alert_sent=false` |

**Fresh lakehouse via the CLIs** (`/tmp/qa5c/cli`):
- `load_sources --only RAW_BANK,CURATED,STG_BANK,RAW_INS`: 7/7 reachable.
- `python -m migration.workflows daily_banking|daily_insurance|monthly_reports --run-date 2024-01-31`: RC 0 / 0 / 0 (`/tmp/qa5c/cli/rc.txt`).

**Independent diff** (`/tmp/qa5c/diff_all.py`, output `/tmp/qa5c/diff_cli.json`):
- Method: Delta read through Spark only, xlsx through openpyxl, columns matched case-insensitively, multiset row comparison at 8 significant digits, `LOAD_TIMESTAMP`/`SCORE_TIMESTAMP` compared for presence only.
- Result: 39 compared, 31 exact. Row counts are equal for every output:
  - Banking: 466, 32, 18903, 46, 236, 59, 70, 6.
  - Extra banking outputs: 1, 12, 195, 610.
  - Insurance: 68, 26, 7, 279, 9.
  - Profitability: 243, 6, 156.
  - PCI: 10/10/10/2/19/14/14/14/2/47/14/14/14/14/47.
  - Sheets: RWA 59, Delinquency 70, LLP 6, By_Segment 6.
- The 8 flagged items are the same 8 as attempt 2, with the same row-diff counts.
- Keyed tolerance follow-up (`tol.py`, `tol_rwa.py`), with no key-only rows anywhere:

  | Output | Max relative diff | Classification |
  |---|---|---|
  | `RISK_SCORES` | 5.0e-11 | rounding |
  | `MONTHLY_RWA` | 2.2e-16, keyed on `REPORT_MONTH, ACCOUNT_TYPE, CUSTOMER_SEGMENT, RISK_WEIGHT` | rounding |
  | `RISK_SUMMARY` | 2.1e-11 | rounding |
  | `RISK_MIGRATION` | 5.0e-11 | rounding |
  | `SEGMENT_PROFITABILITY` | 3.8e-11 | rounding |
  | `TXN_ANOMALIES` | 5.0e-10 | rounding |
  | `CUSTOMER_PNL.NET_PROFIT` | 3.3e-9 (C0000232) | rounding |
  | `LLP_COVERAGE` / `REG_REPORT[LLP_Coverage]` `NPL_COVERAGE_PCT` | CC 211.319 and MTG 72.147 against golden 0 | **GX-001** (accepted) |

**Independent `RUNNING_BALANCES`** (`/tmp/qa5c/rb_check.py`):
- 610 rows. The IDs equal golden `DAILY_TRANSACTIONS` for this feed, with 0 differences against both the port and the reference.
- Re-derived checks on the other new reference CSVs:

  | Output | Result |
  |---|---|
  | `CAPITAL_ADEQUACY` | TOTAL_RWA 14156900.5835; CET1/Tier 1/Total 353.18/459.14/565.10 %, matching the reference |
  | `RISK_SUMMARY` | 12/12 groups agree |
  | `RISK_MIGRATION` | 195/195 equal: 76 UPGRADE, 113 DOWNGRADE, 6 NEW |

### 2. Orchestration fidelity

The orchestration code is unchanged since `2c7e810`, so the attempt-2 line-by-line comparison still applies. I re-read `BatchJobs/run_daily_banking.sas` lines 12–160 to confirm it:

| Item | SAS | Port |
|---|---|---|
| Batch ID | Built at lines 16 | Prefix + yyyymmdd + `_` + B8601DT (local); `{{job.run_id}}` in Databricks |
| Skip and count | `run_step` skips after an abort or before `restart_from` (lines 45–55) without counting, and `job_count` counts only executed steps | Same |
| Step bracketing | SYSCC save/reset/restore (lines 66–77); `CURR_DT = &run_date` before each `%include` (lines 71–74) | Same |
| Control row | Lines 80–93 | Same columns, plus `ATTEMPTS` |
| `ABORT_ON_ERR=Y` | On-call "BATCH FAILURE: &batch_id at step &step_num" and halt (lines 103–113) | Same |
| Step order | 1→4 (lines 121–131) | Same |
| End of batch | `PROC APPEND` to `ARCHIVE.BATCH_HISTORY` (line 140) and DL summary "Batch &batch_id: &job_pass pass / &job_fail fail of &job_count steps" (lines 144–148) | Same |

- **Insurance** sends no summary in either SAS or the port.
- **In-job alerts.** The SIU and account-exception alerts go to `settings.email_oncall` (`&EMAIL_ONCALL`); probe D re-confirmed this.
- **Documented deviations** in `migration_decisions.md` Phase 5: rerun guard, in-process retries, per-step rows, `ATTEMPTS`, atomic rollback, F-6 summary semantics, and O-2 (alerts are not recalled on rollback). All are justified and match the observed behaviour.

### 3. Failure and alert paths

- **Fresh scratch lakehouse, attempt-2 probes.** `/tmp/qa5c/probe2/lh` ran `probe.py` over moto SNS→SQS and reproduced all attempt-2 results (A, B, D, E, F, G; see the re-verification table).
- **`probe3.py`** (`/tmp/qa5c/probe/lh`) re-ran A: `task_entry` insurance with the 01FEB claims feed missing gives rc 1 and ONCALL CRITICAL "BATCH FAILURE: INS_20240201_706 at step 1"; one FAIL row, 1 attempt.
- **CLI exit codes.** Harness S4 shows the CLI exits 1 on a missing feed; S3 and S5 show the batch abort and the resume.

### 4. Databricks bundle

- `python -m migration.workflows.bundle --check` prints "databricks.yml up to date", rc 0.
- **Graph.** `daily_banking` runs 1→2→3→4, plus `batch_summary` (depends on all 4, `run_if: ALL_DONE`). `daily_insurance` and `monthly_reports` are linear chains. Every task has `max_retries: 0`.
- **Notifications.** `email_notifications.on_failure` goes to `${var.email_oncall}`, plus an SNS webhook destination.
- **Schedules** (America/New_York, `max_concurrent_runs: 1`): `0 45 5 * * ?`, `0 0 7 * * ?`, `0 0 9 2 * ?`.
- **`task_entry`** calls the same `run_step` as the local runner (guard, retries, rollback, one row per step). The summary uses the latest row per step and now also detects missing steps (F-6).

### 5. Final parity report

- `diff` of `migration/docs/final_parity_report.md` against my harness output `/tmp/qa5c/e2e/report.md`, with timestamps stripped, is empty.
- The report has 40/40 match rows, each with its expected source (SAS golden, SAS export golden, or independent reference labelled not SAS) and its exception (GX-001, GX-002, EX-002, or presence-only timestamps).
- Every row count equals my CLI run (criterion 1).

### 6. Tests and regressions

| Check | Result |
|---|---|
| `python -m pytest -q migration/tests -rs` (seeded `/tmp/qa5c/pt`) | 145 passed, 1 skipped in 226 s. The skip is `test_jobs_phase3.py:109` (needs `PHASE3_GOLDEN=1`); it is the Phase 3 harness, run below |
| `run_phase3` (`/tmp/qa5c/p3`) | exit 0, 28 PASS / 0 FAIL |
| `run_phase4` (`/tmp/qa5c/p4`) | exit 0, 8 PASS / 0 FAIL |
| `git diff origin/main --stat -- Programs Macro BatchJobs Formats Config` | empty |
| `/data/sas/golden` SHA-256 | 57/57 unchanged; identical to the attempt-2 baseline |
| Files newer than the start marker in `/data/sas/lakehouse` or `/data/sas/reports` | 0 |

## Discrepancy triage

| ID | Discrepancy | Classification | Blocking |
|---|---|---|---|
| F-6 | Summary passed when a step never reported | port bug, **fixed and verified** | no |
| GX-001 | `NPL_COVERAGE_PCT` is 0 in golden; the port follows SAS 9.4 (checked by hand: 10979.84/5195.86·100 = 211.319) | OpenSAS defect, accepted exception | no |
| GX-002 | Delinquency bucket order | OpenSAS defect, accepted exception | no |
| EX-002 | `%export_xlsx` FILE=/SHEET= handling | estate defect, accepted exception | no |
| EX-003 | `CUSTOMER_ID` dropped by `PROC APPEND FORCE` | estate defect, accepted exception | no |
| O-1 | Float differences of ≤3.3e-9 relative against expected CSVs printed at about 10 significant digits | precision of the expected-file format | no |
| O-2 | An in-job alert sent during an attempt that is later rolled back is not recalled, so a retry re-sends it | documented in `migration_decisions.md`; a SAS rerun also re-sends | no |
| O-3 | `task_entry.summary(..., steps=())` defaults to an empty tuple, which turns the missing-step check off for any caller that omits `steps`. The only caller (`main`, line 88) passes it, and probe C via `main` proves the check is wired | hardening suggestion: make `steps` required | no |
| O-4 | With the default `run_date=""`, each Databricks task resolves its own `date.today()` in PROD. A repair run on a later calendar day therefore processes the later date under a different `BATCH_ID` unless the operator overrides `run_date` | mirrors SAS: `CURR_DT = today()` per session in `Config/autoexec.sas:89`, and a SAS restart also needs an explicit `run_date`. It is loud, not silent: the summary then reports missing steps and exits 1, or the feed is missing. Suggest documenting "repair with `run_date` set" in the runbook | no |

Every mismatch is either fixed (F-6) or a justified, documented exception or observation (GX-001, GX-002, EX-002, EX-003, O-1..O-4). There are no open blocking issues.

## Scratch artefacts

`/tmp/qa5c/` contains:
- `e2e/`: harness JSON, report and log.
- `cli/`: fresh lakehouse, CLI logs and `rc.txt`.
- Parity scripts and output: `diff_all.py`, `diff_cli.json`; `tol.py`, `tol.json`; `tol_rwa.py`, `tol_rwa.json`; `rb_check.py`, `rb.out`.
- Failure-path probes:
  - `probe.py` with `probe2/probe.log`.
  - `probe3.py` with `probe/probe3.log`.
- Test and harness runs: `pt/` (pytest), `p3/`, `p4/`.
- Baselines: `golden_before.sha`, `start_marker`.

SIGN-OFF: YES
