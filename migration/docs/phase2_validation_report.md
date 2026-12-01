# Phase 2 validation report (independent re-run, attempt 8)

- Branch: `devin/1796103275-pyspark-phase2`, HEAD `a999ecb54813db2ad0cfd18a81eb2a8871b30743` ("keep fractional seconds for timestamp VAR in transpose").
- Scope:
  - Code: `migration/utils/macros.py`, `migration/utils/alerting.py`, and `migration/utils/formats.py` (`best`/`best_str`).
  - Docs: `migration/docs/migration_decisions.md`.
  - Tests: `migration/tests/test_macros.py`, `migration/tests/test_alerting.py`.
- Reference engines:
  - OpenSAS (the docker `sas` service).
  - SAS 9.4 documentation, used where OpenSAS is known to be wrong or is silent:
    - Procedures Guide, TRANSPOSE chapter (`/tmp/p2v3/proc94_transpose.txt`).
    - Data Set Options, DATA Step Statements, and Formats and Informats references (`/tmp/p2v8/*.txt`).
  - `Macro/transpose.sas` and `Macro/parmv.sas` for the macro contracts.
- Scratch: `/tmp/p2v8`.
  - The fixtures and checks from attempts 1–7 were copied in and re-pointed to `/tmp/p2v8`. They live in `sas/`, `sas7/`, `best/`, `py/` and `py7/`.
  - **Every OpenSAS fixture was re-run in this attempt.** The output is freshly written to `out/`, `out7/` and `best/sas_best.csv`.
  - New in this attempt: `sas8/ts8.sas` (OpenSAS) and `py8/check_ts8.py` (port).
- The only file changed outside `/tmp` is this report. Nothing was committed, pushed or stopped.

## Result per criterion

| # | Criterion | Result | Evidence |
|---|-----------|--------|----------|
| 1 | Re-running the probe into a scratch golden dir gives byte-identical CSVs | PASS | 13/13 `macros__*.csv` match; the hashes of all 25 golden files are unchanged (C1) |
| 2 | Each ported util matches SAS behaviour (pytest plus independent checks) | PASS | pytest: **87 passed**. The attempt-8 fix matches OpenSAS on 12/12 timestamp values and on Delta and JDBC sources. All earlier checks still hold; the remaining misses are known, documented divergences (C2) |
| 3 | `kill` safety; the SAVE divergence claim is true | PASS | 30/30 checks. OpenSAS SAVE prints UNSUPPORTED, exits with rc 2 and deletes nothing; KILL deletes everything (C3) |
| 4 | Alerting: routing, loud failures, LOCAL default, `%sendmail` call sites | PASS | 14/14 moto checks; all 5 call sites use only to/subject/body (C4) |
| 5 | Decisions doc: every `Macro/*.sas`, do-not-port list not ported, platform topics | PASS | 92/92 macros; 18/18 do-not-port items; 5/5 topics (C5) |
| 6 | No Phase 0/1 regressions; estate SAS files unchanged vs `origin/main` | PASS | Phase 0/1 suites: 40 passed. 0 estate files differ (C6) |

## C1: Probe reproducibility (PASS)

```
mkdir -p /tmp/p2v8/sasdata/{golden,logs}; chmod -R 777 /tmp/p2v8/sasdata
docker compose -f docker/compose.yml run --rm -v $PWD/docker/sas/export_macro_probe.sas:/tmp/probe.sas:ro \
  -v /tmp/p2v8/sasdata:/data/sas sas sas -autoexec /opt/sas/custom/Config/autoexec_local.sas \
  -sysin /tmp/probe.sas -log /data/sas/logs/probe.log
```

- The 13 scratch CSVs were freshly written at 07:27:08, the time of the run.
- `cmp` against `/data/sas/golden` reports all 13 files SAME: best, columns, counts, dups, dups_means, dups_sql, isnum, kill, transpose_all, transpose_badid, transpose_by, transpose_id and transpose_numid.
- The run exits with rc 2. The log has exactly one ERROR, WARNING or UNSUPPORTED line: `UNSUPPORTED: PROC DATASETS: sub-statement save is not supported`. That is the declared divergence.
- The 25 `/data/sas/golden` files were hashed before validation (`/tmp/p2v8/golden_before.sha`). Those hashes are identical to the attempt-7 snapshot, and `sha256sum -c` at the end reports no change.

## C2: Utility behaviour (PASS)

`~/venvs/pyspark/bin/python -m pytest -q migration/tests` gives **87 passed** (73 s, rc 0). That count includes the new `test_transpose_timestamp_keeps_fractional_seconds`.

### `%parmv` cannot run on OpenSAS (confirmed again)

- `sas/parmv.sas` is a minimal `%if (&_val = 0 1)`. It exits with rc 1: `ERROR: %EVAL: invalid operator or operand in '(0 1 = 0 1)'`.
- `sas/parmv_real.sas` runs `%include` on the image's `Macro/parmv.sas`, then `%parmv(FLAG,_req=1,_val=0 1)`. It fails the same way, also with rc 1.
- The image file is byte-identical to the repo's `Macro/parmv.sas` (`cmp`). The rejected line is `Macro/parmv.sas:220`.
- This is why the probe runs the macros' underlying SAS steps instead of the macros themselves.

### Attempt-8 fix: timestamp VAR keeps fractional seconds (PASS)

- The fix, at `macros.py:262`, is `c.cast("double") + F.lit(float(_SAS_EPOCH_OFFSET))`. `_SAS_EPOCH_OFFSET` is 315619200 (`macros.py:188`).
- OpenSAS reference: `sas8/ts8.sas` reads the datetimes with `datetime26.`, runs `proc transpose; by g; var t`, and prints each COLn with `22.6` (the `TR8` lines in `sas8/ts8.log`).
- Port check: `py8/check_ts8.py`, which passes **19/19**.

| Input `t` | OpenSAS PROC TRANSPOSE value | Port | Value before the fix |
|-----------|------------------------------|------|----------------------|
| 31JAN2024:10:20:30.123456 | 2022315630.123456 | 2022315630.123456 | 2022315630.0 |
| 01JAN1970:00:00:00.000001 | 315619200.000001 | 315619200.000001 | 315619200.0 |
| 31DEC1969:23:59:59.000001 | 315619199.000001 | 315619199.000001 | 315619200.0 |
| 31DEC1959:23:59:59.5 | -0.5 | -0.5 | 0.0 |
| 01JAN1600:00:00:00.25 | -11360476799.75 | -11360476799.75 | -11360476799.0 |
| 31DEC2999:23:59:59.999999 | 32819299200 (double precision limit) | 32819299200.0 | 32819299199.0 |
| 15MAR1955:23:59:59.25 | -151372800.75 | -151372800.75 | -151372800.0 |
| 01JAN1960:00:00:00.75 | 0.75 | 0.75 | 1.0 |
| 29FEB2000:12:00:00.1 | 1267444800.1 | 1267444800.1 | 1267444800.0 |
| Uneven BY group B, COL4–COL6 | `.` | null | |

- All 9 non-missing values agree with OpenSAS to within 5e-7 s. They also agree with an independent Python reference, `(t - datetime(1960,1,1)).total_seconds()`.
- **All-numeric VAR list:** with `var="t x"` and a null row, the output stays double, giving `2022315630.5` and null. The default VAR list includes the timestamp column.
- **Delta round trip:** writing to Delta, reading back and transposing gives the same output as transposing in memory.
- **JDBC sources:** fractional TIMESTAMPs were read through read-only subqueries on ORA_DW (Oracle `to_timestamp(... FF6)`) and TERA_DW (Postgres `timestamp '...'`). Both give `[2022315630.123456, -151372800.75]`.
- **Session time zone:** with the session time zone set to America/New_York, the port gives `2022315630.5`, the wall-clock value. `config/spark.py` pins UTC anyway.
- **Attempt-7 fixture:** `py7/check_dt.py` now matches on the numeric `t` row that was D1 in attempt 7: `[2022315630.5, 0, -151372800.75, None, 315619199.999]`.
  - The one remaining miss in that script is the mixed-list DATETIME text, which is non-blocking (N2).
  - The script scores 11/12.

### Regression checks from attempts 1–7 (all re-run against fresh OpenSAS output)

| Area | Result | Method |
|------|--------|--------|
| BESTw. `best_str` against OpenSAS `put(x, bestW.)` on 628 values (`best/cmp.py`) | W=6, 8, 10, 12, 16: 627/628 each | The only miss is the subnormal `5e-324`, which raises (loud). W=20 gives 581/628 and W=32 gives 594/628; no caller uses those widths (N6) |
| Spark `best()` column (`best/spark_best.py`) | OK | int, long and float give `5 7 2.5`; `-0.0` gives `0`; `1e-310` gives `1E-310` |
| Transpose numeric ID names and values (`best/tr_best.py`) | 621/621 names; 0 misplaced values | 3/3 BEST12. collisions raise `ParmError`. Mixed VAR: 120/120 numerics match; a missing value gives `.` |
| COL= renames and collisions (`py7/check_col8.py`, `py/check_col6.py`, `py/check_col.py`) | 13/13, 13/13, 5/5 | No duplicate output names. A swap is applied simultaneously (N1) |
| Date VAR and default VAR (`py/check_datevar.py`, `py7/check_dt.py`) | 2/2; date rows match | Dates `23406 0 -1753 . 14669`; DATE9. text matches. boolean, binary, array, map, struct and timestamp_ntz VAR raise `ParmError` |
| Mixed VAR with a missing numeric (`py/check_mix.py`) | 5/5 | |
| COPY rows and column order, P/N/D, 32-character names, `get_dups` key case (`py/check_tr4.py`) | 16/16 | Example 6 shape, with Output 73.10 column order |
| `transpose` names and types (`py/check_tr.py`) | 12/15 | See the note below this table |
| `get_dups`, `is_num`, `hash_lookup` (`py/check_misc.py`) | 11/11 | **get_dups:** SQL and MEANS bodies vs OpenSAS, with null and mixed-case keys. **is_num:** 41 edge strings × 6 flags vs the macro body, including `+1`, `1.`, `.5`, `1e-3`, blank, `nan`, ±1e20, 1e400 and 33-character strings. **hash_lookup:** first-wins, `duplicate:'R'`, `multidata` and `where=` vs an OpenSAS hash object |
| `nobs` / `empty` (`py/check_nobs.py`) | 18/18 | Delta RAW_BANK/RAW_INS, JDBC ORA_DW/TERA_DW, WHERE subsets, WORK views; a missing table raises `ParmError` |
| `parmv` / `seplist` / `squote` (`py/check_parmv.py`) | 27/27 | Derived from `Macro/parmv.sas`, `seplist.sas` and `squote.sas` |

The 3 misses in `py/check_tr.py` (C9, C9n and C9d) are known OpenSAS divergences, re-confirmed here:
- OpenSAS writes the names `v2_5` and `_2_5`.
- The port writes `v2D5` and `_2D5`, following SAS 9.4 (`proc94_transpose.txt:532-548`): "if the name appears to be a numeric constant … +, -, and . are changed to P, N, and D".

### Non-blocking notes

None of these is silent wrong output under the estate's use of the utilities; most are carried over from attempt 7.

- **N1 (carried over).** The port applies COL= swaps and rotations simultaneously. OpenSAS refuses them: it warns "already exists" and renames nothing. The decisions doc says "a swap works" but does not list this as an OpenSAS divergence.
- **N2 (carried over).** DATETIME text in a mixed VAR list and in ID names drops fractional seconds, while OpenSAS `put(t, datetime18.)` rounds them.
  - Examples: `31JAN2024:10:20:30` for `…:30.5` (OpenSAS `…:31`), and `31DEC1969:23:59:59` for `…:59.999`.
  - Spark has no SAS format attribute. In SAS an unformatted datetime would transpose as a number, so the text form is a documented design choice, not a port of a SAS rule.
  - The label "DATETIME18." in the docstring and the decisions doc is still inaccurate: SAS 9.4 `DATETIME18.` writes a two-digit year.
  - Fix together: round the seconds, and relabel the format (for example "DATETIME20. trimmed").
- **N3 (new, platform/Phase 1).** Writing a Delta table that holds a timestamp before 1900 fails loudly with `SparkUpgradeException [INCONSISTENT_BEHAVIOR_CROSS_VERSION.WRITE_ANCIENT_DATETIME]`, because Parquet INT96 is in use.
  - Example: `1600-01-01 00:00:00.25` in `py8/check_ts8.py`.
  - This is not in `transpose`. It is the Spark/Delta session config. It is loud, and no lakehouse table has timestamp columns today.
  - Consider setting `spark.sql.parquet.int96RebaseModeInWrite=CORRECTED` or `outputTimestampType=TIMESTAMP_MICROS` in `config/spark.py`.
- **N4 (carried over).** A BY or COPY column whose name contains `.` raises `AnalysisException` (loud).
- **N5 (carried over).** The default VAR list silently leaves out `timestamp_ntz` and boolean columns. An explicit VAR of those types raises.
- **N6 (carried over).** `get_dups(proc="MEANS")` does not sum Date and Timestamp columns. The column is absent, so later references fail loudly.
- **N7 (carried over).**
  - `best_str` at W ≥ 17 differs from OpenSAS; no caller uses W > 12.
  - `best_str(5e-324)` raises.
- **N8 (carried over).** The `best()` UDF needs the `migration` package importable on executors; Phase 5 must ship it.
- **N9 (carried over).**
  - SAS upper-cases COL= names (`%transpose` validates them with `_case=U`); the port keeps the caller's spelling.
  - With PREFIX=, a numeric-constant ID gives `v2D5`.
  - A missing character value in a mixed list keeps null or `""`.
  - `send_alert` truncates the subject to 100 characters.
  - The `%transpose` options LET=, IDLABEL=, WHERE=, FORMAT=, LBL= and NOTSORTED= raise `TypeError`. No estate program uses them.

## C3: `kill` safety (PASS)

`py/check_kill.py` passes 30/30 on a scratch lakehouse plus the live JDBC settings:
- `delete=`, `save=` (case-insensitive) and `data=` remove only the named members. Non-Delta directories are untouched.
- Killing the parent library STAGING leaves the nested STG_BANK and ARCHIVE untouched.
- RAW, RAW_BANK, ORA_DW and TERA_DW are no-ops that log "Library X is readonly". The JDBC counts stay at 487 and 45.
- Conflicting parameters and an unknown library raise errors.
- `kill` (`macros.py:156-181`) did not change in attempt 8 (`git diff 8354933 HEAD` touches only line 262 and one test).

OpenSAS, re-run in this attempt:
- `sas/save.sas` runs `proc datasets lib=work nolist; save a;`.
  - It prints `UNSUPPORTED: PROC DATASETS: sub-statement save is not supported` and exits with **rc 2**.
  - It leaves `SAVECHK ea=1 eb=1 ec=1`, so nothing was deleted.
  - This matches the decisions doc wording (`migration_decisions.md:75`). The port follows SAS 9.4, where SAVE deletes every other member.
- `sas/kill.sas` runs `kill`, exits with rc 0 and leaves `KILLCHK ea=0 eb=0`, so everything was deleted.

## C4: Alerting (PASS)

`alerting.py` and `test_alerting.py` are unchanged since `a312329`. `py/check_alert.py` passes 14/14 under moto `mock_aws`:
- In LOCAL, the default is the log backend and no boto call is made. CRITICAL is logged at ERROR.
- In PROD, the default is SNS, with ONCALL and DL on separate topics: 2 and 1 messages, no cross-routing, subject and body preserved.
- Each of these raises `AlertError`: a missing DL topic, an unknown recipient with no default topic, and a publish error (`NotFound`).
- `ALERT_BACKEND=log` overrides PROD. A bad backend, a bad severity or an empty `to` raises `ValueError`.

`%sendmail` call sites (fresh grep of `BatchJobs` and `Programs`). Each passes only `to=`, `subject=` and `body=`, which map to `send_alert(settings, to, subject, body)`:
- `BatchJobs/run_daily_insurance.sas:96`
- `BatchJobs/run_daily_banking.sas:106`
- `BatchJobs/run_daily_banking.sas:146`
- `Programs/Insurance/claims_processing.sas:209`
- `Programs/Banking/load_customer_accounts.sas:175`

## C5: Decisions document (PASS)

`py/check_doc.py`, re-run:
- The inventory has 92 names and `Macro/*.sas` has 92 files: none missing, extra, duplicated or without a decision.
- All 18 do-not-port items have the decision "Not ported", and none is defined under `migration/**/*.py`:
  - lock, logparse, log2pdf, dump_mvars, symget
  - stp_batch_submit, stp_seplist, stp_session, batch_submit
  - dirlist, create_directory, delete_file, queryActiveDirectory, useridToEmail
  - export_spss, export_stata, export_saphari, export_rldx
- Each of these has a replacement in the inventory and a platform-redesign row.
- Locking, ODS, macro variables, stored processes and OS utilities are all COVERED.
- The SAVE wording ("UNSUPPORTED … rc 2") is correct.
- `migration_decisions.md:76` still describes timestamp VAR as "seconds since 01JAN1960", which is now accurate including the fraction.
- The swap divergence (N1) and the DATETIME18. label (N2) remain non-blocking doc nits.

## C6: Regression and estate immutability (PASS)

- `pytest` on `test_formats.py test_settings.py test_sources.py` (Phase 0/1) gives **40 passed**. That includes the Phase 1 format-probe tests, so the numeric format fallback through `best()` still works.
- `git diff --name-only origin/main HEAD -- Programs Macro BatchJobs Formats Config` lists **0 files**, checked after a fresh `git fetch`. The same diff against the working tree also lists 0.
- The non-`migration/` changes on the branch are:
  - `Data/` seed CSVs and the generator.
  - The `docker/sas` probes and `docker/shims`.
  - `docker/README.md`.
- `git status --porcelain` shows only this report.

## Discrepancies

None blocking. Attempt-7 blocker D1 (timestamp VAR losing fractional seconds) is fixed and verified against OpenSAS, a Python reference, Delta, and Oracle and Postgres JDBC sources. The non-blocking notes N1–N9 above are recommended follow-ups.

SIGN-OFF: YES
