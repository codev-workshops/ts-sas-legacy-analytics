# Phase 1 — Foundation: config, connections, formats

## Config/autoexec.sas → `config/`

| SAS | PySpark |
|---|---|
| `%let CURR_DT/CURR_YM/PREV_YM/FY_START` | `Settings.curr_dt / curr_ym / prev_ym / fy_start`. `LOCAL` pins the business date to 31JAN2024 and sets `PREV_YM = CURR_YM`, as autoexec_local.sas does. `PROD` uses `today()`, or `BUSINESS_DATE` if set |
| `EMAIL_DL`, `EMAIL_ONCALL`, `MAX_OBS_WARN`, `ABORT_ON_ERR`, `LOG_PATH`/`REPORT_PATH`/`ARCHIVE_PATH` | `Settings` fields and properties |
| BASE `libname X "/data/sas/..."` | `Library` → Delta table at `$LAKEHOUSE_ROOT/<path>/<member>`. With `UC_CATALOG` set it is the Unity Catalog table `<catalog>.<libref>.<member>` instead |
| `access=readonly` | `write_table` raises `PermissionError` (only the seed loader passes `allow_read_only=True`) |
| `libname ORA_DW oracle path=FINPROD schema=DW_BANKING readbuff=5000 insertbuff=2000` | `spark.read.format("jdbc")`, `oracle.jdbc.OracleDriver`, `fetchsize=5000`, `batchsize=2000`; credentials from `ORA_UID`/`ORA_PWD` |
| `libname TERA_DW teradata server=tdprod database=ANALYTICS` | `com.teradata.jdbc.TeraDriver`, `jdbc:teradata://tdprod.internal.corp/DATABASE=ANALYTICS`; credentials from `TERA_UID`/`TERA_PWD`. `LOCAL` uses the Postgres stand-in |
| `options compress=yes validvarname=v7` | Delta/zstd; `spark.sql.caseSensitive=false` |
| `options mprint mlogic symbolgen`, `sasautos=` | not applicable (Python imports and logging) |
| `%sysfunc(exist(LIB.MEM))` | `sources.table_exists` |

Oracle writes (seed loading only) pre-create the table with `BINARY_DOUBLE` columns, because Spark's Oracle dialect would otherwise map `DoubleType` to `NUMBER(19,4)`. Reads set `oracle.jdbc.mapDateToTimestamp=false`, so SAS dates come back as `DateType`.

## Formats → `lookups/` + `utils/formats.py`

- `lookups/parse_formats.py` parses the `VALUE` statements into rows shaped like `PROC FORMAT CNTLOUT=` (`FMTNAME TYPE START END SEXCL EEXCL HLO LABEL`) and writes `lookups/sas_formats.csv` (14 formats, 129 rows).
- `lookups/build_lookups.py` publishes them as the Delta tables `BANKING.FORMATS` and `INSURANCE.FORMATS`.
- `FormatCatalog.column(col, fmt)` builds a `when()` chain for any format. `FormatCatalog.apply(..., how="join")` broadcast-joins a character format's lookup table instead.
- SAS rules it reproduces:
  - trailing blanks are ignored and matching is case-sensitive
  - `OTHER` also catches missing values; `LOW` does not
  - `<` in a range excludes that endpoint
  - a value that matches nothing shows as itself, or as `BEST.` for numerics
- `dollar()`, `w_d()`, `date9()` replace the standard formats used in exception messages. They round the binary value half away from zero, as SAS does (0.015 → 0.01, 2.5 → 3).
- `from_sas_date()` / `to_sas_date()` convert to and from SAS day numbers. The golden CSVs store dates as days since 01JAN1960.

### Format reference

There are no formatted columns in the golden datasets: PROC EXPORT writes the raw codes. So `docker/sas/export_format_probe.sas` has OpenSAS `put()` 357 vectors and writes `golden/formats__probe.csv`. The vectors are every code, its lowercase variant, an unknown value, missing, every range endpoint ±0.5, and the standard formats. `tests/test_formats.py` compares every vector.

**Known divergence, where we follow SAS 9.4:** OpenSAS shows a numeric value that matches no range (and has no `OTHER`) rounded to an integer. SAS 9.4 uses `BEST.` (`29.5`). Only fractional `DELQBKT` inputs hit this (9 vectors), and `DAYS_PAST_DUE` is integral in every source.

## Sources

`scripts/load_sources.py` lands the seed data, then reads every table back through `read_table`:
- `ORA_DW` (6 tables) → Oracle Free
- `TERA_DW.FRAUD_INDICATORS` → Postgres
- `RAW_BANK`, `RAW_INS` and the `CURATED.DAILY_TRANSACTIONS` history → Delta

`tests/test_sources.py` checks reachability, the SAS types (character → string, numeric → double, `DATE9.` → date) and value equality with the seed CSVs.

`ORA_DW.COST_OF_FUNDS` and `TERA_DW.ACTUARIAL_TABLES` appear only in program header comments. No program reads them and there is no seed data for them.

## Regression spec update (Phase 0 tester finding D1)

`golden_baseline.py` now leaves run-time columns (`LOAD_TIMESTAMP`, `SCORE_TIMESTAMP`) out of the sha256. It records them under `volatile_columns` instead.

## How to run

```bash
docker compose -f migration/scripts/warehouse-compose.yml up -d
~/venvs/pyspark/bin/python migration/scripts/load_sources.py
~/venvs/pyspark/bin/python migration/lookups/build_lookups.py
~/venvs/pyspark/bin/python -m pytest -q migration/tests
```
