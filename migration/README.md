# PySpark migration of the SAS estate

Target layout (the SAS directory each one replaces is in brackets):

| Directory | Contents |
|---|---|
| `config/` | settings and Spark session setup (`Config/autoexec*.sas`) |
| `lookups/` | Delta seed tables for the formats (`Formats/*.sas`) |
| `utils/` | Python helpers (`Macro/`) |
| `jobs/` | PySpark jobs (`Programs/`) |
| `workflows/` | orchestration (`BatchJobs/`) |
| `tests/` | pytest suites, plus the golden regression spec in `tests/golden_spec/` |
| `docs/` | per-phase validation reports, migration decisions |
| `scripts/` | environment setup, warehouse stand-ins, golden baseline |

It lives under `migration/` rather than at the repo root because a root-level
`config/` would collide with `Config/` on case-insensitive filesystems.

## Runtime

- Local Spark 3.5.3 with Delta Lake 3.2.1 (`pyspark`, `delta-spark`)
- JDBC drivers: `ojdbc11` (Oracle), `terajdbc` (Teradata), `postgresql`
- Warehouse stand-ins (`scripts/warehouse-compose.yml`): Oracle Free 23ai for
  `ORA_DW`, and Postgres 16 for `TERA_DW`, since Teradata has no engine that runs locally

```bash
./migration/scripts/setup_env.sh          # venv + JDBC jars + warehouse containers
```

## Golden data

`docker compose -f docker/compose.yml run --rm -v /data/sas:/data/sas sas`
regenerates the SAS golden outputs into `/data/sas/golden`.
`scripts/golden_baseline.py` records every dataset's columns, types, row count,
null counts and an order-independent SHA-256 in `tests/golden_spec/`.
