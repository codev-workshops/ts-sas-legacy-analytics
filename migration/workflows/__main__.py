"""Local runner: python -m migration.workflows <workflow> [--run-date 2024-01-31] [--restart-from N] [--force]

Exit status 0 when every step passed or was skipped, 1 otherwise (the scheduler's failure signal)."""
from __future__ import annotations

import argparse
import json
import logging
import sys

from migration.config.settings import load_settings
from migration.workflows.tasks import WORKFLOWS


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="python -m migration.workflows")
    ap.add_argument("workflow", choices=sorted(WORKFLOWS))
    ap.add_argument("--run-date", help="YYYY-MM-DD or DDMONYYYY (default: BUSINESS_DATE / settings)")
    ap.add_argument("--restart-from", type=int)
    ap.add_argument("--force", action="store_true", help="rerun steps that already passed for this run date")
    ap.add_argument("--json", help="write the batch result here")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    from migration.config.spark import get_spark
    from migration.workflows.runner import run_batch
    settings = load_settings(business_date=a.run_date)
    spark = get_spark(settings, a.workflow)
    res = run_batch(WORKFLOWS[a.workflow], spark, settings, restart_from=a.restart_from, force=a.force)
    out = {"workflow": res.workflow, "batch_id": res.batch_id, "run_date": str(res.run_date), "ok": res.ok,
           "aborted": res.aborted, "steps": [{**s.row(res.batch_id), "stats": s.stats} for s in res.steps]}
    print(json.dumps(out, default=str))
    if a.json:
        with open(a.json, "w") as f:
            json.dump(out, f, indent=2, default=str)
    return 0 if res.ok else 1


if __name__ == "__main__":
    sys.exit(main())
