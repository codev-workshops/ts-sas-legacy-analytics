"""Record the SAS harness's export files as golden: /data/sas/reports/output/*.csv
(the container's %export_xlsx shim writes <file>_<sheet>.csv) -> /data/sas/golden/exports/.

    python -m migration.scripts.golden_exports
"""
from __future__ import annotations

import csv
import hashlib
import json
import shutil
from pathlib import Path

SRC, DST = Path("/data/sas/reports/output"), Path("/data/sas/golden/exports")


def main() -> int:
    DST.mkdir(parents=True, exist_ok=True)
    files = {}
    for f in sorted(SRC.glob("*.csv")):
        shutil.copy2(f, DST / f.name)
        with open(f, newline="") as fh:
            n = sum(1 for _ in csv.reader(fh)) - 1
        files[f.name] = {"rows": n, "sha256": hashlib.sha256(f.read_bytes()).hexdigest()}
    if not files:
        raise SystemExit(f"no export files in {SRC}; run the banking harness first")
    (DST / "manifest.json").write_text(json.dumps(
        {"generated_by": "SAS harness (docker run-banking), %export_xlsx container shim -> CSV per sheet",
         "source": str(SRC), "files": files}, indent=2))
    print(json.dumps(files, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
