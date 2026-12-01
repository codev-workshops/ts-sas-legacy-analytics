"""%export_xlsx replacement: PROC EXPORT DBMS=XLSX SHEET= via openpyxl on the driver.

Values are written unformatted (numbers stay numbers, SAS dates become Excel dates, missing
becomes an empty cell); the SAS display format of a column becomes the cell number format.
Writing a sheet into an existing workbook replaces that sheet in place and keeps the others,
so three calls with the same FILE= and different SHEET= build one three-sheet workbook.
Sheet names match case-insensitively, as in Excel. Character values are always stored as text
(never formulas or error cells); NaN/inf become empty cells (SAS missing); booleans become 1/0
(SAS has no boolean type); text over Excel's 32,767-character cell limit raises instead of
being cut.
"""
from __future__ import annotations

import math
import os
import re
from pathlib import Path

from openpyxl import Workbook, load_workbook

_NUM = re.compile(r"(DOLLAR|COMMA|PERCENT)?(\d+)\.(\d*)")


def excel_number_format(sas_format: str | None) -> str | None:
    """SAS display format (dollar20.2, comma12., percent8.4, 8.2, date9.) -> Excel number format."""
    if not sas_format:
        return None
    f = sas_format.strip().upper()
    if f.startswith("DATETIME"):
        return "ddmmmyyyy hh:mm:ss"
    if f.startswith(("DATE", "YYMMDD")):
        return "ddmmmyyyy" if f.startswith("DATE") else "yyyy-mm-dd"
    m = _NUM.fullmatch(f)
    if not m:
        return None
    d = int(m.group(3) or 0)
    dec = "." + "0" * d if d else ""
    return {"DOLLAR": f'"$"#,##0{dec}', "COMMA": f"#,##0{dec}", "PERCENT": f"0{dec}%", None: f"0{dec}"}[m.group(1)]


_MAX_CELL = 32767


def _cell(v):
    if type(v).__module__ == "numpy":
        import numpy as np
        if isinstance(v, np.datetime64):                           # .item() gives int ns for [ns]
            import pandas as pd
            v = None if np.isnat(v) else pd.Timestamp(v).to_pydatetime()
        else:
            v = v.item()
    if type(v).__name__ in ("Timestamp", "NaTType") and type(v).__module__.startswith("pandas"):
        v = None if v != v else v.to_pydatetime()
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, str) and len(v) > _MAX_CELL:
        raise ValueError(f"text of {len(v)} characters exceeds the Excel cell limit of {_MAX_CELL}")
    return v


def _rows(data) -> tuple[list[str], list[list]]:
    if hasattr(data, "collect"):                                   # Spark DataFrame
        cols, raw = list(data.columns), data.collect()
    else:                                                          # pandas DataFrame
        cols, raw = [str(c) for c in data.columns], data.itertuples(index=False)
    return [_cell(c) for c in cols], [[_cell(v) for v in r] for r in raw]


def export_xlsx(data, path: str | Path, sheet: str, replace: bool = True,
                formats: dict[str, str] | None = None) -> int:
    """Write `data` to `sheet` of the workbook at `path`; returns the row count."""
    if (not sheet or len(sheet) > 31 or re.search(r"[\[\]:*?/\\]", sheet) or sheet[0] == "'"
            or sheet[-1] == "'" or sheet.casefold() == "history"):
        raise ValueError(f"invalid Excel sheet name {sheet!r}")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    cols, rows = _rows(data)
    if path.exists():
        wb = load_workbook(path)
        # Excel (and PROC EXPORT SHEET=) treat sheet names case-insensitively
        same = [n for n in wb.sheetnames if n.casefold() == sheet.casefold()]
        if same:
            if not replace:
                raise FileExistsError(f"sheet {same[0]!r} already exists in {path}; specify replace")
            idx = wb.sheetnames.index(same[0])
            del wb[same[0]]
            ws = wb.create_sheet(sheet, idx)
        else:
            ws = wb.create_sheet(sheet)
        if ws.title != sheet:
            raise ValueError(f"openpyxl renamed sheet {sheet!r} to {ws.title!r}")
    else:
        wb = Workbook()
        ws = wb.active
        ws.title = sheet
    # PROC EXPORT writes character values as text: stop openpyxl turning '=...' into formulas
    # and '#N/A'-style strings into error cells
    for i, r in enumerate([cols, *rows], 1):
        ws.append(r)
        for j, v in enumerate(r, 1):
            if isinstance(v, str):
                ws.cell(i, j).data_type = "s"
    fmts = {c.upper(): excel_number_format(f) for c, f in (formats or {}).items()}
    for j, c in enumerate(cols, 1):
        nf = fmts.get(c.upper())
        if nf:
            for i in range(2, len(rows) + 2):
                ws.cell(i, j).number_format = nf
    tmp = path.with_name(f".{path.name}.tmp")
    wb.save(tmp)
    os.replace(tmp, path)
    return len(rows)


def read_xlsx(path: str | Path, sheet: str) -> tuple[list[str], list[list]]:
    ws = load_workbook(path, data_only=True)[sheet]
    vals = [list(r) for r in ws.iter_rows(values_only=True)]
    return [str(c) for c in vals[0]], vals[1:]
