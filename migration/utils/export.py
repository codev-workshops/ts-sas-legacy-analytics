"""%export_xlsx replacement: PROC EXPORT DBMS=XLSX SHEET= via openpyxl on the driver.

Values are written unformatted (numbers stay numbers, SAS dates become Excel dates, missing
becomes an empty cell); the SAS display format of a column becomes the cell number format.
Writing a sheet into an existing workbook replaces that sheet in place and keeps the others,
so three calls with the same FILE= and different SHEET= build one three-sheet workbook.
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
    if f.startswith(("DATE", "YYMMDD")):
        return "ddmmmyyyy" if f.startswith("DATE") else "yyyy-mm-dd"
    m = _NUM.fullmatch(f)
    if not m:
        return None
    d = int(m.group(3) or 0)
    dec = "." + "0" * d if d else ""
    return {"DOLLAR": f'"$"#,##0{dec}', "COMMA": f"#,##0{dec}", "PERCENT": f"0{dec}%", None: f"0{dec}"}[m.group(1)]


def _rows(data) -> tuple[list[str], list[list]]:
    if hasattr(data, "collect"):                                   # Spark DataFrame
        return list(data.columns), [list(r) for r in data.collect()]
    cols = [str(c) for c in data.columns]                          # pandas DataFrame
    return cols, [[None if isinstance(v, float) and math.isnan(v) else v for v in r]
                  for r in data.itertuples(index=False)]


def export_xlsx(data, path: str | Path, sheet: str, replace: bool = True,
                formats: dict[str, str] | None = None) -> int:
    """Write `data` to `sheet` of the workbook at `path`; returns the row count."""
    if not sheet or len(sheet) > 31 or re.search(r"[\[\]:*?/\\]", sheet):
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
    ws.append(cols)
    for r in rows:
        ws.append(r)
        for cell in ws[ws.max_row]:
            if isinstance(cell.value, str) and cell.value.startswith("="):
                cell.data_type = "s"                               # PROC EXPORT writes text, never formulas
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
