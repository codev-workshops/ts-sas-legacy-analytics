"""Parse PROC FORMAT VALUE statements into CNTLOUT-shaped rows.

Columns mirror SAS `PROC FORMAT CNTLOUT=`: FMTNAME, TYPE (C/N), START, END,
SEXCL, EEXCL (Y/N), HLO (L=LOW, H=HIGH, O=OTHER), LABEL.
"""
from __future__ import annotations

import csv
import re
import sys
from pathlib import Path

FIELDS = ["LIBRARY", "FMTNAME", "TYPE", "START", "END", "SEXCL", "EEXCL", "HLO", "LABEL"]

_COMMENT = re.compile(r"/\*.*?\*/", re.S)
_VALUE = re.compile(r"\bvalue\s+(\$?)(\w+)(.*?);", re.S | re.I)
_ENTRY = re.compile(r"""\s*((?:'[^']*'|"[^"]*"|[^=])+?)\s*=\s*('[^']*'|"[^"]*")""", re.S)


def _unquote(s: str) -> str:
    s = s.strip()
    return s[1:-1] if s[:1] in "'\"" and s[-1:] == s[:1] else s


def _range(spec: str, char: bool) -> tuple[str, str, str, str, str]:
    """Return START, END, SEXCL, EEXCL, HLO for one range spec."""
    spec = spec.strip()
    if spec.upper() == "OTHER":
        return "**OTHER**", "**OTHER**", "N", "N", "O"
    if char:
        v = _unquote(spec)
        return v, v, "N", "N", ""
    m = re.fullmatch(r"(\S+?)\s*(<?)-(<?)\s*(\S+)", spec)
    if not m:
        return spec, spec, "N", "N", ""
    lo, sx, ex, hi = m.groups()
    lo_lbl, hi_lbl, hlo = lo, hi, ""
    if lo.upper() == "LOW":
        lo_lbl, hlo = "LOW", "L"
    if hi.upper() == "HIGH":
        hi_lbl, hlo = "HIGH", hlo + "H"
    return lo_lbl, hi_lbl, "Y" if sx else "N", "Y" if ex else "N", hlo


def parse(path: Path) -> list[dict]:
    src = _COMMENT.sub("", path.read_text())
    lib = re.search(r"proc\s+format\s+library\s*=\s*(\w+)", src, re.I).group(1).upper()
    rows = []
    for dollar, name, body in _VALUE.findall(src):
        char = bool(dollar)
        for spec, label in _ENTRY.findall(body):
            start, end, sx, ex, hlo = _range(spec, char)
            rows.append(dict(LIBRARY=lib, FMTNAME=name.upper(), TYPE="C" if char else "N",
                             START=start, END=end, SEXCL=sx, EEXCL=ex, HLO=hlo, LABEL=_unquote(label)))
    return rows


def main(argv: list[str]) -> None:
    out = Path(argv[-1])
    rows = [r for p in argv[:-1] for r in parse(Path(p))]
    with out.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} rows, {len({r['FMTNAME'] for r in rows})} formats -> {out}")


if __name__ == "__main__":
    main(sys.argv[1:])
