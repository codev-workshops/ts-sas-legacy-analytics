"""Independent expected outputs for the programs OpenSAS cannot run faithfully
(insurance, Parent-Child-Index, customer_profitability), plus the four banking outputs
the harness does not export (see banking_extra). NOT SAS-generated: plain-Python, row-at-a-time
re-implementations of the SAS DATA step / PROC SQL semantics, written without
Spark so they share no code with migration/jobs. Output: /data/sas/golden/reference/.

    python -m migration.tests.reference.build_reference
"""
from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
CSV = REPO / "Data" / "csv"
OUT = Path("/data/sas/golden/reference")
RUN = date(2024, 1, 31)
EPOCH = date(1960, 1, 1)
NUM = {"CLAIMED_AMOUNT", "ANNUAL_PREMIUM", "SUM_INSURED", "DEDUCTIBLE", "FRAUD_SCORE", "INCURRED_AMOUNT",
       "PAID_AMOUNT", "RESERVED_AMOUNT", "PREMIUM_AMOUNT"}
DATES = {"LOSS_DATE", "REPORT_DATE", "EFFECTIVE_DATE", "EXPIRATION_DATE", "PAYMENT_DATE", "SCORE_DATE"}


def load(rel):
    rows = []
    with open(CSV / rel, newline="") as f:
        for r in csv.DictReader(f):
            for k, v in r.items():
                v = v.strip()
                if k in DATES:
                    r[k] = datetime.strptime(v, "%d%b%Y").date() if v else None
                elif k in NUM:
                    r[k] = float(v) if v not in ("", ".") else None
                else:
                    r[k] = v
            rows.append(r)
    return rows


def write(name, cols, rows):
    OUT.mkdir(parents=True, exist_ok=True)
    with open(OUT / f"{name}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            out = []
            for c in cols:
                v = r.get(c)
                out.append("" if v is None else (v - EPOCH).days if isinstance(v, date) else
                           repr(v) if isinstance(v, float) else v)
            w.writerow(out)
    return len(rows)


# SAS missing-value comparisons: missing is smaller than every number
def lt(a, b): return (a is None and b is not None) or (a is not None and b is not None and a < b)
def le(a, b): return a is None or (b is not None and a <= b)
def gt(a, b): return a is not None and (b is None or a > b)
def ge(a, b): return gt(a, b) or (a == b) or (a is None and b is None)
def smax(*xs): xs = [x for x in xs if x is not None]; return max(xs) if xs else None
def smin(*xs): xs = [x for x in xs if x is not None]; return min(xs) if xs else None
def ssum(xs): xs = [x for x in xs if x is not None]; return float(sum(xs)) if xs else None
def mul(a, b): return None if a is None or b is None else a * b
def catx(sep, *xs): return sep.join(x.strip() for x in xs if x and x.strip())
def intck_month(s, e): return (e.year - s.year) * 12 + e.month - s.month
def month_begin(d, n):
    m = d.year * 12 + d.month - 1 + n
    return date(m // 12, m % 12 + 1, 1)


def claims():
    feed = load("raw_ins/CLAIMS_FEED_20240131.csv")
    h_pol = {}
    for p in load("raw_ins/POLICIES.csv"):
        if p["STATUS"] == "ACTIVE":
            h_pol.setdefault(p["POLICY_ID"], p)           # hash load: first key wins
    fraud = defaultdict(list)
    for f in load("teradata_dw/FRAUD_INDICATORS.csv"):
        fraud[(f["POLICY_ID"], f["CLAIMANT_ID"])].append(f)
    feed_cols = list(feed[0])
    pol = ["POLICY_TYPE", "SUM_INSURED", "DEDUCTIBLE", "EFFECTIVE_DATE", "EXPIRATION_DATE"]
    valid = []
    for c in feed:
        p = h_pol.get(c["POLICY_ID"])
        if p is None:
            continue
        r = {**c, **{k: p[k] for k in pol}}
        if lt(r["LOSS_DATE"], r["EFFECTIVE_DATE"]) or gt(r["LOSS_DATE"], r["EXPIRATION_DATE"]):
            continue
        if gt(r["CLAIMED_AMOUNT"], r["SUM_INSURED"]):
            continue
        valid.append(r)
    fc = []
    for r in valid:
        for f in fraud.get((r["POLICY_ID"], r["CLAIMANT_ID"])) or [None]:
            s = f["FRAUD_SCORE"] if f else None
            fc.append({**r, "FRAUD_SCORE": s, "INDICATOR_FLAGS": f["INDICATOR_FLAGS"] if f else "",
                       "FRAUD_RISK": "HIGH" if ge(s, 80) and s is not None else
                       "MEDIUM" if s is not None and s >= 50 else "LOW"})
    alerts = []
    for r in fc:
        if r["FRAUD_RISK"] == "HIGH":
            score = str(Decimal(str(r["FRAUD_SCORE"])).quantize(Decimal(1), ROUND_HALF_UP))
            alerts.append({**r, "ALERT_REASON": catx("; ", catx(" ", "Fraud score:", score), r["INDICATOR_FLAGS"]),
                           "ALERT_DATE": RUN})
    auto, review = [], []
    for r in fc:
        amt, si, risk = r["CLAIMED_AMOUNT"], r["SUM_INSURED"], r["FRAUD_RISK"]
        net = smax(0.0, None if amt is None or r["DEDUCTIBLE"] is None else amt - r["DEDUCTIBLE"])
        if risk == "HIGH":
            review.append({**r, "ADJUDICATION_RESULT": "DENY",
                           "ADJUDICATION_REASON": "High fraud risk - SIU referral", "APPROVED_AMOUNT": 0.0})
        elif risk == "LOW" and le(amt, 5000) and r["POLICY_TYPE"] in ("AUTO", "HOME", "RENT"):
            auto.append({**r, "ADJUDICATION_RESULT": "APPR",
                         "ADJUDICATION_REASON": "Auto-approved: low risk, small claim", "APPROVED_AMOUNT": net})
        elif risk == "LOW" and le(amt, mul(si, 0.25)) and le(amt, 50000):
            auto.append({**r, "ADJUDICATION_RESULT": "APPR",
                         "ADJUDICATION_REASON": "Auto-approved: within 25% of sum insured", "APPROVED_AMOUNT": net})
        else:
            reason = catx("; ", "Medium fraud risk" if risk == "MEDIUM" else "",
                          "Large claim" if gt(amt, 50000) else "",
                          "Exceeds 25% threshold" if gt(amt, mul(si, 0.25)) else "")
            review.append({**r, "ADJUDICATION_RESULT": "PEND", "ADJUDICATION_REASON": reason,
                           "APPROVED_AMOUNT": None})
    fc_cols = feed_cols + pol + ["FRAUD_SCORE", "INDICATOR_FLAGS", "FRAUD_RISK"]
    adj = fc_cols + ["ADJUDICATION_RESULT", "ADJUDICATION_REASON", "APPROVED_AMOUNT"]
    reg = [{**r, "PROCESSING_DATE": RUN, "CLAIM_STATUS": r["ADJUDICATION_RESULT"]} for r in auto + review]
    return {
        "stg_ins__claims_register": write("stg_ins__claims_register", adj + ["PROCESSING_DATE", "CLAIM_STATUS"], reg),
        "stg_ins__claims_review_queue": write("stg_ins__claims_review_queue", adj, review),
        "stg_ins__fraud_alerts": write("stg_ins__fraud_alerts", fc_cols + ["ALERT_REASON", "ALERT_DATE"], alerts),
    }


def valuation():
    val, jan1 = RUN, date(RUN.year, 1, 1)
    pcols = ["POLICY_ID", "CUSTOMER_ID", "POLICY_TYPE", "EFFECTIVE_DATE", "EXPIRATION_DATE", "ANNUAL_PREMIUM",
             "SUM_INSURED", "DEDUCTIBLE", "RISK_CATEGORY", "UNDERWRITING_CLASS", "AGENT_ID", "BRANCH_CODE"]
    inf = []
    for p in load("raw_ins/POLICIES.csv"):
        if p["STATUS"] == "ACTIVE" and le(p["EFFECTIVE_DATE"], val) and ge(p["EXPIRATION_DATE"], val) \
                and p["EXPIRATION_DATE"] is not None:
            r = {k: p[k] for k in pcols}
            eff = p["EFFECTIVE_DATE"]
            r["POLICY_AGE_MONTHS"] = float(intck_month(eff, val)) if eff else None
            r["MONTHS_TO_EXPIRY"] = float(intck_month(val, p["EXPIRATION_DATE"]))
            r["RENEWAL_DUE_FLAG"] = "Y" if p["EXPIRATION_DATE"] <= month_begin(val, 3) else "N"
            m = smin(12, intck_month(smax(p["EFFECTIVE_DATE"], jan1), smin(val, p["EXPIRATION_DATE"])))
            r["YTD_EARNED_PREMIUM"] = None if p["ANNUAL_PREMIUM"] is None else p["ANNUAL_PREMIUM"] / 12 * m
            inf.append(r)
    inf.sort(key=lambda r: r["POLICY_ID"])
    lo = month_begin(val, -12)
    cg = defaultdict(list)
    for c in load("raw_ins/CLAIMS.csv"):
        if c["LOSS_DATE"] is not None and lo <= c["LOSS_DATE"] <= val:
            cg[c["POLICY_ID"]].append(c)
    ce = {}
    for pid, cs in cg.items():
        ce[pid] = {"NUM_CLAIMS": float(len({c["CLAIM_ID"] for c in cs if c["CLAIM_ID"]})),
                   "TOTAL_INCURRED": ssum(c["INCURRED_AMOUNT"] for c in cs),
                   "TOTAL_PAID": ssum(c["PAID_AMOUNT"] for c in cs),
                   "TOTAL_RESERVED": ssum(c["RESERVED_AMOUNT"] for c in cs),
                   "LAST_CLAIM_DATE": max(c["LOSS_DATE"] for c in cs),
                   "OPEN_RESERVES": ssum(c["RESERVED_AMOUNT"] if c["CLAIM_STATUS"] in ("OPEN", "INV", "ADJ", "PEND")
                                         else 0.0 for c in cs),
                   "DENIED_CLAIMS": float(sum(c["CLAIM_STATUS"] == "DENY" for c in cs))}
    pg = defaultdict(list)
    for p in load("raw_ins/PREMIUMS.csv"):
        if p["PAYMENT_DATE"] is not None and jan1 <= p["PAYMENT_DATE"] <= val:
            pg[p["POLICY_ID"]].append(p)
    pc = {pid: {"COLLECTED_PREMIUM": ssum(p["PREMIUM_AMOUNT"] for p in ps),
                "RETURNED_PREMIUM": ssum(p["PREMIUM_AMOUNT"] if p["PAYMENT_STATUS"] == "RETURNED" else 0.0 for p in ps),
                "LAST_PAYMENT_DATE": max(p["PAYMENT_DATE"] for p in ps),
                "LATE_PAYMENTS": float(sum(p["PAYMENT_STATUS"] == "LATE" for p in ps))} for pid, ps in pg.items()}
    out = []
    for r in inf:
        r = {**r, **ce.get(r["POLICY_ID"], {}), **pc.get(r["POLICY_ID"], {})}
        ytd = r["YTD_EARNED_PREMIUM"]
        pos = ytd is not None and ytd > 0
        r["LOSS_RATIO"] = (r.get("TOTAL_INCURRED") or 0.0) / ytd if pos else None
        r["COMBINED_RATIO"] = r["LOSS_RATIO"] + 0.30 if pos else None
        r["PREMIUM_ADEQUATE"] = "N" if r["COMBINED_RATIO"] is None or r["COMBINED_RATIO"] > 1.0 else "Y"
        r["IBNR_ESTIMATE"] = smax(0.0, None if ytd is None else ytd * 0.15 - (r.get("TOTAL_PAID") or 0.0))
        r["TOTAL_RESERVE"] = (r.get("OPEN_RESERVES") or 0.0) + r["IBNR_ESTIMATE"]
        r["VALUATION_DATE"] = val
        out.append(r)
    cols = (pcols + ["POLICY_AGE_MONTHS", "MONTHS_TO_EXPIRY", "RENEWAL_DUE_FLAG", "YTD_EARNED_PREMIUM",
                     "NUM_CLAIMS", "TOTAL_INCURRED", "TOTAL_PAID", "TOTAL_RESERVED", "LAST_CLAIM_DATE",
                     "OPEN_RESERVES", "DENIED_CLAIMS", "COLLECTED_PREMIUM", "RETURNED_PREMIUM",
                     "LAST_PAYMENT_DATE", "LATE_PAYMENTS", "LOSS_RATIO", "COMBINED_RATIO", "PREMIUM_ADEQUATE",
                     "IBNR_ESTIMATE", "TOTAL_RESERVE", "VALUATION_DATE"])
    fmt, other = {}, None
    with open(REPO / "migration" / "lookups" / "sas_formats.csv", newline="") as f:
        for row in csv.reader(f):
            if row[1] == "POLTYPE":
                if row[7] == "O":
                    other = row[8]
                else:
                    fmt[row[3].strip()] = row[8]
    lob = defaultdict(list)
    for r in out:
        if r["POLICY_TYPE"]:                       # CLASS without MISSING drops blank class
            lob[fmt.get(r["POLICY_TYPE"].strip(), other)].append(r)   # groups on the formatted value
    summ = []
    for t in sorted(lob, key=lambda k: min(r["POLICY_TYPE"] for r in lob[k])):
        rs = lob[t]
        s = {"POLICY_TYPE": min(r["POLICY_TYPE"] for r in rs), "N_POLICIES": float(sum(r["YTD_EARNED_PREMIUM"] is not None for r in rs)),
             "TOTAL_EARNED": ssum(r["YTD_EARNED_PREMIUM"] for r in rs),
             "TOTAL_INCURRED": ssum(r.get("TOTAL_INCURRED") for r in rs),
             "TOTAL_PAID": ssum(r.get("TOTAL_PAID") for r in rs),
             "TOTAL_RESERVES": ssum(r["TOTAL_RESERVE"] for r in rs),
             "TOTAL_IBNR": ssum(r["IBNR_ESTIMATE"] for r in rs)}
        if s["TOTAL_EARNED"] is not None and s["TOTAL_EARNED"] > 0:
            s["AGG_LOSS_RATIO"] = (s["TOTAL_INCURRED"] or 0) / s["TOTAL_EARNED"]   # missing/x -> missing in SAS
            s["AGG_LOSS_RATIO"] = None if s["TOTAL_INCURRED"] is None else s["AGG_LOSS_RATIO"]
            s["AGG_COMBINED_RATIO"] = None if s["AGG_LOSS_RATIO"] is None else s["AGG_LOSS_RATIO"] + 0.30
        summ.append(s)
    return {"stg_ins__policy_valuation": write("stg_ins__policy_valuation", cols, out),
            "reports__loss_ratio_summary": write("reports__loss_ratio_summary",
                                                 ["POLICY_TYPE", "N_POLICIES", "TOTAL_EARNED", "TOTAL_INCURRED",
                                                  "TOTAL_PAID", "TOTAL_RESERVES", "TOTAL_IBNR", "AGG_LOSS_RATIO",
                                                  "AGG_COMBINED_RATIO"], summ)}


def summary(rows, classes, var, types):
    k = len(classes)
    out = []
    for t in types:
        mask = sum(1 << (k - 1 - classes.index(c)) for c in t)
        g = defaultdict(list)
        for r in rows:
            g[tuple(r[c] for c in t)].append(r)
        for key in sorted(g):
            rs = g[key]
            o = {c: None for c in classes}
            o.update(dict(zip(t, key)))
            o.update({"_TYPE_": float(mask), "_FREQ_": float(len(rs)), var: ssum(r[var] for r in rs)})
            out.append(o)
    return sorted(out, key=lambda o: o["_TYPE_"])


def pci():
    from migration.jobs.hierarchy.parent_child_index import ACCT_NAMES, SOURCE_V1, SOURCE_V2  # literal datalines only
    res = {}
    for ver, src in (("v1", SOURCE_V1), ("v2", SOURCE_V2)):
        parent = {a: p for a, p, _ in src}
        o1, o2 = [], []
        for a, p, amt in src:
            path, cur = [a], p
            while cur:                                   # DO WHILE (not missing(parent)); SET KEY=acct
                path.insert(0, cur)
                cur = parent[cur]
            o1.append({"acct": a, "parent": p, "amount": float(amt), "toplevel": path[0]})
            o2.append({"acct": a, "parent": p, "amount": float(amt), "hier": "|".join(path)})
        n = max(len(r["hier"].split("|")) for r in o2)
        levs = [f"Lev{i}" for i in range(1, n + 1)]
        dim = []
        for r in o2:
            parts, d = r["hier"].split("|"), {"acct": r["acct"]}
            for i, lv in enumerate(levs):
                d[lv] = parts[i] if i < len(parts) else d[levs[i - 1]]
            dim.append(d)
        res[f"pci__option1_{ver}"] = write(f"pci__option1_{ver}", ["acct", "parent", "amount", "toplevel"], o1)
        res[f"pci__option2_{ver}"] = write(f"pci__option2_{ver}", ["acct", "parent", "amount", "hier"], o2)
        res[f"pci__dim_acct_{ver}"] = write(f"pci__dim_acct_{ver}", levs + ["acct"], dim)
        res[f"pci__sum1_{ver}"] = write(f"pci__sum1_{ver}", ["toplevel", "_TYPE_", "_FREQ_", "amount"],
                                        summary(o1, ["toplevel"], "amount", [["toplevel"]]))
        amt = {r["acct"]: r["amount"] for r in o2}
        joined = [{**d, "amount": amt[d["acct"]]} for d in dim]
        res[f"pci__sum2_{ver}"] = write(f"pci__sum2_{ver}", levs + ["_TYPE_", "_FREQ_", "amount"],
                                        summary(joined, levs, "amount", [[c] for c in levs] + [[]]))
    nid = {a: float(i + 1) for i, (a, _) in enumerate(ACCT_NAMES)}
    nm = {float(i + 1): name for i, (_, name) in enumerate(ACCT_NAMES)}
    res["pci__dim_acct_names"] = write("pci__dim_acct_names", ["Name_Id", "Acct", "Acct_Name"],
                                       [{"Name_Id": nid[a], "Acct": a, "Acct_Name": n_} for a, n_ in ACCT_NAMES])
    levs, names = [f"Lev{i}" for i in range(1, n + 1)], [f"Name{i}" for i in range(1, n + 1)]
    dim2, vdim, fact = [], [], []
    for i, r in enumerate(o2, 1):
        parts, d = r["hier"].split("|"), {"Lev_Id": float(i), "Acct": r["acct"]}
        for j, lv in enumerate(levs):
            d[lv] = nid[parts[j]] if j < len(parts) else d[levs[j - 1]]
        dim2.append(d)
        vdim.append({"Lev_Id": d["Lev_Id"], **{nmc: nm[d[lv]] for nmc, lv in zip(names, levs)}})
        fact.append({"Lev_Id": d["Lev_Id"], "amount": r["amount"]})
    res["pci__dim_acct2"] = write("pci__dim_acct2", ["Lev_Id"] + levs + ["Acct"], dim2)
    res["pci__v_dim_acct"] = write("pci__v_dim_acct", ["Lev_Id"] + names, vdim)
    res["pci__fact_stores"] = write("pci__fact_stores", ["Lev_Id", "amount"], fact)
    by_id = {v["Lev_Id"]: v for v in vdim}
    vf = [{**{c: by_id[f["Lev_Id"]][c] for c in names}, "amount": f["amount"]} for f in fact]
    res["pci__sum3"] = write("pci__sum3", names + ["_TYPE_", "_FREQ_", "amount"],
                             summary(vf, names, "amount", [[c] for c in names] + [[]]))
    return res


GOLDEN = Path("/data/sas/golden")
LEND = {"MTG", "AUTO", "PERS", "CC", "LOC", "HELC"}
DEPO = {"CHK", "SAV", "MMA", "CD", "IRA"}


def _golden(name):
    with open(GOLDEN / f"{name}.csv", newline="") as f:
        return [{k: (v.strip() or None) for k, v in r.items()} for r in csv.DictReader(f)]


def _f(v): return None if v in (None, "", ".") else float(v)


def _key(k): return (k is not None, k or "")


def profitability():
    """Programs/Reports/customer_profitability.sas for report month 202401, from the SAS golden
    banking outputs plus the OVR-002 CUSTOMER_ID derivation from ORA_DW.CUST_ACCOUNTS."""
    me, ms = (RUN - EPOCH).days, (date(RUN.year, RUN.month, 1) - EPOCH).days
    ii = defaultdict(list)
    for r in _golden("stg_bank__cust_accounts_daily"):
        if _f(r["SNAPSHOT_DATE"]) == me:
            ii[r["CUSTOMER_ID"]].append(r)
    cust = defaultdict(list)
    with open(CSV / "oracle_dw" / "CUST_ACCOUNTS.csv", newline="") as f:
        for r in csv.DictReader(f):
            cust[r["ACCOUNT_ID"].strip() or None].append(r["CUSTOMER_ID"].strip() or None)
    fee = defaultdict(list)
    for t in _golden("curated__daily_transactions"):
        d = _f(t["TRANSACTION_DATE"])
        if d is not None and ms <= d <= me:
            for c in cust.get(t["ACCOUNT_ID"], [None]):           # left join
                fee[c].append(t)
    scores = _golden("curated__risk_scores")
    dates = [_f(r["SCORE_DATE"]) for r in scores if _f(r["SCORE_DATE"]) is not None and _f(r["SCORE_DATE"]) <= me]
    mx = max(dates) if dates else None
    el = defaultdict(list)
    for r in scores:
        if _f(r["SCORE_DATE"]) == mx:
            el[r["CUSTOMER_ID"]].append(_f(r["EXPECTED_LOSS"]))

    def inc(r, types):
        if r["ACCOUNT_TYPE"] not in types:
            return 0.0
        v = mul(_f(r["CURRENT_BALANCE"]), _f(r["INTEREST_RATE"]))
        return None if v is None else v / 12

    out = []
    for c in sorted(ii, key=_key):
        rs = ii[c]
        o = {"CUSTOMER_ID": c,
             **{k: smax(*[r[k] for r in rs]) for k in ("CUSTOMER_SEGMENT", "REGION_CODE", "BRANCH_ID")},
             "LENDING_INCOME": ssum([inc(r, LEND) for r in rs]), "DEPOSIT_COST": ssum([inc(r, DEPO) for r in rs]),
             "NUM_ACCOUNTS": float(len({r["ACCOUNT_ID"] for r in rs if r["ACCOUNT_ID"]})),
             "TOTAL_RELATIONSHIP": ssum([_f(r["CURRENT_BALANCE"]) for r in rs])}
        o["NET_INTEREST_INCOME"] = (None if o["LENDING_INCOME"] is None or o["DEPOSIT_COST"] is None
                                    else o["LENDING_INCOME"] - o["DEPOSIT_COST"])
        if c in fee:
            ts = fee[c]
            amt = lambda t, typ: (0.0 if t["TRANSACTION_TYPE"] != typ else
                                  None if _f(t["TRANSACTION_AMOUNT"]) is None else abs(_f(t["TRANSACTION_AMOUNT"])))
            o.update(FEE_INCOME=ssum([amt(t, "FEE") for t in ts]), INT_CREDITED=ssum([amt(t, "INT") for t in ts]),
                     TXN_VOLUME=float(len(ts)))
        o["TOTAL_ECL"] = ssum(el[c]) if c in el else None
        o["OPERATING_COST"] = o["NUM_ACCOUNTS"] * 15
        o["TOTAL_REVENUE"] = ssum([o["NET_INTEREST_INCOME"], o.get("FEE_INCOME"), 0.0])
        o["NET_PROFIT"] = o["TOTAL_REVENUE"] - o["OPERATING_COST"] - (o["TOTAL_ECL"] or 0.0)
        o["ROA"] = o["NET_PROFIT"] * 12 / o["TOTAL_RELATIONSHIP"] if gt(o["TOTAL_RELATIONSHIP"], 0) else None
        npf = o["NET_PROFIT"]
        o["PROFIT_TIER"] = ("Highly Profitable" if ge(npf, 500) else "Profitable" if ge(npf, 100) else
                            "Marginal" if ge(npf, 0) else "Unprofitable")
        o["REPORT_MONTH"] = RUN.strftime("%Y%m")
        out.append(o)
    cols = ["CUSTOMER_ID", "CUSTOMER_SEGMENT", "REGION_CODE", "BRANCH_ID", "LENDING_INCOME", "DEPOSIT_COST",
            "NET_INTEREST_INCOME", "NUM_ACCOUNTS", "TOTAL_RELATIONSHIP", "FEE_INCOME", "INT_CREDITED", "TXN_VOLUME",
            "TOTAL_ECL", "OPERATING_COST", "TOTAL_REVENUE", "NET_PROFIT", "ROA", "PROFIT_TIER", "REPORT_MONTH"]
    res = {"reports__customer_pnl": write("reports__customer_pnl", cols, out)}

    def means(classes, var, extra):
        g = defaultdict(list)
        for o in out:
            if all(o[c] for c in classes):                          # CLASS without MISSING
                g[tuple(o[c] for c in classes)].append(o)
        rows = []
        for k in sorted(g):
            rs = g[k]
            row = dict(zip(classes, k), N_CUSTOMERS=float(sum(1 for r in rs if r[var[0]] is not None)))
            row.update({v: ssum([r[v] for r in rs]) for v in var})
            if extra:
                xs = [r["NET_PROFIT"] for r in rs if r["NET_PROFIT"] is not None]
                row["AVG_PROFIT_PER_CUSTOMER"] = sum(xs) / len(xs) if xs else None
            rows.append(row)
        return classes + ["N_CUSTOMERS"] + var + (["AVG_PROFIT_PER_CUSTOMER"] if extra else []), rows

    c, r = means(["CUSTOMER_SEGMENT"], ["TOTAL_REVENUE", "OPERATING_COST", "TOTAL_ECL", "NET_PROFIT",
                                         "TOTAL_RELATIONSHIP"], True)
    res["reports__segment_profitability"] = write("reports__segment_profitability", c, r)
    c, r = means(["BRANCH_ID", "REGION_CODE"], ["TOTAL_REVENUE", "OPERATING_COST", "TOTAL_ECL", "NET_PROFIT"], False)
    res["reports__branch_profitability"] = write("reports__branch_profitability", c, r)
    return res


CREDIT, DEBIT, SIGNED = {"DEP", "INT", "REF", "REV"}, {"WDR", "PMT", "FEE", "CHG"}, {"TRF", "ADJ"}


def banking_extra():
    """The four banking outputs the OpenSAS harness does not export, for 31JAN2024, re-derived from
    the SAS golden tables they are computed from: REPORTS.CAPITAL_ADEQUACY (from MONTHLY_RWA),
    REPORTS.RISK_SUMMARY and CURATED.RISK_MIGRATION (from RISK_SCORES + CUST_ACCOUNTS_DAILY),
    CURATED.RUNNING_BALANCES (from DAILY_TRANSACTIONS + CUST_ACCOUNTS_DAILY)."""
    me = (RUN - EPOCH).days
    res = {}
    tot = ssum([_f(r["RWA"]) for r in _golden("reports__monthly_rwa")])
    caps = {"CET1": (50000000.0, 4.5), "TIER1": (65000000.0, 6.0), "TOTAL_CAPITAL": (80000000.0, 8.0)}
    row = {"REPORT_MONTH": f"{RUN:%Y%m}", "TOTAL_RWA": tot, "CET1_CAPITAL": 50000000.0,
           "TIER1_CAPITAL": 65000000.0, "TOTAL_CAPITAL": 80000000.0}
    for k, (cap, minimum) in caps.items():
        ratio = None if tot is None or tot == 0 else cap / tot * 100
        row[f"{k}_RATIO"] = ratio if gt(tot, 0) else None
        row[f"{k}_STATUS"] = "PASS" if tot == 0 else "PASS" if ge(ratio, minimum) else "FAIL"
    res["reports__capital_adequacy"] = write("reports__capital_adequacy", list(row), [row])

    scores = _golden("curated__risk_scores")
    acct = defaultdict(list)
    for r in _golden("stg_bank__cust_accounts_daily"):
        if _f(r["SNAPSHOT_DATE"]) == me:
            acct[r["ACCOUNT_ID"]].append(r)
    grp = defaultdict(list)                     # PROC MEANS NWAY: rows with a missing class are dropped
    for r in scores:
        if r["ACCOUNT_TYPE"] is not None and _f(r["NEW_RISK_RATING"]) is not None:
            grp[(r["ACCOUNT_TYPE"], _f(r["NEW_RISK_RATING"]))].append(r)
    out = []
    for (t, k), rs in sorted(grp.items()):
        def vals(c): return [_f(r[c]) for r in rs if _f(r[c]) is not None]
        pd_, lgd = vals("PD"), vals("LGD")
        out.append({"ACCOUNT_TYPE": t, "NEW_RISK_RATING": k, "N_ACCOUNTS": float(len(pd_)),
                    "AVG_PD": sum(pd_) / len(pd_) if pd_ else None, "AVG_LGD": sum(lgd) / len(lgd) if lgd else None,
                    "TOTAL_EAD": ssum(vals("EAD")), "TOTAL_EL": ssum(vals("EXPECTED_LOSS"))})
    res["reports__risk_summary"] = write("reports__risk_summary", list(out[0]), out)

    out = []
    for s in scores:
        cur = _f(s["NEW_RISK_RATING"])
        for a in acct.get(s["ACCOUNT_ID"], []):
            prev = _f(a["RISK_RATING"])
            if prev is not None and prev == cur:
                continue
            d = "NEW" if prev is None else "UPGRADE" if lt(cur, prev) else "DOWNGRADE" if gt(cur, prev) else "STABLE"
            out.append({"SCORE_DATE": RUN, "ACCOUNT_ID": s["ACCOUNT_ID"], "PREV_RATING": prev, "CURR_RATING": cur,
                        "MIGRATION_DIRECTION": d, "PD": _f(s["PD"]), "EXPECTED_LOSS": _f(s["EXPECTED_LOSS"])})
    res["curated__risk_migration"] = write("curated__risk_migration", list(out[0]), out)

    with open(CSV / "raw_bank" / f"TXN_FEED_{RUN:%Y%m%d}.csv", newline="") as f:
        feed = {r["TRANSACTION_ID"].strip() for r in csv.DictReader(f)}
    txns = [r for r in _golden("curated__daily_transactions") if r["TRANSACTION_ID"] in feed]
    assert len({r["TRANSACTION_ID"] for r in txns}) == len(txns)
    bal = defaultdict(list)                     # SAS: left join on ACCOUNT_ID alone (all snapshots)
    for rs in (_golden("stg_bank__cust_accounts_daily"),):
        for r in rs:
            bal[r["ACCOUNT_ID"]].append(_f(r["CURRENT_BALANCE"]))
    rows = [(t, b) for t in txns for b in (bal.get(t["ACCOUNT_ID"]) or [None])]
    rows.sort(key=lambda x: (_key(x[0]["ACCOUNT_ID"]), _f(x[0]["TRANSACTION_DATE"]), _key(x[0]["TRANSACTION_ID"])))
    out, last, rb = [], object(), None
    for t, pre in rows:
        if t["ACCOUNT_ID"] != last:
            last, rb = t["ACCOUNT_ID"], pre
        typ, amt = t["TRANSACTION_TYPE"], _f(t["TRANSACTION_AMOUNT"])
        if typ in CREDIT or typ in SIGNED:
            rb = None if rb is None or amt is None else rb + amt
        elif typ in DEBIT:
            rb = None if rb is None or amt is None else rb - abs(amt)
        out.append({"ACCOUNT_ID": t["ACCOUNT_ID"], "TRANSACTION_DATE": EPOCH + timedelta(days=int(_f(t["TRANSACTION_DATE"]))),
                    "TRANSACTION_ID": t["TRANSACTION_ID"], "RUNNING_BALANCE": rb})
    res["curated__running_balances"] = write("curated__running_balances", list(out[0]), out)
    return res


def main():
    counts = {**claims(), **valuation(), **pci(), **profitability(), **banking_extra()}
    (OUT / "manifest.json").write_text(json.dumps(
        {"generated_by": "migration/tests/reference/build_reference.py (independent Python reference, NOT SAS)",
         "business_date": RUN.isoformat(), "row_counts": counts}, indent=2))
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
