#!/usr/bin/env python3
"""Generate the deterministic insurance seed data used by Programs/Insurance.

Stands in for RAW_INS (policy admin extracts + the daily claims feed) and
TERA_DW.FRAUD_INDICATORS so that claims_processing and policy_valuation run
end to end. Like generate_seed_data.py the output is reproducible: the RNG is
seeded and rows are written in a fixed order.

Every branch of the two programs is exercised: each claims-validation reject
(unknown policy, inactive policy, loss outside the policy period, claim above
sum insured), every fraud band including the 50/80 boundaries and claims with
no fraud record, both auto-approval rules (including the 5,000 boundary) and
each manual-review reason, plus 12-month / year-to-date window boundaries in
claims experience and premium collections.

Usage:
    python3 Data/generate_insurance_seed_data.py [--out Data/csv]
"""

import argparse
import csv
import os
import random
from datetime import date, timedelta

BUSINESS_DATE = date(2024, 1, 31)
SEED = 20240131 + 7
N_POLICIES = 320

PC_TYPES = ("AUTO", "HOME", "RENT", "UMBR")
LIFE_TYPES = ("WL", "TL", "UL")
HEALTH_TYPES = ("HLTH", "DNTL")
TYPE_WEIGHTS = {"AUTO": 26, "HOME": 18, "RENT": 8, "UMBR": 4, "WL": 10, "TL": 12,
                "UL": 6, "HLTH": 12, "DNTL": 4}
STATUS_WEIGHTS = {"ACTIVE": 86, "LAPSED": 6, "CANCELLED": 5, "EXPIRED": 3}
RISK_CATS = {"STD": 50, "PREF": 20, "SPRM": 10, "SUB": 12, "DEC": 3, "XX": 5}
UW_CLASSES = ("A", "B", "C", "D")
COVERAGE = ("COMP", "COLL", "LIAB", "PIP", "UMBI", "UMPD", "MED", "TOW", "RENT", "OTHR")
LOSS_CAUSES = ("COLLISION", "THEFT", "FIRE", "WATER", "WIND", "HAIL", "DEATH", "ILLNESS",
               "INJURY", "VANDALISM")
CLAIM_STATUSES = {"NEW": 6, "OPEN": 14, "INV": 6, "ADJ": 8, "PEND": 8, "APPR": 10,
                  "DENY": 8, "PAID": 20, "CLOS": 14, "REOP": 3, "SUSP": 2, "LITI": 1}


def d9(d):
    return d.strftime("%d%b%Y").upper() if d else ""


def money(x):
    return "" if x is None else f"{x:.2f}"


def pick(rng, weights):
    keys = list(weights)
    return rng.choices(keys, weights=[weights[k] for k in keys], k=1)[0]


def write_csv(path, header, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    print(f"  {path}: {len(rows)} rows")


def customer_ids(repo_csv):
    path = os.path.join(repo_csv, "oracle_dw", "CUST_DEMOGRAPHICS.csv")
    with open(path) as fh:
        return [r["CUSTOMER_ID"] for r in csv.DictReader(fh)]


def make_policies(rng, customers):
    pols = []
    for i in range(1, N_POLICIES + 1):
        ptype = pick(rng, TYPE_WEIGHTS)
        status = pick(rng, STATUS_WEIGHTS)
        if ptype in LIFE_TYPES:
            eff = date(2010, 1, 1) + timedelta(days=rng.randint(0, 5100))
            term_m = rng.choice((120, 240, 360)) if ptype == "TL" else 600
            sum_ins = rng.choice((100000, 250000, 500000, 750000, 1000000))
            prem = round(sum_ins * rng.uniform(0.002, 0.012), 2)
            ded = 0.0
        else:
            eff = date(2023, 2, 1) + timedelta(days=rng.randint(0, 364))
            term_m = 12
            if ptype == "AUTO":
                sum_ins = rng.choice((25000, 50000, 100000))
            elif ptype == "HOME":
                sum_ins = rng.choice((200000, 350000, 500000, 800000))
            elif ptype == "RENT":
                sum_ins = rng.choice((15000, 30000, 50000))
            elif ptype == "UMBR":
                sum_ins = rng.choice((1000000, 2000000))
            else:
                sum_ins = rng.choice((50000, 100000, 250000))
            prem = round(sum_ins * rng.uniform(0.005, 0.03), 2)
            ded = float(rng.choice((250, 500, 1000, 2500)))
        y, m = divmod(eff.month - 1 + term_m, 12)
        exp = date(eff.year + y, m + 1, min(eff.day, 28)) - timedelta(days=1)
        pols.append({
            "POLICY_ID": f"P{i:09d}", "CUSTOMER_ID": rng.choice(customers),
            "POLICY_TYPE": ptype, "STATUS": status, "EFFECTIVE_DATE": eff,
            "EXPIRATION_DATE": exp, "ANNUAL_PREMIUM": prem, "SUM_INSURED": float(sum_ins),
            "DEDUCTIBLE": ded, "RISK_CATEGORY": pick(rng, RISK_CATS),
            "UNDERWRITING_CLASS": rng.choice(UW_CLASSES),
            "AGENT_ID": f"AG{rng.randint(1, 40):04d}", "BRANCH_CODE": f"BR{rng.randint(1, 12):04d}",
        })
    # deterministic edge policies: expire exactly on the business date, start on it,
    # expire inside the 3-month renewal window, started 1 Jan (YTD boundary)
    edge = [("AUTO", date(2023, 2, 1), BUSINESS_DATE), ("HOME", BUSINESS_DATE, date(2025, 1, 30)),
            ("RENT", date(2023, 4, 15), date(2024, 4, 14)), ("HLTH", date(2024, 1, 1), date(2024, 12, 31)),
            ("AUTO", date(2023, 3, 1), date(2024, 2, 29))]
    for j, (pt, eff, exp) in enumerate(edge, start=N_POLICIES + 1):
        pols.append({
            "POLICY_ID": f"P{j:09d}", "CUSTOMER_ID": customers[j % len(customers)],
            "POLICY_TYPE": pt, "STATUS": "ACTIVE", "EFFECTIVE_DATE": eff, "EXPIRATION_DATE": exp,
            "ANNUAL_PREMIUM": 1200.0 + j, "SUM_INSURED": 40000.0, "DEDUCTIBLE": 500.0,
            "RISK_CATEGORY": "STD", "UNDERWRITING_CLASS": "B", "AGENT_ID": "AG0001", "BRANCH_CODE": "BR0001",
        })
    return pols


def make_claims_history(rng, pols):
    rows, n = [], 0
    window_start = date(2023, 1, 1)
    for p in pols:
        for _ in range(rng.choices((0, 1, 2, 3), weights=(55, 28, 12, 5))[0]):
            n += 1
            loss = window_start - timedelta(days=60) + timedelta(days=rng.randint(0, 455))
            loss = min(loss, BUSINESS_DATE)
            status = pick(rng, CLAIM_STATUSES)
            incurred = round(rng.uniform(200, min(p["SUM_INSURED"], 60000)), 2)
            paid = None if status in ("NEW", "OPEN", "INV") and rng.random() < 0.5 else round(incurred * rng.uniform(0, 1), 2)
            reserved = round(max(0.0, incurred - (paid or 0)), 2)
            rows.append([f"H{n:09d}", p["POLICY_ID"], d9(loss), money(incurred), money(paid),
                         money(reserved), status])
    # window boundaries: on the 12-month start, the day before, and on the business date
    p = pols[0]["POLICY_ID"]
    for k, (ld, st) in enumerate(((window_start, "OPEN"), (window_start - timedelta(days=1), "OPEN"),
                                  (BUSINESS_DATE, "PEND"), (BUSINESS_DATE + timedelta(days=1), "NEW"))):
        n += 1
        rows.append([f"H{n:09d}", p, d9(ld), "1000.00", "", "1000.00", st])
    return rows


def make_premiums(rng, pols):
    rows = []
    for p in pols:
        monthly = round(p["ANNUAL_PREMIUM"] / 12, 2)
        for mth in (date(2023, 11, 15), date(2023, 12, 15), date(2024, 1, 15)):
            if mth < p["EFFECTIVE_DATE"] or rng.random() < 0.08:
                continue
            st = rng.choices(("PAID", "LATE", "RETURNED"), weights=(84, 11, 5))[0]
            pay = mth + timedelta(days=rng.randint(0, 20) if st == "LATE" else rng.randint(-3, 3))
            rows.append([p["POLICY_ID"], d9(pay), money(monthly), st])
    for pay in (date(2024, 1, 1), date(2023, 12, 31), BUSINESS_DATE, date(2024, 2, 1)):
        rows.append([pols[1]["POLICY_ID"], d9(pay), "100.00", "PAID"])
    return rows


def make_feed_and_fraud(rng, pols, customers):
    active = [p for p in pols if p["STATUS"] == "ACTIVE"
              and p["EFFECTIVE_DATE"] <= BUSINESS_DATE <= p["EXPIRATION_DATE"]]
    inactive = [p for p in pols if p["STATUS"] != "ACTIVE"]
    small_pc = [p for p in active if p["POLICY_TYPE"] in ("AUTO", "HOME", "RENT")]
    other = [p for p in active if p["POLICY_TYPE"] not in ("AUTO", "HOME", "RENT")]
    feed, fraud, n = [], {}, 0

    def claim(p, amount, loss=None, claimant=None, score=None, flags=""):
        nonlocal n
        n += 1
        pid = p["POLICY_ID"] if isinstance(p, dict) else p
        cl = claimant or (p["CUSTOMER_ID"] if isinstance(p, dict) else rng.choice(customers))
        loss = loss or BUSINESS_DATE - timedelta(days=rng.randint(1, 25))
        rep = min(BUSINESS_DATE, loss + timedelta(days=rng.randint(0, 5)))
        feed.append([f"CL{n:08d}", pid, cl, d9(loss), d9(rep), money(amount),
                     rng.choice(COVERAGE), rng.choice(LOSS_CAUSES)])
        if score is not None:
            fraud[(pid, cl)] = [pid, cl, str(score), flags, d9(BUSINESS_DATE - timedelta(days=1))]

    # rejects
    claim("P999999901", 1200.0, claimant=customers[0])
    claim("P999999902", 800.0, claimant=customers[1])
    for p in inactive[:3]:
        claim(p, 1500.0)
    for p in small_pc[:2]:
        claim(p, 900.0, loss=p["EFFECTIVE_DATE"] - timedelta(days=3))
    claim(small_pc[2], 900.0, loss=small_pc[2]["EXPIRATION_DATE"] + timedelta(days=1))
    for p in active[:2]:
        claim(p, p["SUM_INSURED"] + 1.0)
    # fraud bands
    for p, s, f in ((active[3], 95, "PRIOR_CLAIMS;ADDRESS_MISMATCH"), (active[4], 80, "LATE_REPORT"),
                    (active[5], 79, "PRIOR_CLAIMS"), (active[6], 50, ""), (active[7], 88, "")):
        claim(p, min(3000.0, p["SUM_INSURED"]), score=s, flags=f)
    # auto-approve small claim (incl. 5000 boundary, and claimed < deductible)
    for p, a in zip(small_pc[3:9], (4999.99, 5000.0, 2500.0, 150.0, 1200.0, 3600.0)):
        claim(p, min(a, p["SUM_INSURED"]), score=rng.choice((None, 10, 49)), flags="")
    # auto-approve within 25% (non-P&C types, or P&C above 5000)
    for p in other[:6] + small_pc[9:12]:
        amt = round(min(50000.0, p["SUM_INSURED"] * 0.25) * rng.uniform(0.3, 1.0), 2)
        claim(p, max(amt, 5000.01), score=rng.choice((None, 20)))
    claim(other[6], min(50000.0, other[6]["SUM_INSURED"] * 0.25))  # boundary: exactly limit
    # manual review: large claim, over 25%, medium fraud + large
    for p in [q for q in active if q["SUM_INSURED"] >= 500000][:3]:
        claim(p, 75000.0)
    for p in small_pc[12:15]:
        claim(p, round(p["SUM_INSURED"] * 0.6, 2))
    claim(other[7], 60000.0 if other[7]["SUM_INSURED"] > 60000 else other[7]["SUM_INSURED"],
          score=65, flags="NEW_POLICY")
    # bulk realistic traffic
    for _ in range(40):
        p = rng.choice(active)
        amt = round(rng.uniform(100, min(p["SUM_INSURED"], 40000)), 2)
        sc = rng.choices((None, rng.randint(0, 49), rng.randint(50, 79), rng.randint(80, 99)),
                         weights=(40, 40, 13, 7))[0]
        claim(p, amt, score=sc, flags=rng.choice(("", "PRIOR_CLAIMS", "LATE_REPORT")) if sc else "")
    # fraud records that match no feed claim (must not create rows)
    for p in active[-5:]:
        fraud.setdefault((p["POLICY_ID"], "X0000000"), [p["POLICY_ID"], "X0000000", "90", "WATCHLIST",
                                                         d9(BUSINESS_DATE)])
    return feed, [fraud[k] for k in sorted(fraud)]


def main():
    ap = argparse.ArgumentParser()
    here = os.path.dirname(os.path.abspath(__file__))
    ap.add_argument("--out", default=os.path.join(here, "csv"))
    out = ap.parse_args().out
    rng = random.Random(SEED)
    customers = customer_ids(out)
    pols = make_policies(rng, customers)
    write_csv(os.path.join(out, "raw_ins", "POLICIES.csv"),
              list(pols[0]), [[d9(v) if isinstance(v, date) else (money(v) if isinstance(v, float) else v)
                               for v in p.values()] for p in pols])
    write_csv(os.path.join(out, "raw_ins", "CLAIMS.csv"),
              ["CLAIM_ID", "POLICY_ID", "LOSS_DATE", "INCURRED_AMOUNT", "PAID_AMOUNT", "RESERVED_AMOUNT",
               "CLAIM_STATUS"], make_claims_history(rng, pols))
    write_csv(os.path.join(out, "raw_ins", "PREMIUMS.csv"),
              ["POLICY_ID", "PAYMENT_DATE", "PREMIUM_AMOUNT", "PAYMENT_STATUS"], make_premiums(rng, pols))
    feed, fraud = make_feed_and_fraud(rng, pols, customers)
    write_csv(os.path.join(out, "raw_ins", "CLAIMS_FEED_20240131.csv"),
              ["CLAIM_ID", "POLICY_ID", "CLAIMANT_ID", "LOSS_DATE", "REPORT_DATE", "CLAIMED_AMOUNT",
               "COVERAGE_CODE", "LOSS_CAUSE"], feed)
    write_csv(os.path.join(out, "teradata_dw", "FRAUD_INDICATORS.csv"),
              ["POLICY_ID", "CLAIMANT_ID", "FRAUD_SCORE", "INDICATOR_FLAGS", "SCORE_DATE"], fraud)


if __name__ == "__main__":
    main()
