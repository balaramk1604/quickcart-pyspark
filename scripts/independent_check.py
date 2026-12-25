"""Plain-Python (no Spark) re-implementation of the order-line rules.

Used as an independent oracle: the Spark results must match these numbers.
"""
import csv
import json
import re
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
MONEY = re.compile(r"-?\d{1,10}(\.\d{1,2})?")
CHANNELS = {"WEB", "WEBSITE", "MOBILE_APP", "APP", "MOBILE"}


def valid_date(s):
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return False
    try:
        datetime.strptime(s, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def amounts(row):
    """Return (net_sales or None, list of reasons) for one 9-column order row."""
    oid, day, cid, pid, qty, price, disc, channel, _ = [v.strip() for v in row]
    reasons = []
    for value, pattern, name in ((oid, r"O\d+", "ORDER"), (cid, r"C\d+", "CUSTOMER"), (pid, r"P\d+", "PRODUCT")):
        if not re.fullmatch(pattern, value.upper()):
            reasons.append(f"INVALID_{name}_ID")
    if not valid_date(day):
        reasons.append("INVALID_ORDER_DATE")
    q = int(qty) if re.fullmatch(r"\d{1,6}", qty) else None
    p = Decimal(price) if MONEY.fullmatch(price) else None
    d = Decimal(disc) if MONEY.fullmatch(disc) else None
    if q is None or q <= 0:
        reasons.append("INVALID_QUANTITY")
    if p is None or p <= 0:
        reasons.append("INVALID_UNIT_PRICE")
    if d is None or d < 0 or (q is not None and p is not None and d > q * p):
        reasons.append("INVALID_DISCOUNT")
    if re.sub(r"[ \-]+", "_", channel.upper()) not in CHANNELS:
        reasons.append("UNEXPECTED_CHANNEL")
    return (None if reasons else q * p - d), reasons


def check(path):
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader)
        rows = [tuple(r) for r in reader]
    issues, seen, valid = Counter(), set(), {}
    rejected = 0
    for r in rows:
        if len(r) != 9:
            issues["MALFORMED_RECORD"] += 1
            rejected += 1
            continue
        net, reasons = amounts(r)
        if r in seen:
            reasons.append("EXACT_DUPLICATE")
        seen.add(r)
        if reasons:
            issues.update(reasons)
            rejected += 1
        else:
            valid.setdefault((r[0].strip().upper(), r[3].strip().upper()), []).append(net)
    accepted = {}
    for key, nets in valid.items():
        if len(nets) > 1:
            issues["CONFLICTING_DUPLICATE_KEY"] += len(nets)
            rejected += len(nets)
        else:
            accepted[key] = nets[0]
    return {
        "source_rows": len(rows),
        "accepted_rows": len(accepted),
        "rejected_rows": rejected,
        "net_sales": str(sum(accepted.values()).quantize(Decimal("0.01"))),
        "issues": dict(sorted(issues.items())),
    }


if __name__ == "__main__":
    result = check(BASE / "data" / "batch_1" / "orders.csv")
    assert result["accepted_rows"] + result["rejected_rows"] == result["source_rows"]
    out = BASE / "expected" / "batch_1_orders_expected.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))
