"""Generate reproducible QuickCart CSV data (stdlib only) with deliberate quality problems.

batch_1: Jan-Nov 2026 history. batch_2: 1-10 Dec 2026 plus corrections to batch_1 rows.
"""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)
ROOT = Path(__file__).resolve().parents[1] / "data"

COLS = {
    "orders": ["order_id", "order_date", "customer_id", "product_id", "quantity",
               "unit_price", "discount", "channel", "city"],
    "customers": ["customer_id", "customer_name", "email", "city", "customer_segment",
                  "registration_date"],
    "products": ["product_id", "product_name", "category", "brand", "list_price", "active_flag"],
    "payments": ["payment_id", "order_id", "payment_date", "payment_method",
                 "payment_amount", "payment_status"],
    "deliveries": ["delivery_id", "order_id", "dispatch_date", "delivery_date",
                   "delivery_status", "courier_partner"],
}
# Hyderabad is deliberately a hot key (skew investigation T01)
CITIES = ["Hyderabad", "Vijayawada", "Bengaluru", "Chennai", "Mumbai", "Delhi", "Pune", "Visakhapatnam"]
CITY_WEIGHTS = [45, 10, 12, 8, 9, 7, 5, 4]
CATEGORIES = ["Electronics", "Fashion", "Home", "Grocery", "Beauty", "Sports", "Books", "Toys"]


def money(paise):
    return f"{paise // 100}.{paise % 100:02d}"


def make_masters():
    customers = []
    for i in range(1, 8001):
        reg = date(2023, 1, 1) + timedelta(random.randrange(1000))
        customers.append([f"C{i:05d}", f"Customer {i}", f"user{i}@example.com",
                          random.choices(CITIES, CITY_WEIGHTS)[0],
                          random.choice(["Regular", "Silver", "Gold"]), reg.isoformat()])
    products, prices = [], {}
    for i in range(1, 501):
        pid = f"P{i:04d}"
        prices[pid] = random.randrange(5000, 500000, 50)
        products.append([pid, f"Product {i}", random.choice(CATEGORIES), f"Brand{random.randrange(1, 41)}",
                         money(prices[pid]), random.choice(["Y", "Y", "Y", "N"])])
    return customers, products, prices


def make_transactions(first_order, n_orders, start, end, prices, first_pay, first_del):
    orders, payments, deliveries = [], [], []
    pay_no, del_no = first_pay, first_del
    pids = list(prices)
    for n in range(first_order, first_order + n_orders):
        oid = f"O{n:07d}"
        day = start + timedelta(random.randrange((end - start).days + 1))
        cust = f"C{random.randrange(1, 8001):05d}"
        channel = random.choice(["WEB", "MOBILE_APP", "web", "App", "Mobile App"])
        city = random.choices(CITIES, CITY_WEIGHTS)[0]
        total = 0
        for pid in random.sample(pids, random.choices([1, 2, 3, 4, 5], [20, 20, 25, 20, 15])[0]):
            qty = random.randrange(1, 6)
            gross = qty * prices[pid]
            disc = random.choice([0, 0, gross * 5 // 100, gross * 10 // 100])
            total += gross - disc
            orders.append([oid, day.isoformat(), cust, pid, str(qty), money(prices[pid]),
                           money(disc), channel, city])

        method = random.choice(["UPI", "CARD", "NETBANKING", "COD"])
        r = random.random()
        attempts = []
        if r < 0.03:
            pass                                                  # payment missing
        elif r < 0.08:
            attempts = [("FAILED", total), ("SUCCESS", total)]    # retry: two records
        elif r < 0.10:
            attempts = [("FAILED", total)]
        elif r < 0.12:
            attempts = [("PENDING", total)]
        elif r < 0.13:
            attempts = [("SUCCESS", total), ("REFUNDED", total)]
        else:
            attempts = [("SUCCESS", total)]
        for status, amount in attempts:
            payments.append([f"PAY{pay_no:08d}", oid, day.isoformat(), method, money(amount), status])
            pay_no += 1

        if random.random() > 0.04:                                # ~4% have no delivery record
            dispatch = day + timedelta(random.randrange(0, 3))
            delivered = dispatch + timedelta(random.randrange(1, 8))
            status = random.choices(["DELIVERED", "IN_TRANSIT", "PENDING", "RETURNED", "CANCELLED"],
                                    [85, 6, 4, 3, 2])[0]
            d_disp = "" if status in ("PENDING", "CANCELLED") else dispatch.isoformat()
            d_del = delivered.isoformat() if status in ("DELIVERED", "RETURNED") else ""
            deliveries.append([f"D{del_no:08d}", oid, d_disp, d_del, status,
                               random.choice(["BlueDart", "Delhivery", "EcomExpress", "DTDC"])])
            del_no += 1
    return orders, payments, deliveries, pay_no, del_no


def pick(rows, k, used):
    """Pick k not-yet-corrupted row indexes so each injected fault stays separate."""
    out = []
    while len(out) < k:
        i = random.randrange(len(rows))
        if i not in used:
            used.add(i)
            out.append(i)
    return out


def corrupt_orders(rows):
    used = set()
    faults = [(0, "", 100), (2, "", 100), (3, "BADKEY", 80), (4, "0", 100), (4, "-2", 60),
              (4, "2.5", 40), (5, "0.00", 60), (5, "abc", 60), (6, "-10.00", 60),
              (6, "99999999.00", 60), (1, "2026-13-45", 80), (1, "31/02/2026", 80),
              (7, "KIOSK", 70), (8, "", 100), (2, "C99999", 150), (3, "P9999", 150)]
    for col, value, k in faults:
        for i in pick(rows, k, used):
            rows[i][col] = value
    for i in pick(rows, 40, used):                                # truncated (malformed) rows
        rows[i] = rows[i][:5]
    for i in pick(rows, 30, used):                                # unusually high but valid value
        rows[i][4], rows[i][6] = "100", "0.00"
    extra = [list(rows[i]) for i in pick(rows, 500, used)]        # exact duplicates
    for i in pick(rows, 120, used):                               # conflicting duplicates
        clash = list(rows[i])
        clash[4] = str(int(clash[4]) + 1)
        extra.append(clash)
    rows.extend(extra)


def corrupt_others(customers, products, payments, deliveries):
    for i in range(0, 200, 4):
        customers[i][2] = ""
    for i in range(1, 100, 5):
        customers[i][5] = "not_a_date"
    for i in range(100, 150):                                     # duplicate customer keys
        old = list(customers[i])
        old[5] = "2020-01-01"
        customers.append(old)
    for i in range(5):                                            # duplicate product keys (T03)
        products.append(list(products[i]))
    used = set()
    for i in pick(payments, 60, used):
        payments[i][4] = "N/A"
    for i in pick(payments, 40, used):
        payments[i][2] = "yesterday"
    for i in pick(payments, 30, used):
        payments[i][5] = "UNKNOWN"
    for i in pick(payments, 50, used):
        payments[i][1] = "O9999999"                               # orphan payment
    payments.extend([list(payments[i]) for i in pick(payments, 200, used)])
    used = set()
    for i in pick(deliveries, 80, used):
        if deliveries[i][2]:
            deliveries[i][3] = "2025-01-01"                       # delivered before dispatch
    for i in pick(deliveries, 60, used):
        deliveries[i][3] = "32-12-2026"
    for i in pick(deliveries, 50, used):
        deliveries[i][1] = "O9999998"
    deliveries.extend([list(deliveries[i]) for i in pick(deliveries, 100, used)])


def write(batch, name, rows):
    path = ROOT / batch / f"{name}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLS[name])
        w.writerows(rows)
    print(f"{batch}/{name}.csv: {len(rows):,} rows")


def main():
    customers, products, prices = make_masters()
    o, p, d, pay_no, del_no = make_transactions(1, 40000, date(2026, 1, 1), date(2026, 11, 30), prices, 1, 1)
    corrections_pool = [list(r) for r in o[:3000]]
    corrupt_orders(o)
    corrupt_others(customers, products, p, d)
    for name, rows in zip(COLS, (o, customers, products, p, d)):
        write("batch_1", name, rows)

    o2, p2, d2, _, _ = make_transactions(40001, 2500, date(2026, 12, 1), date(2026, 12, 10), prices, pay_no, del_no)
    # Corrections: rows that exist unchanged in batch_1, now with quantity + 1
    seen = {}
    for r in o:
        if len(r) == 9:
            seen.setdefault((r[0], r[3]), []).append(r)
    fixed = [r for r in corrections_pool if seen.get((r[0], r[3])) == [r]][:100]
    for r in fixed:
        r = list(r)
        r[4] = str(int(r[4]) + 1)
        o2.append(r)
    changed_customers = []
    for row in customers[200:260]:
        row = list(row)
        row[3], row[4] = "Vijayawada", "Gold"
        changed_customers.append(row)
    write("batch_2", "orders", o2)
    write("batch_2", "customers", changed_customers)
    write("batch_2", "payments", p2)
    write("batch_2", "deliveries", d2)


if __name__ == "__main__":
    main()
