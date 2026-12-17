"""Deterministic sample data for three daily batches of a retail business.

Each batch is designed to exercise one incremental / SCD case, so you can predict the
result of every notebook before you run it (see the README's "Expected results").
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta

CITIES = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata", "Coimbatore"]
TIERS = ["Silver", "Gold", "Platinum"]
FIRST = ["Arun", "Priya", "Karthik", "Divya", "Vijay", "Meena", "Rahul", "Sneha", "Suresh", "Anitha",
         "Ravi", "Lakshmi", "Ajay", "Kavya", "Manoj", "Deepa"]
LAST = ["Kumar", "Raj", "Iyer", "Nair", "Reddy", "Sharma", "Menon", "Pillai", "Das", "Rao"]
BATCH_DATE = {1: datetime(2026, 1, 1), 2: datetime(2026, 1, 2), 3: datetime(2026, 1, 3)}
FMT = "%Y-%m-%d %H:%M:%S"


def _cid(i: int) -> str:
    return f"C{i:03d}"


def _oid(i: int) -> str:
    return f"O{i:04d}"


def base_customer(i: int) -> dict:
    rnd = random.Random(i)
    first, last = rnd.choice(FIRST), rnd.choice(LAST)
    return {
        "customer_id": _cid(i),
        "name": f"{first} {last}",
        "email": f"{first}.{last}{i}@example.com".lower(),
        "city": CITIES[i % len(CITIES)],
        "tier": TIERS[i % len(TIERS)],
    }


def _next(value: str, options: list[str], step: int = 1) -> str:
    return options[(options.index(value) + step) % len(options)]


def _ts(day: int, hh: int, mm: int = 0) -> str:
    return (BATCH_DATE[day] + timedelta(hours=hh, minutes=mm)).strftime(FMT)


def _order(i: int, day: int, n_customers: int, rnd: random.Random) -> dict:
    ts = BATCH_DATE[day] + timedelta(seconds=rnd.randint(0, 86_399))
    return {
        "order_id": _oid(i),
        "customer_id": _cid(rnd.randint(1, n_customers)),
        "order_ts": ts.strftime(FMT),
        "amount": f"{rnd.uniform(199, 9999):.2f}",
        "status": "PLACED",
        "updated_at": ts.strftime(FMT),
    }


def _status(order: dict, status: str, day: int, hh: int) -> dict:
    return {**order, "status": status, "updated_at": _ts(day, hh)}


def _orders_upto(n: int) -> dict:
    """Regenerate the original PLACED rows so later batches can update them."""
    out = {}
    rnd1 = random.Random(1001)
    for i in range(1, 201):
        out[i] = _order(i, 1, 50, rnd1)
    rnd2 = random.Random(1002)
    for i in range(201, 231):
        out[i] = _order(i, 2, 55, rnd2)
    rnd3 = random.Random(1003)
    for i in range(231, 261):
        out[i] = _order(i, 3, 55, rnd3)
    return {k: v for k, v in out.items() if k <= n}


def generate_batch(n: int) -> tuple[list[dict], list[dict]]:
    """Return (customers, orders) for batch 1, 2 or 3."""
    if n == 1:
        customers = [{**base_customer(i), "updated_at": _ts(1, 8)} for i in range(1, 51)]
        orders = list(_orders_upto(200).values())
        return customers, orders

    if n == 2:
        customers = []
        for i in (3, 7, 12, 25, 40):                       # SCD2: city changes
            c = base_customer(i)
            c["city"] = _next(c["city"], CITIES)
            if i in (7, 25):                                 # ...and a tier upgrade
                c["tier"] = _next(c["tier"], TIERS)
            customers.append({**c, "updated_at": _ts(2, 9)})
        customers += [{**base_customer(i), "updated_at": _ts(2, 8)} for i in range(51, 56)]  # new sign-ups

        placed = _orders_upto(230)
        orders = [placed[i] for i in range(201, 231)]        # new orders
        orders += [_status(placed[i], "SHIPPED", 2, 14) for i in range(1, 21)]  # SCD1 updates
        orders.append(placed[205])                           # duplicate row in the same file
        return customers, orders

    if n == 3:
        c12 = base_customer(12)
        c12_b2_city = _next(c12["city"], CITIES)
        c3 = base_customer(3)
        c7 = base_customer(7)
        c25 = base_customer(25)
        customers = [
            # two edits for C012 in one batch -> only the 15:00 one becomes a version
            {**c12, "city": _next(c12_b2_city, CITIES), "updated_at": _ts(3, 10)},
            {**c12, "city": _next(c12_b2_city, CITIES, 2), "updated_at": _ts(3, 15)},
            # C003 changes email
            {**c3, "city": _next(c3["city"], CITIES), "email": c3["email"].replace("@", ".new@"), "updated_at": _ts(3, 11)},
            # C007 resent with no change -> no new version
            {**c7, "city": _next(c7["city"], CITIES), "tier": _next(c7["tier"], TIERS), "updated_at": _ts(3, 12)},
            # C025 late-arriving row older than its current version -> ignored
            {**c25, "updated_at": _ts(1, 7)},
        ]
        placed = _orders_upto(260)
        orders = [placed[i] for i in range(231, 261)]
        orders += [_status(placed[i], "DELIVERED", 3, 16) for i in range(1, 11)]
        orders.append(_status(placed[15], "CANCELLED", 3, 17))
        return customers, orders

    raise ValueError("batch must be 1, 2 or 3")
