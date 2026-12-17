from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.data_gen import generate_batch
from src.scd_utils import (
    LOW_DATE,
    add_row_hash,
    filter_new_since,
    latest_per_key,
    scd2_merge_sql,
    stage_scd2,
)

TRACKED = ["name", "email", "city", "tier"]
CUR_COLS = "customer_id string, row_hash string, effective_from timestamp"
INC_COLS = "customer_id string, name string, email string, city string, tier string, updated_at timestamp"


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("scd-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s
    s.stop()


def ts(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def cust(cid, city, updated, tier="Gold"):
    return (cid, "Asha Rao", f"{cid.lower()}@example.com", city, tier, ts(updated))


def current_of(spark, rows):
    """rows: (customer_id, city, effective_from) for the current versions."""
    inc = spark.createDataFrame([cust(c, city, "2026-01-01 00:00:00") for c, city, _ in rows], INC_COLS)
    hashed = add_row_hash(inc, TRACKED).select("customer_id", "row_hash")
    froms = spark.createDataFrame([(c, ts(f)) for c, _, f in rows], "customer_id string, effective_from timestamp")
    return hashed.join(froms, "customer_id")


# ---------------------------------------------------------------- helpers

def test_latest_per_key_keeps_newest(spark):
    df = spark.createDataFrame(
        [("C1", "a", ts("2026-01-01 10:00:00")), ("C1", "b", ts("2026-01-01 15:00:00")), ("C2", "c", ts("2026-01-01 09:00:00"))],
        "id string, v string, updated_at timestamp",
    )
    out = {r.id: r.v for r in latest_per_key(df, ["id"], "updated_at").collect()}
    assert out == {"C1": "b", "C2": "c"}


def test_row_hash_is_deterministic_and_null_safe(spark):
    df = spark.createDataFrame([("x", None), ("x", ""), ("x", None)], "a string, b string")
    hashes = [r.row_hash for r in add_row_hash(df, ["a", "b"]).collect()]
    assert hashes[0] == hashes[2]
    assert hashes[0] != hashes[1]


def test_filter_new_since(spark):
    df = spark.createDataFrame([(ts("2026-01-01 10:00:00"),), (ts("2026-01-02 10:00:00"),)], "t timestamp")
    assert filter_new_since(df, "t", None).count() == 2
    assert filter_new_since(df, "t", "2026-01-01 10:00:00").count() == 1


# ---------------------------------------------------------------- stage_scd2

def test_new_key_gets_one_insert_row_valid_from_low_date(spark):
    inc = spark.createDataFrame([cust("C1", "Chennai", "2026-01-01 08:00:00")], INC_COLS)
    cur = spark.createDataFrame([], CUR_COLS)
    rows = stage_scd2(inc, cur, "customer_id", TRACKED).collect()
    assert len(rows) == 1
    assert rows[0].merge_key == "C1"
    assert rows[0].effective_from == ts(LOW_DATE)


def test_changed_key_gets_close_row_and_insert_row(spark):
    cur = current_of(spark, [("C1", "Chennai", LOW_DATE)])
    inc = spark.createDataFrame([cust("C1", "Pune", "2026-01-02 09:00:00")], INC_COLS)
    rows = stage_scd2(inc, cur, "customer_id", TRACKED).collect()
    keys = sorted([r.merge_key for r in rows], key=lambda k: (k is None, k))
    assert keys == ["C1", None]
    assert all(r.effective_from == ts("2026-01-02 09:00:00") for r in rows)


def test_unchanged_key_is_dropped(spark):
    cur = current_of(spark, [("C1", "Chennai", LOW_DATE)])
    inc = spark.createDataFrame([cust("C1", "Chennai", "2026-01-03 12:00:00")], INC_COLS)
    assert stage_scd2(inc, cur, "customer_id", TRACKED).count() == 0


def test_late_arriving_row_is_dropped(spark):
    cur = current_of(spark, [("C1", "Pune", "2026-01-02 09:00:00")])
    inc = spark.createDataFrame([cust("C1", "Chennai", "2026-01-01 07:00:00")], INC_COLS)
    assert stage_scd2(inc, cur, "customer_id", TRACKED).count() == 0


def test_two_edits_in_one_batch_keep_the_latest(spark):
    cur = current_of(spark, [("C1", "Chennai", LOW_DATE)])
    inc = spark.createDataFrame(
        [cust("C1", "Delhi", "2026-01-03 10:00:00"), cust("C1", "Mumbai", "2026-01-03 15:00:00")], INC_COLS
    )
    rows = stage_scd2(inc, cur, "customer_id", TRACKED).collect()
    assert {r.city for r in rows} == {"Mumbai"}


def test_merge_sql_mentions_every_tracked_column():
    sql = scd2_merge_sql("dim", "stg", "customer_id", TRACKED)
    for c in TRACKED:
        assert f"s.{c}" in sql
    assert "t.is_current = true" in sql


# ---------------------------------------------------------------- end to end (MERGE simulated in Python)

def apply_merge(dim, staged):
    """Mimic the MERGE in scd2_merge_sql on a list of dicts.

    MERGE decides matched / not matched against the target as it was before the
    statement, so the set of current keys is taken first.
    """
    current_keys = {d["customer_id"] for d in dim if d["is_current"]}
    for s in staged:
        if s["merge_key"] is None:
            continue
        for d in dim:
            if d["customer_id"] == s["merge_key"] and d["is_current"] and d["row_hash"] != s["row_hash"]:
                d["is_current"], d["effective_to"] = False, s["updated_at"]
    for s in staged:
        if s["merge_key"] is None or s["merge_key"] not in current_keys:
            dim.append({**s, "effective_to": None, "is_current": True})
    return dim


def test_three_batches_give_the_documented_dimension(spark):
    dim = []
    for n in (1, 2, 3):
        customers, _ = generate_batch(n)
        inc = spark.createDataFrame(customers).withColumn("updated_at", F.to_timestamp("updated_at"))
        cur_rows = [(d["customer_id"], d["row_hash"], d["effective_from"]) for d in dim if d["is_current"]]
        cur = spark.createDataFrame(cur_rows, CUR_COLS)
        staged = [r.asDict() for r in stage_scd2(inc, cur, "customer_id", TRACKED).collect()]
        dim = apply_merge(dim, staged)

    assert len(dim) == 62                                         # 55 customers + 7 history versions
    assert sum(d["is_current"] for d in dim) == 55                # one current row per customer
    versions = lambda cid: len([d for d in dim if d["customer_id"] == cid])
    assert versions("C012") == 3                                  # batch 2 + only the latest batch 3 edit
    assert versions("C003") == 3
    assert versions("C007") == 2                                  # resent unchanged in batch 3
    assert versions("C025") == 2                                  # late row in batch 3 ignored
    assert versions("C051") == 1


def test_orders_batches_dedupe_to_260_orders():
    latest = {}
    for n in (1, 2, 3):
        _, orders = generate_batch(n)
        for o in orders:
            if o["order_id"] not in latest or o["updated_at"] > latest[o["order_id"]]["updated_at"]:
                latest[o["order_id"]] = o
    assert len(latest) == 260
    assert latest["O0001"]["status"] == "DELIVERED"
    assert latest["O0015"]["status"] == "CANCELLED"
    assert latest["O0012"]["status"] == "SHIPPED"
