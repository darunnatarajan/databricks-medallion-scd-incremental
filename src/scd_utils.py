"""Reusable building blocks for incremental loads and SCD Type 2 on Delta Lake.

Everything here is plain PySpark (no Delta, no dbutils), so it runs the same way in a
Databricks notebook and in a local pytest session.
"""
from __future__ import annotations

from typing import Iterable, Optional

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# The first version of a dimension row is valid "since forever", so facts that happened
# before the first load still find a version in a point-in-time join.
LOW_DATE = "1900-01-01 00:00:00"
NULL_TOKEN = "<null>"


def latest_per_key(df: DataFrame, key_cols: Iterable[str], order_col: str) -> DataFrame:
    """Keep one row per key: the one with the highest ``order_col``.

    A source can send the same key several times in one batch (two edits, or a resent
    file). MERGE fails when more than one source row matches a target row, so every
    batch is reduced to its latest row per key first.
    """
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def add_row_hash(df: DataFrame, cols: Iterable[str], out_col: str = "row_hash") -> DataFrame:
    """Add a SHA-256 hash of the tracked columns.

    Comparing one hash is cheaper and simpler than comparing every column. NULLs are
    replaced by a token first, so NULL and an empty string hash differently.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit(NULL_TOKEN)) for c in cols]
    return df.withColumn(out_col, F.sha2(F.concat_ws("||", *parts), 256))


def filter_new_since(df: DataFrame, ts_col: str, watermark: Optional[str]) -> DataFrame:
    """Return only rows newer than the stored watermark (all rows on the first run)."""
    if watermark is None:
        return df
    return df.filter(F.col(ts_col) > F.lit(watermark).cast("timestamp"))


def stage_scd2(
    incoming: DataFrame,
    current: DataFrame,
    key: str,
    tracked_cols: list[str],
    ts_col: str = "updated_at",
) -> DataFrame:
    """Build the source for a single SCD Type 2 MERGE.

    ``incoming`` holds the new source rows; ``current`` holds the dimension rows where
    ``is_current = true`` (it needs ``key``, ``row_hash`` and ``effective_from``).

    The result has one row per action:

    * new key            -> one row, ``merge_key = key``  -> MERGE inserts it (valid from LOW_DATE)
    * changed key        -> two rows:
        ``merge_key = key``  -> MERGE matches the current version and closes it
        ``merge_key = NULL`` -> never matches, so MERGE inserts the new version
    * unchanged key      -> dropped (nothing to do)
    * stale / late row   -> dropped (older than the current version)
    """
    inc = add_row_hash(latest_per_key(incoming, [key], ts_col), tracked_cols)
    cur = current.select(
        F.col(key).alias("_cur_key"),
        F.col("row_hash").alias("_cur_hash"),
        F.col("effective_from").alias("_cur_from"),
    )
    joined = inc.join(cur, inc[key] == cur["_cur_key"], "left")

    is_new = F.col("_cur_key").isNull()
    is_changed = (
        (~is_new)
        & (F.col("row_hash") != F.col("_cur_hash"))
        & (F.col(ts_col) > F.col("_cur_from"))
    )

    actionable = (
        joined.filter(is_new | is_changed)
        .withColumn("_is_new", is_new)
        .withColumn(
            "effective_from",
            F.when(F.col("_is_new"), F.lit(LOW_DATE).cast("timestamp")).otherwise(F.col(ts_col)),
        )
    )

    out_cols = [key, *tracked_cols, ts_col, "row_hash", "effective_from", "merge_key"]
    key_type = inc.schema[key].dataType

    match_rows = actionable.withColumn("merge_key", F.col(key)).select(out_cols)
    insert_rows = (
        actionable.filter(~F.col("_is_new"))
        .withColumn("merge_key", F.lit(None).cast(key_type))
        .select(out_cols)
    )
    return match_rows.unionByName(insert_rows)


SCD2_MERGE_SQL = """
MERGE INTO {target} AS t
USING {source} AS s
  ON t.{key} = s.merge_key AND t.is_current = true
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
  t.is_current   = false,
  t.effective_to = s.{ts_col}
WHEN NOT MATCHED THEN INSERT ({key}, {cols}, row_hash, effective_from, effective_to, is_current)
VALUES (s.{key}, {s_cols}, s.row_hash, s.effective_from, NULL, true)
"""


def scd2_merge_sql(target: str, source: str, key: str, tracked_cols: list[str], ts_col: str = "updated_at") -> str:
    """The MERGE statement that applies the output of :func:`stage_scd2`."""
    return SCD2_MERGE_SQL.format(
        target=target,
        source=source,
        key=key,
        ts_col=ts_col,
        cols=", ".join(tracked_cols),
        s_cols=", ".join(f"s.{c}" for c in tracked_cols),
    )
