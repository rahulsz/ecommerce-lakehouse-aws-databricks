"""Silver layer transformations: deduplication, DQ quarantine, CDC MERGE, and SCD Type 2."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import List, Tuple

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.config import TableConfig


class DataQualityThresholdError(RuntimeError):
    """Raised when quarantined records exceed the configured circuit-breaker threshold."""


@dataclass(frozen=True)
class SilverResult:
    """Summary counts produced by a Silver table processing step."""

    table_name: str
    dedup_count: int
    valid_count: int
    quarantine_count: int


def deduplicate_latest(
    df: DataFrame,
    primary_keys: List[str],
    order_columns: List[str],
) -> DataFrame:
    """Keep the single latest record per primary key ordered descending by order_columns."""
    order_exprs = [F.col(c).desc_nulls_last() for c in order_columns]
    window_spec = Window.partitionBy(*[F.col(k) for k in primary_keys]).orderBy(*order_exprs)
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def apply_dq_and_quarantine(
    df: DataFrame,
    config: TableConfig,
) -> Tuple[DataFrame, DataFrame]:
    """Validate records against TableConfig rules and split into (valid_df, quarantine_df).

    Raises DataQualityThresholdError if bad rows exceed `config.max_quarantine_pct`.
    """
    checks = []
    for col_name in config.required_not_null:
        if col_name in df.columns:
            checks.append(
                F.when(F.col(col_name).isNull(), F.lit(f"null:{col_name}"))
            )
    for col_name in config.positive_columns:
        if col_name in df.columns:
            checks.append(
                F.when(
                    F.col(col_name).isNotNull() & (F.col(col_name) <= 0),
                    F.lit(f"non_positive:{col_name}"),
                )
            )
    for col_name, allowed in config.allowed_values.items():
        if col_name in df.columns and allowed:
            checks.append(
                F.when(
                    F.col(col_name).isNotNull() & (~F.col(col_name).isin(allowed)),
                    F.lit(f"invalid_enum:{col_name}"),
                )
            )

    if checks:
        reason_col = F.concat_ws(";", *checks)
        annotated = df.withColumn(
            "dq_error_reason",
            F.when(F.length(reason_col) > 0, reason_col),
        )
    else:
        annotated = df.withColumn("dq_error_reason", F.lit(None).cast("string"))

    valid_df = annotated.filter(F.col("dq_error_reason").isNull()).drop("dq_error_reason")
    quarantine_df = annotated.filter(F.col("dq_error_reason").isNotNull()).withColumn(
        "_quarantined_at", F.current_timestamp()
    )

    total_count = df.count()
    bad_count = quarantine_df.count()
    if total_count > 0:
        bad_pct = (bad_count / total_count) * 100.0
        if bad_pct > config.max_quarantine_pct:
            raise DataQualityThresholdError(
                f"Table '{config.name}' failed DQ circuit breaker: "
                f"{bad_count}/{total_count} ({bad_pct:.2f}%) > {config.max_quarantine_pct:.2f}%"
            )

    return valid_df, quarantine_df


def write_quarantine(
    quarantine_df: DataFrame,
    quarantine_path: str | Path,
    batch_date: str,
) -> None:
    """Persist failed records to an idempotent batch-partitioned quarantine Delta table."""
    spark = quarantine_df.sparkSession
    table_exists = DeltaTable.isDeltaTable(spark, str(quarantine_path))
    if quarantine_df.limit(1).count() == 0:
        if table_exists:
            DeltaTable.forPath(spark, str(quarantine_path)).delete(
                f"_load_date = '{batch_date}'"
            )
        return

    target = Path(quarantine_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    (
        quarantine_df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_load_date")
        .option("replaceWhere", f"_load_date = '{batch_date}'")
        .option("mergeSchema", "true")
        .save(str(target))
    )


def upsert_cdc_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str | Path,
    primary_keys: List[str],
    watermark_col: str,
) -> None:
    """Idempotently merge CDC inserts, updates, and soft deletes into a Silver Delta table."""
    staged_df = source_df.withColumn(
        "is_deleted",
        F.when(F.col("op") == F.lit("D"), F.lit(True)).otherwise(F.lit(False))
        if "op" in source_df.columns
        else F.lit(False),
    )

    target = Path(target_path)
    if not DeltaTable.isDeltaTable(spark, str(target)):
        target.parent.mkdir(parents=True, exist_ok=True)
        staged_df.write.format("delta").mode("overwrite").save(str(target))
        return

    join_cond = " AND ".join(f"tgt.{k} = src.{k}" for k in primary_keys)
    (
        DeltaTable.forPath(spark, str(target))
        .alias("tgt")
        .merge(staged_df.alias("src"), join_cond)
        .whenMatchedUpdateAll(
            condition=f"src.{watermark_col} >= tgt.{watermark_col}"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def _build_unknown_dim_row(
    spark: SparkSession,
    schema_df: DataFrame,
    sk_col: str,
    primary_keys: List[str],
) -> DataFrame:
    """Build a -1 Unknown surrogate row so late-arriving facts never fail RI joins."""
    cols = []
    for field in schema_df.schema:
        name = field.name
        if name == sk_col:
            cols.append(F.lit(-1).cast("long").alias(name))
        elif name in primary_keys:
            cols.append(F.lit("UNKNOWN").cast(field.dataType).alias(name))
        elif name == "is_current":
            cols.append(F.lit(True).alias(name))
        elif name == "effective_from":
            cols.append(F.lit("1900-01-01T00:00:00Z").alias(name))
        elif name == "effective_to":
            cols.append(F.lit("9999-12-31T23:59:59Z").alias(name))
        elif name == "row_hash":
            cols.append(F.lit("UNKNOWN").alias(name))
        else:
            cols.append(F.lit(None).cast(field.dataType).alias(name))
    return spark.range(1).select(*cols)


def apply_scd_type2(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str | Path,
    entity_name: str,
    config: TableConfig,
) -> None:
    """Apply hash-based SCD Type 2 history tracking on a Silver dimension table.

    - Computes SHA-256 `row_hash` across `config.tracked_columns`.
    - Reserves surrogate key `-1` for the Unknown member row.
    - Expires changed active rows (`is_current=False`, `effective_to=new.effective_from`)
      and inserts new versions while keeping repeated runs idempotent.
    """
    sk_col = f"{entity_name}_sk"
    wm = config.watermark_column
    tracked_exprs = [
        F.coalesce(F.col(c).cast("string"), F.lit("__NULL__"))
        for c in config.tracked_columns
    ]

    staged = (
        source_df.withColumn("row_hash", F.sha2(F.concat_ws("||", *tracked_exprs), 256))
        .withColumn("effective_from", F.col(wm))
        .withColumn("effective_to", F.lit("9999-12-31T23:59:59Z"))
        .withColumn("is_current", F.lit(True))
        .withColumn(
            sk_col,
            F.abs(
                F.xxhash64(*[F.col(k) for k in config.primary_keys], F.col(wm), F.col("row_hash"))
            )
            + F.lit(1),
        )
    )

    target = Path(target_path)
    if not DeltaTable.isDeltaTable(spark, str(target)):
        target.parent.mkdir(parents=True, exist_ok=True)
        unknown_row = _build_unknown_dim_row(spark, staged, sk_col, config.primary_keys)
        initial_df = staged.unionByName(unknown_row)
        initial_df.write.format("delta").mode("overwrite").save(str(target))
        return

    active_tgt = spark.read.format("delta").load(str(target)).filter(F.col("is_current"))

    joined = staged.alias("src").join(
        active_tgt.select(*config.primary_keys, "row_hash", "effective_from").alias("tgt"),
        on=config.primary_keys,
        how="left",
    )

    new_keys = joined.filter(F.col("tgt.row_hash").isNull()).select("src.*")
    changed = joined.filter(
        F.col("tgt.row_hash").isNotNull()
        & (F.col("tgt.row_hash") != F.col("src.row_hash"))
        & (F.col("src.effective_from") >= F.col("tgt.effective_from"))
    ).select("src.*")

    to_insert = new_keys.unionByName(changed)
    if to_insert.limit(1).count() == 0:
        return

    if changed.limit(1).count() > 0:
        expire_cond = " AND ".join(f"tgt.{k} = src.{k}" for k in config.primary_keys)
        (
            DeltaTable.forPath(spark, str(target))
            .alias("tgt")
            .merge(
                changed.select(*config.primary_keys, "effective_from").alias("src"),
                f"{expire_cond} AND tgt.is_current = true",
            )
            .whenMatchedUpdate(
                set={
                    "effective_to": "src.effective_from",
                    "is_current": "false",
                }
            )
            .execute()
        )

    to_insert.write.format("delta").mode("append").option("mergeSchema", "true").save(str(target))


def process_silver_table(
    spark: SparkSession,
    config: TableConfig,
    bronze_path: str | Path,
    silver_path: str | Path,
    quarantine_path: str | Path,
    batch_date: str,
) -> SilverResult:
    """Process one Bronze partition (plus lookback window) into Silver and Quarantine."""
    bronze_df = spark.read.format("delta").load(str(bronze_path))
    batch_df = bronze_df.filter(F.col("_load_date") == F.lit(batch_date))

    dedup_df = deduplicate_latest(
        batch_df,
        primary_keys=config.primary_keys,
        order_columns=[config.watermark_column, "_ingest_ts"],
    )
    dedup_count = dedup_df.count()

    valid_df, quarantine_df = apply_dq_and_quarantine(dedup_df, config)
    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    write_quarantine(quarantine_df, quarantine_path, batch_date)

    if config.load_type == "cdc":
        upsert_cdc_delta(
            spark=spark,
            source_df=valid_df,
            target_path=silver_path,
            primary_keys=config.primary_keys,
            watermark_col=config.watermark_column,
        )
    elif config.load_type == "scd2":
        apply_scd_type2(
            spark=spark,
            source_df=valid_df,
            target_path=silver_path,
            entity_name=config.name.rstrip("s"),
            config=config,
        )
    else:
        valid_df.write.format("delta").mode("append").save(str(silver_path))

    return SilverResult(
        table_name=config.name,
        dedup_count=dedup_count,
        valid_count=valid_count,
        quarantine_count=quarantine_count,
    )
