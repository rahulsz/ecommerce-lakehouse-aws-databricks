"""Source-to-target reconciliation checks and Delta audit logging."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@dataclass(frozen=True)
class ReconciliationResult:
    """Audit metrics verifying row-count and monetary conservation across layers."""

    batch_id: str
    table_name: str
    silver_active_rows: int
    silver_deleted_rows: int
    quarantine_rows: int
    gold_fact_rows: int
    silver_amount_sum: float
    gold_amount_sum: float
    status: str
    checked_at: str


def reconcile_cdc_fact_table(
    spark: SparkSession,
    batch_id: str,
    table_name: str,
    silver_path: str | Path,
    quarantine_path: str | Path,
    gold_fact_path: str | Path,
    silver_amount_col: str,
    gold_amount_col: str,
) -> ReconciliationResult:
    """Verify active Silver counts and amounts match Gold Fact outputs cleanly."""
    silver_df = spark.read.format("delta").load(str(silver_path))
    gold_df = spark.read.format("delta").load(str(gold_fact_path))

    silver_active = silver_df.filter(~F.col("is_deleted"))
    silver_active_rows = silver_active.count()
    silver_deleted_rows = silver_df.filter(F.col("is_deleted")).count()
    gold_fact_rows = gold_df.count()

    quarantine_rows = 0
    if DeltaTable.isDeltaTable(spark, str(quarantine_path)):
        quarantine_rows = spark.read.format("delta").load(str(quarantine_path)).count()

    s_sum_raw = (
        silver_active.agg(F.coalesce(F.sum(silver_amount_col), F.lit(0.0))).collect()[0][0]
    )
    g_sum_raw = (
        gold_df.agg(F.coalesce(F.sum(gold_amount_col), F.lit(0.0))).collect()[0][0]
    )

    silver_amount_sum = round(float(s_sum_raw), 2)
    gold_amount_sum = round(float(g_sum_raw), 2)

    passed = (
        silver_active_rows == gold_fact_rows
        and abs(silver_amount_sum - gold_amount_sum) < 0.01
    )

    return ReconciliationResult(
        batch_id=batch_id,
        table_name=table_name,
        silver_active_rows=silver_active_rows,
        silver_deleted_rows=silver_deleted_rows,
        quarantine_rows=quarantine_rows,
        gold_fact_rows=gold_fact_rows,
        silver_amount_sum=silver_amount_sum,
        gold_amount_sum=gold_amount_sum,
        status="PASS" if passed else "FAIL",
        checked_at=datetime.now(timezone.utc).isoformat(),
    )


def write_reconciliation_log(
    spark: SparkSession,
    results: List[ReconciliationResult],
    log_path: str | Path,
) -> None:
    """Append reconciliation audit records into ops/reconciliation_log Delta table."""
    target = Path(log_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    log_df = spark.createDataFrame([asdict(r) for r in results])
    log_df.write.format("delta").mode("append").option("mergeSchema", "true").save(str(target))
