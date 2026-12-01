"""End-to-end Lakehouse pipeline orchestrator across Bronze, Silver, Gold, and Reconciliation."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Dict, List

from pyspark.sql import SparkSession

from lakehouse.bronze import ingest_bronze_table
from lakehouse.config import TableConfig, load_pipeline_registry
from lakehouse.data_generator import generate_batch_files
from lakehouse.gold import build_gold_layer
from lakehouse.reconciliation import (
    ReconciliationResult,
    reconcile_cdc_fact_table,
    write_reconciliation_log,
)
from lakehouse.silver import SilverResult, process_silver_table
from lakehouse.spark_session import get_spark_session


def run_batch_for_date(
    spark: SparkSession,
    registry: Dict[str, TableConfig],
    base_dir: str | Path,
    batch_date: str,
    batch_id: str,
) -> tuple[List[SilverResult], List[ReconciliationResult]]:
    """Execute Bronze -> Silver -> Gold -> Reconciliation for a single batch date."""
    root = Path(base_dir)
    landing_root = root / "landing"
    bronze_root = root / "bronze"
    silver_root = root / "silver"
    quarantine_root = root / "quarantine"
    gold_root = root / "gold"
    ops_root = root / "ops"

    silver_results: List[SilverResult] = []
    for table_name, cfg in registry.items():
        ingest_bronze_table(
            spark=spark,
            landing_path=landing_root / table_name / f"ingest_date={batch_date}",
            bronze_path=bronze_root / table_name,
            source_format=cfg.source_format,
            batch_date=batch_date,
            batch_id=batch_id,
        )
        res = process_silver_table(
            spark=spark,
            config=cfg,
            bronze_path=bronze_root / table_name,
            silver_path=silver_root / table_name,
            quarantine_path=quarantine_root / table_name,
            batch_date=batch_date,
        )
        silver_results.append(res)

    build_gold_layer(spark=spark, silver_root=silver_root, gold_root=gold_root)

    reconciliations = [
        reconcile_cdc_fact_table(
            spark=spark,
            batch_id=batch_id,
            table_name="orders",
            silver_path=silver_root / "orders",
            quarantine_path=quarantine_root / "orders",
            gold_fact_path=gold_root / "fact_orders",
            silver_amount_col="total_amount",
            gold_amount_col="order_amount",
        ),
        reconcile_cdc_fact_table(
            spark=spark,
            batch_id=batch_id,
            table_name="payments",
            silver_path=silver_root / "payments",
            quarantine_path=quarantine_root / "payments",
            gold_fact_path=gold_root / "fact_payments",
            silver_amount_col="amount",
            gold_amount_col="payment_amount",
        ),
    ]
    write_reconciliation_log(spark, reconciliations, ops_root / "reconciliation_log")

    failed = [r for r in reconciliations if r.status != "PASS"]
    if failed:
        raise RuntimeError(f"Reconciliation failed: {failed}")

    return silver_results, reconciliations


def main() -> None:
    parser = argparse.ArgumentParser(description="Run E-Commerce Lakehouse 2-day simulation.")
    parser.add_argument(
        "--config",
        default=str(Path(__file__).resolve().parents[2] / "configs" / "pipeline_registry.yaml"),
    )
    parser.add_argument("--output-dir", default="./data_lake_local")
    args = parser.parse_args()

    out_dir = Path(args.output_dir)
    generate_batch_files(out_dir / "landing")
    registry = load_pipeline_registry(args.config)
    spark = get_spark_session("ecommerce-lakehouse-smoke")

    for idx, batch_date in enumerate(["2026-11-30", "2026-12-01"], start=1):
        batch_id = f"batch_{batch_date.replace('-', '')}_{idx:02d}"
        silver_res, recon_res = run_batch_for_date(
            spark=spark,
            registry=registry,
            base_dir=out_dir,
            batch_date=batch_date,
            batch_id=batch_id,
        )
        print(f"[{batch_date}] Silver: {silver_res}")
        print(f"[{batch_date}] Reconciliation: {recon_res}")


if __name__ == "__main__":
    main()
