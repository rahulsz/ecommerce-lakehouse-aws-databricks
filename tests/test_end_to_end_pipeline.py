"""End-to-end Medallion Lakehouse integration tests across Day 1, Day 2, and reruns."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from lakehouse.config import load_pipeline_registry
from lakehouse.data_generator import generate_batch_files
from lakehouse.pipeline import run_batch_for_date


def test_end_to_end_two_day_lakehouse_and_rerun(spark: SparkSession, tmp_path: Path) -> None:
    cfg_path = Path(__file__).resolve().parents[1] / "configs" / "pipeline_registry.yaml"
    registry = load_pipeline_registry(cfg_path)
    generate_batch_files(tmp_path / "landing")

    # Day 1 run
    silver_d1, recon_d1 = run_batch_for_date(
        spark=spark,
        registry=registry,
        base_dir=tmp_path,
        batch_date="2026-11-30",
        batch_id="batch_d1",
    )
    assert all(r.status == "PASS" for r in recon_d1)
    by_tbl_d1 = {r.table_name: r for r in silver_d1}
    assert by_tbl_d1["orders"].quarantine_count == 1
    assert by_tbl_d1["payments"].quarantine_count == 1

    # On Day 1, ORD-1004 references CUST-999 before CUST-999 arrives -> maps to -1 Unknown
    fact_orders_d1 = {
        r["order_id"]: r
        for r in spark.read.format("delta").load(str(tmp_path / "gold" / "fact_orders")).collect()
    }
    assert fact_orders_d1["ORD-1004"]["customer_sk"] == -1

    # Day 2 run (late-arriving CUST-999 + ORD-1005, SCD2 updates, soft delete ORD-1003)
    _, recon_d2 = run_batch_for_date(
        spark=spark,
        registry=registry,
        base_dir=tmp_path,
        batch_date="2026-12-01",
        batch_id="batch_d2",
    )
    assert all(r.status == "PASS" for r in recon_d2)

    # Idempotent rerun of Day 2
    _, recon_d2_rerun = run_batch_for_date(
        spark=spark,
        registry=registry,
        base_dir=tmp_path,
        batch_date="2026-12-01",
        batch_id="batch_d2_rerun",
    )
    assert all(r.status == "PASS" for r in recon_d2_rerun)

    fact_orders_d2 = {
        r["order_id"]: r
        for r in spark.read.format("delta").load(str(tmp_path / "gold" / "fact_orders")).collect()
    }
    # ORD-1003 soft-deleted, ORD-1005 added -> active orders: 1001, 1002, 1004, 1005
    assert set(fact_orders_d2.keys()) == {"ORD-1001", "ORD-1002", "ORD-1004", "ORD-1005"}
    assert fact_orders_d2["ORD-1001"]["order_status"] == "DELIVERED"
    # ORD-1004 automatically heals from -1 once CUST-999 arrives on Day 2
    assert fact_orders_d2["ORD-1004"]["customer_sk"] != -1

    # Verify schema evolution column 'promo_code' propagated to Silver orders
    silver_orders_cols = (
        spark.read.format("delta").load(str(tmp_path / "silver" / "orders")).columns
    )
    assert "promo_code" in silver_orders_cols

    # Verify reconciliation audit log captured 2 tables x 3 runs = 6 rows
    recon_log_count = (
        spark.read.format("delta").load(str(tmp_path / "ops" / "reconciliation_log")).count()
    )
    assert recon_log_count == 6
