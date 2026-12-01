"""Spark + Delta unit tests for Silver deduplication, DQ quarantine, CDC, and SCD2."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakehouse.config import TableConfig
from lakehouse.silver import (
    DataQualityThresholdError,
    apply_dq_and_quarantine,
    apply_scd_type2,
    deduplicate_latest,
    upsert_cdc_delta,
)


def test_deduplicate_latest_keeps_newest_record(spark: SparkSession) -> None:
    rows = [
        {"order_id": "O1", "status": "PLACED", "updated_at": "2026-11-30T09:00:00Z"},
        {"order_id": "O1", "status": "CONFIRMED", "updated_at": "2026-11-30T09:15:00Z"},
        {"order_id": "O2", "status": "PLACED", "updated_at": "2026-11-30T10:00:00Z"},
    ]
    df = spark.createDataFrame(rows)
    out = deduplicate_latest(df, ["order_id"], ["updated_at"]).collect()
    by_id = {r["order_id"]: r["status"] for r in out}
    assert by_id == {"O1": "CONFIRMED", "O2": "PLACED"}


def test_dq_quarantine_and_circuit_breaker(spark: SparkSession) -> None:
    cfg = TableConfig(
        name="orders",
        domain="sales",
        source_format="json",
        primary_keys=["order_id"],
        watermark_column="updated_at",
        load_type="cdc",
        max_quarantine_pct=40.0,
        required_not_null=["order_id", "total_amount"],
        positive_columns=["total_amount"],
        allowed_values={"order_status": ["PLACED", "CONFIRMED"]},
    )
    rows = [
        {"order_id": "O1", "total_amount": 100.0, "order_status": "PLACED"},
        {"order_id": "O2", "total_amount": 50.0, "order_status": "CONFIRMED"},
        {"order_id": "O3", "total_amount": -10.0, "order_status": "INVALID"},
    ]
    df = spark.createDataFrame(rows)
    valid_df, quarantine_df = apply_dq_and_quarantine(df, cfg)

    assert valid_df.count() == 2
    assert quarantine_df.count() == 1
    reason = quarantine_df.collect()[0]["dq_error_reason"]
    assert "non_positive:total_amount" in reason
    assert "invalid_enum:order_status" in reason

    strict_cfg = TableConfig(
        name="orders",
        domain="sales",
        source_format="json",
        primary_keys=["order_id"],
        watermark_column="updated_at",
        load_type="cdc",
        max_quarantine_pct=10.0,
        positive_columns=["total_amount"],
    )
    with pytest.raises(DataQualityThresholdError, match="failed DQ circuit breaker"):
        apply_dq_and_quarantine(df, strict_cfg)


def test_upsert_cdc_delta_is_idempotent_and_handles_deletes(
    spark: SparkSession, tmp_path: Path
) -> None:
    target = tmp_path / "silver_orders"
    batch1 = spark.createDataFrame(
        [
            {"order_id": "O1", "status": "PLACED", "op": "I", "updated_at": "2026-11-30T09:00:00Z"},
            {"order_id": "O2", "status": "PLACED", "op": "I", "updated_at": "2026-11-30T10:00:00Z"},
        ]
    )
    upsert_cdc_delta(spark, batch1, target, ["order_id"], "updated_at")

    batch2 = spark.createDataFrame(
        [
            {
                "order_id": "O1",
                "status": "DELIVERED",
                "op": "U",
                "updated_at": "2026-12-01T10:00:00Z",
            },
            {
                "order_id": "O2",
                "status": "CANCELLED",
                "op": "D",
                "updated_at": "2026-12-01T11:00:00Z",
            },
        ]
    )
    upsert_cdc_delta(spark, batch2, target, ["order_id"], "updated_at")
    # Re-run batch2 to verify idempotency
    upsert_cdc_delta(spark, batch2, target, ["order_id"], "updated_at")

    rows = {r["order_id"]: r for r in spark.read.format("delta").load(str(target)).collect()}
    assert len(rows) == 2
    assert rows["O1"]["status"] == "DELIVERED"
    assert rows["O1"]["is_deleted"] is False
    assert rows["O2"]["is_deleted"] is True


def test_apply_scd_type2_tracks_history_and_is_idempotent(
    spark: SparkSession, tmp_path: Path
) -> None:
    target = tmp_path / "dim_customer"
    cfg = TableConfig(
        name="customers",
        domain="crm",
        source_format="json",
        primary_keys=["customer_id"],
        watermark_column="updated_at",
        load_type="scd2",
        tracked_columns=["loyalty_tier", "city"],
    )

    day1 = spark.createDataFrame(
        [
            {
                "customer_id": "C1",
                "loyalty_tier": "SILVER",
                "city": "Kochi",
                "updated_at": "2026-11-30T08:00:00Z",
            }
        ]
    )
    apply_scd_type2(spark, day1, target, "customer", cfg)

    day2 = spark.createDataFrame(
        [
            {
                "customer_id": "C1",
                "loyalty_tier": "PLATINUM",
                "city": "Bengaluru",
                "updated_at": "2026-12-01T09:00:00Z",
            }
        ]
    )
    apply_scd_type2(spark, day2, target, "customer", cfg)
    # Rerun day2 -> must not create extra version
    apply_scd_type2(spark, day2, target, "customer", cfg)

    all_rows = spark.read.format("delta").load(str(target)).collect()
    # 1 UNKNOWN (-1) row + 2 versions for C1
    assert len(all_rows) == 3
    assert any(r["customer_sk"] == -1 and r["customer_id"] == "UNKNOWN" for r in all_rows)

    c1_versions = sorted(
        [r for r in all_rows if r["customer_id"] == "C1"],
        key=lambda r: r["effective_from"],
    )
    assert len(c1_versions) == 2
    assert c1_versions[0]["loyalty_tier"] == "SILVER"
    assert c1_versions[0]["is_current"] is False
    assert c1_versions[0]["effective_to"] == "2026-12-01T09:00:00Z"
    assert c1_versions[1]["loyalty_tier"] == "PLATINUM"
    assert c1_versions[1]["is_current"] is True
    assert c1_versions[1]["effective_to"] == "9999-12-31T23:59:59Z"
