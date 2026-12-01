"""Unit tests for metadata-driven pipeline registry configuration."""

from __future__ import annotations

from pathlib import Path

import pytest

from lakehouse.config import TableConfig, load_pipeline_registry


def test_load_default_pipeline_registry() -> None:
    cfg_path = Path(__file__).resolve().parents[1] / "configs" / "pipeline_registry.yaml"
    registry = load_pipeline_registry(cfg_path)

    assert set(registry.keys()) == {"orders", "payments", "customers", "products"}
    assert registry["orders"].load_type == "cdc"
    assert registry["orders"].primary_keys == ["order_id"]
    assert registry["customers"].load_type == "scd2"
    assert "loyalty_tier" in registry["customers"].tracked_columns


def test_table_config_rejects_invalid_load_type() -> None:
    with pytest.raises(ValueError, match="invalid load_type"):
        TableConfig(
            name="bad",
            domain="sales",
            source_format="json",
            primary_keys=["id"],
            watermark_column="updated_at",
            load_type="full_replace",
        )


def test_scd2_requires_tracked_columns() -> None:
    with pytest.raises(ValueError, match="tracked_columns"):
        TableConfig(
            name="customers",
            domain="crm",
            source_format="json",
            primary_keys=["customer_id"],
            watermark_column="updated_at",
            load_type="scd2",
            tracked_columns=[],
        )
