"""Tests for synthetic multi-day e-commerce landing batch generator."""

from __future__ import annotations

import json
from pathlib import Path

from lakehouse.data_generator import generate_batch_files


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_generate_batch_files_creates_anomalies(tmp_path: Path) -> None:
    written = generate_batch_files(tmp_path)

    assert set(written.keys()) == {"2026-11-30", "2026-12-01"}
    day1_orders = _read_jsonl(written["2026-11-30"]["orders"])
    day2_orders = _read_jsonl(written["2026-12-01"]["orders"])

    # Duplicate ORD-1001 and dirty negative order on Day 1
    assert sum(1 for r in day1_orders if r["order_id"] == "ORD-1001") == 2
    assert any(r["order_id"] == "ORD-BAD-1" and r["total_amount"] < 0 for r in day1_orders)

    # CDC soft delete and schema evolution column on Day 2
    assert any(r["order_id"] == "ORD-1003" and r["op"] == "D" for r in day2_orders)
    assert any("promo_code" in r for r in day2_orders)
