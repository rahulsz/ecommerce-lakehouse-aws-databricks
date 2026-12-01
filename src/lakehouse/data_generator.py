"""Synthetic multi-day e-commerce batch generator simulating real production data edge cases."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List


def _write_jsonl(path: Path, rows: List[Dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def generate_batch_files(landing_root: str | Path) -> Dict[str, Dict[str, Path]]:
    """Generate Day 1 and Day 2 JSON landing files with realistic ingestion anomalies.

    Day 1 includes:
    - Clean base records across customers, products, orders, and payments
    - Duplicate order event (same order_id, newer updated_at)
    - Dirty records (negative order total, missing payment amount) for quarantine testing
    - Late-arriving dimension scenario (order references CUST-999 before customer arrives)

    Day 2 includes:
    - SCD Type 2 attribute updates (CUST-002 loyalty tier upgrade + city change; PROD-002 price)
    - Late-arriving Day 1 order (ORD-1005) and Day 1 customer (CUST-999)
    - CDC update (ORD-1001 status PLACED -> DELIVERED) and CDC soft delete (ORD-1003 op='D')
    - Schema evolution field ('promo_code') on Day 2 orders
    """
    root = Path(landing_root)

    day1 = {
        "customers": [
            {
                "customer_id": "CUST-001",
                "full_name": "Aarav Mehta",
                "email_hash": "h_aarav_01",
                "loyalty_tier": "GOLD",
                "city": "Bengaluru",
                "state": "KA",
                "op": "I",
                "updated_at": "2026-11-30T08:00:00Z",
            },
            {
                "customer_id": "CUST-002",
                "full_name": "Diya Nair",
                "email_hash": "h_diya_02",
                "loyalty_tier": "SILVER",
                "city": "Kochi",
                "state": "KL",
                "op": "I",
                "updated_at": "2026-11-30T08:05:00Z",
            },
        ],
        "products": [
            {
                "product_id": "PROD-001",
                "product_name": "Noise Cancelling Headphones",
                "category": "Electronics",
                "unit_price": 199.99,
                "is_active": True,
                "op": "I",
                "updated_at": "2026-11-30T07:00:00Z",
            },
            {
                "product_id": "PROD-002",
                "product_name": "Ergonomic Mechanical Keyboard",
                "category": "Accessories",
                "unit_price": 129.00,
                "is_active": True,
                "op": "I",
                "updated_at": "2026-11-30T07:10:00Z",
            },
        ],
        "orders": [
            {
                "order_id": "ORD-1001",
                "customer_id": "CUST-001",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": 199.99,
                "order_status": "PLACED",
                "order_ts": "2026-11-30T09:00:00Z",
                "op": "I",
                "updated_at": "2026-11-30T09:00:00Z",
            },
            # Duplicate retry with newer status
            {
                "order_id": "ORD-1001",
                "customer_id": "CUST-001",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": 199.99,
                "order_status": "CONFIRMED",
                "order_ts": "2026-11-30T09:00:00Z",
                "op": "U",
                "updated_at": "2026-11-30T09:15:00Z",
            },
            {
                "order_id": "ORD-1002",
                "customer_id": "CUST-002",
                "product_id": "PROD-002",
                "quantity": 2,
                "total_amount": 258.00,
                "order_status": "SHIPPED",
                "order_ts": "2026-11-30T10:00:00Z",
                "op": "I",
                "updated_at": "2026-11-30T11:00:00Z",
            },
            {
                "order_id": "ORD-1003",
                "customer_id": "CUST-001",
                "product_id": "PROD-002",
                "quantity": 1,
                "total_amount": 129.00,
                "order_status": "PLACED",
                "order_ts": "2026-11-30T12:00:00Z",
                "op": "I",
                "updated_at": "2026-11-30T12:00:00Z",
            },
            # Late-arriving dimension (CUST-999 not yet in Day 1 customers)
            {
                "order_id": "ORD-1004",
                "customer_id": "CUST-999",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": 199.99,
                "order_status": "CONFIRMED",
                "order_ts": "2026-11-30T14:00:00Z",
                "op": "I",
                "updated_at": "2026-11-30T14:05:00Z",
            },
            # Dirty row: negative total_amount -> should route to quarantine
            {
                "order_id": "ORD-BAD-1",
                "customer_id": "CUST-001",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": -50.00,
                "order_status": "PLACED",
                "order_ts": "2026-11-30T15:00:00Z",
                "op": "I",
                "updated_at": "2026-11-30T15:00:00Z",
            },
        ],
        "payments": [
            {
                "payment_id": "PAY-5001",
                "order_id": "ORD-1001",
                "payment_method": "UPI",
                "payment_status": "CAPTURED",
                "amount": 199.99,
                "payment_ts": "2026-11-30T09:02:00Z",
                "op": "I",
                "updated_at": "2026-11-30T09:02:00Z",
            },
            {
                "payment_id": "PAY-5002",
                "order_id": "ORD-1002",
                "payment_method": "CARD",
                "payment_status": "CAPTURED",
                "amount": 258.00,
                "payment_ts": "2026-11-30T10:01:00Z",
                "op": "I",
                "updated_at": "2026-11-30T10:01:00Z",
            },
            {
                "payment_id": "PAY-5004",
                "order_id": "ORD-1004",
                "payment_method": "CARD",
                "payment_status": "AUTHORIZED",
                "amount": 199.99,
                "payment_ts": "2026-11-30T14:02:00Z",
                "op": "I",
                "updated_at": "2026-11-30T14:02:00Z",
            },
            # Dirty row: null amount -> should route to quarantine
            {
                "payment_id": "PAY-BAD-1",
                "order_id": "ORD-1003",
                "payment_method": "CARD",
                "payment_status": "FAILED",
                "amount": None,
                "payment_ts": "2026-11-30T12:05:00Z",
                "op": "I",
                "updated_at": "2026-11-30T12:05:00Z",
            },
        ],
    }

    day2 = {
        "customers": [
            # SCD Type 2 change: Diya upgraded SILVER -> PLATINUM and moved Kochi -> Bengaluru
            {
                "customer_id": "CUST-002",
                "full_name": "Diya Nair",
                "email_hash": "h_diya_02",
                "loyalty_tier": "PLATINUM",
                "city": "Bengaluru",
                "state": "KA",
                "op": "U",
                "updated_at": "2026-12-01T09:00:00Z",
            },
            # Late-arriving customer finally lands in Day 2
            {
                "customer_id": "CUST-999",
                "full_name": "Rohan Kulkarni",
                "email_hash": "h_rohan_999",
                "loyalty_tier": "BRONZE",
                "city": "Pune",
                "state": "MH",
                "op": "I",
                "updated_at": "2026-11-30T13:55:00Z",
            },
        ],
        "products": [
            # SCD Type 2 price change
            {
                "product_id": "PROD-002",
                "product_name": "Ergonomic Mechanical Keyboard",
                "category": "Accessories",
                "unit_price": 139.00,
                "is_active": True,
                "op": "U",
                "updated_at": "2026-12-01T08:00:00Z",
            },
        ],
        "orders": [
            # CDC Update: ORD-1001 delivered + schema evolution column promo_code
            {
                "order_id": "ORD-1001",
                "customer_id": "CUST-001",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": 199.99,
                "order_status": "DELIVERED",
                "order_ts": "2026-11-30T09:00:00Z",
                "promo_code": "WELCOME10",
                "op": "U",
                "updated_at": "2026-12-01T10:30:00Z",
            },
            # CDC Soft Delete: ORD-1003 cancelled & deleted upstream
            {
                "order_id": "ORD-1003",
                "customer_id": "CUST-001",
                "product_id": "PROD-002",
                "quantity": 1,
                "total_amount": 129.00,
                "order_status": "CANCELLED",
                "order_ts": "2026-11-30T12:00:00Z",
                "promo_code": None,
                "op": "D",
                "updated_at": "2026-12-01T11:00:00Z",
            },
            # Late-arriving Day 1 order arriving in Day 2 file
            {
                "order_id": "ORD-1005",
                "customer_id": "CUST-002",
                "product_id": "PROD-001",
                "quantity": 1,
                "total_amount": 199.99,
                "order_status": "CONFIRMED",
                "order_ts": "2026-11-30T23:50:00Z",
                "promo_code": "FESTIVE",
                "op": "I",
                "updated_at": "2026-11-30T23:52:00Z",
            },
        ],
        "payments": [
            {
                "payment_id": "PAY-5004",
                "order_id": "ORD-1004",
                "payment_method": "CARD",
                "payment_status": "CAPTURED",
                "amount": 199.99,
                "payment_ts": "2026-11-30T14:02:00Z",
                "op": "U",
                "updated_at": "2026-12-01T08:15:00Z",
            },
            {
                "payment_id": "PAY-5005",
                "order_id": "ORD-1005",
                "payment_method": "UPI",
                "payment_status": "CAPTURED",
                "amount": 199.99,
                "payment_ts": "2026-11-30T23:51:00Z",
                "op": "I",
                "updated_at": "2026-12-01T00:05:00Z",
            },
            # Refund event
            {
                "payment_id": "PAY-5002",
                "order_id": "ORD-1002",
                "payment_method": "CARD",
                "payment_status": "REFUNDED",
                "amount": 258.00,
                "payment_ts": "2026-11-30T10:01:00Z",
                "op": "U",
                "updated_at": "2026-12-01T14:00:00Z",
            },
        ],
    }

    written: Dict[str, Dict[str, Path]] = {"2026-11-30": {}, "2026-12-01": {}}
    for batch_date, tables in [("2026-11-30", day1), ("2026-12-01", day2)]:
        for table_name, rows in tables.items():
            out_path = root / table_name / f"ingest_date={batch_date}" / f"{table_name}.jsonl"
            _write_jsonl(out_path, rows)
            written[batch_date][table_name] = out_path

    return written
