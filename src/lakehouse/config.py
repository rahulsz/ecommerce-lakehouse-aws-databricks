"""Configuration loader and schema validator for metadata-driven ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import yaml

VALID_LOAD_TYPES = {"cdc", "scd2", "append"}


@dataclass(frozen=True)
class TableConfig:
    """Validated metadata configuration for a single Lakehouse source table."""

    name: str
    domain: str
    source_format: str
    primary_keys: List[str]
    watermark_column: str
    load_type: str
    lookback_days: int = 3
    max_quarantine_pct: float = 5.0
    required_not_null: List[str] = field(default_factory=list)
    positive_columns: List[str] = field(default_factory=list)
    allowed_values: Dict[str, List[str]] = field(default_factory=dict)
    tracked_columns: List[str] = field(default_factory=list)
    amount_reconcile_column: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.primary_keys:
            raise ValueError(f"Table '{self.name}' must define at least one primary key.")
        if self.load_type not in VALID_LOAD_TYPES:
            raise ValueError(
                f"Table '{self.name}' has invalid load_type '{self.load_type}'. "
                f"Expected one of {sorted(VALID_LOAD_TYPES)}."
            )
        if self.load_type == "scd2" and not self.tracked_columns:
            raise ValueError(f"SCD2 table '{self.name}' must specify tracked_columns.")
        if not (0.0 <= self.max_quarantine_pct <= 100.0):
            raise ValueError(
                f"Table '{self.name}' max_quarantine_pct must be between 0 and 100."
            )


def load_pipeline_registry(config_path: str | Path) -> Dict[str, TableConfig]:
    """Load and validate all table definitions from the YAML registry."""
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Pipeline registry not found: {path}")

    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    tables_raw = raw.get("tables")
    if not isinstance(tables_raw, dict) or not tables_raw:
        raise ValueError("Pipeline registry must contain a non-empty 'tables' mapping.")

    registry: Dict[str, TableConfig] = {}
    for table_name, cfg in tables_raw.items():
        registry[table_name] = TableConfig(
            name=table_name,
            domain=cfg["domain"],
            source_format=cfg.get("source_format", "json"),
            primary_keys=list(cfg["primary_keys"]),
            watermark_column=cfg["watermark_column"],
            load_type=cfg["load_type"],
            lookback_days=int(cfg.get("lookback_days", 3)),
            max_quarantine_pct=float(cfg.get("max_quarantine_pct", 5.0)),
            required_not_null=list(cfg.get("required_not_null", [])),
            positive_columns=list(cfg.get("positive_columns", [])),
            allowed_values=dict(cfg.get("allowed_values", {})),
            tracked_columns=list(cfg.get("tracked_columns", [])),
            amount_reconcile_column=cfg.get("amount_reconcile_column"),
        )
    return registry
