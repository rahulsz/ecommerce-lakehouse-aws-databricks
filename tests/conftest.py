"""Shared pytest fixtures for PySpark + Delta Lake tests."""

from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    """Provide a session-scoped SparkSession configured with Delta Lake."""
    from lakehouse.spark_session import get_spark_session

    session = get_spark_session("ecommerce-lakehouse-tests")
    yield session
    session.stop()
