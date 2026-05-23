"""Shared pytest fixtures. A single SparkSession is reused across the whole
test session — spinning one up is expensive (a few seconds), so we only pay
for it once."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# Make src/ importable without packaging the project.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

# Pin worker + driver Python to the same interpreter that's running pytest.
# Without this, Spark workers may pick up the system Python which can be a
# different minor version (we hit 3.14 vs 3.13 on macOS), and tasks fail with
# PYTHON_VERSION_MISMATCH.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.appName("learn-apache-spark-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
