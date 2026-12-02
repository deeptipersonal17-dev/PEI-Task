"""Shared pytest setup.

* Makes ../src importable, so tests can `import transformations`.
* Provides one SparkSession for all tests:
  - on Databricks: the notebook's existing session (also works on serverless)
  - on a laptop: a small local Spark session
"""
import os
import sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src")))


def _get_spark():
    session = SparkSession.getActiveSession()
    if session is not None:
        return session
    try:  # Databricks serverless / notebooks
        from databricks.sdk.runtime import spark as dbx_spark
        if dbx_spark is not None:
            return dbx_spark
    except Exception:
        pass
    return (SparkSession.builder.master("local[2]")
            .config("spark.sql.ansi.enabled", "true")       # strict mode, like Databricks serverless
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


@pytest.fixture(scope="session")
def spark():
    return _get_spark()
