# Databricks notebook source
# MAGIC %pip install pytest --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import sys

import pytest

sys.dont_write_bytecode = True  # don't write .pyc files into the workspace folders

# forget previously imported versions, so edits to the .py files are always picked up
for name in list(sys.modules):
    if name in ("transformations", "conftest") or name.startswith("test_"):
        del sys.modules[name]

tests_dir = os.path.join(os.getcwd(), "tests")   # this notebook sits next to the tests/ folder
exit_code = pytest.main([tests_dir, "-v", "-p", "no:cacheprovider", "-rs"])
assert exit_code == 0, f"pytest failed (exit code {exit_code}) - see the output above"