# Databricks notebook source
# MAGIC %md
# MAGIC # Fest Plan Gold table
# MAGIC Reads the Bronze Fest Plan table, validates and casts its columns, then
# MAGIC replaces the Gold table without changing the source row grain.

# COMMAND ----------

import re
from typing import TYPE_CHECKING, Any

from scm.utilities.fest_plan_helpers import validate_and_prepare_fest_plan_gold

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


dbutils.widgets.text("catalog", "scm_dev")
dbutils.widgets.text("schema", "bronze_schema")
dbutils.widgets.text("target_schema", "gold_schema")
dbutils.widgets.text("target_table", "uebersicht_fest_plan")

catalog = dbutils.widgets.get("catalog").strip()
source_schema = dbutils.widgets.get("schema").strip()
target_schema = dbutils.widgets.get("target_schema").strip()
target_table = dbutils.widgets.get("target_table").strip()

IDENT = r"[A-Za-z0-9_]+"
for label, value in [
    ("catalog", catalog),
    ("schema", source_schema),
    ("target_schema", target_schema),
    ("target_table", target_table),
]:
    if not re.fullmatch(IDENT, value):
        raise ValueError(
            f"{label} must contain only letters, digits and _, got {value!r}"
        )

source_table = f"{catalog}.{source_schema}.{target_table}"
gold_table = f"{catalog}.{target_schema}.{target_table}"

source = spark.table(source_table)
gold = validate_and_prepare_fest_plan_gold(source, source_table)

gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_table)
print(f"Wrote {gold.count()} rows to {gold_table}")
