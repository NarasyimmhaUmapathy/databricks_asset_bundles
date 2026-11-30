# Databricks notebook source
# MAGIC %md
# MAGIC # Fest Plan Gold table
# MAGIC Reads the Bronze Fest Plan table, validates and casts its columns, then
# MAGIC replaces the Gold table without changing the source row grain.

# COMMAND ----------

import re
from typing import TYPE_CHECKING, Any

from pyspark.sql import functions as F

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
required_columns = [
    "Month",
    "Order_Type",
    "Region",
    "Motoren",
    "_source_file",
    "_source_modified",
    "_ingested_at",
]
allowed_order_types = ["Fixed Orders", "Forecast", "PREL-Orders"]

source = spark.table(source_table)
missing_columns = sorted(set(required_columns) - set(source.columns))
unexpected_columns = sorted(set(source.columns) - set(required_columns))
if missing_columns or unexpected_columns:
    raise ValueError(
        f"Unexpected Bronze schema for {source_table}: "
        f"missing={missing_columns!r}, unexpected={unexpected_columns!r}"
    )
if source.limit(1).count() == 0:
    raise RuntimeError(f"Bronze table {source_table} is empty; Gold was not replaced")

staged = (
    source.select(*required_columns)
    # Bronze infers MM.YYYY cells as decimals such as 1.2026, not dates.
    .withColumn(
        "_gold_month_number",
        F.expr(
            "try_cast(regexp_extract(CAST(`Month` AS STRING), "
            "'^([0-9]{1,2})[.]([0-9]{4})$', 1) AS INT)"
        ),
    )
    .withColumn(
        "_gold_month_year",
        F.expr(
            "try_cast(regexp_extract(CAST(`Month` AS STRING), "
            "'^([0-9]{1,2})[.]([0-9]{4})$', 2) AS INT)"
        ),
    )
    .withColumn(
        "_gold_month",
        F.when(
            F.col("_gold_month_number").between(1, 12)
            & F.col("_gold_month_year").between(1, 9999),
            F.make_date(
                F.col("_gold_month_year"),
                F.col("_gold_month_number"),
                F.lit(1),
            ),
        ),
    )
    .withColumn("_gold_order_type", F.col("Order_Type").cast("string"))
    .withColumn("_gold_region", F.col("Region").cast("string"))
    .withColumn(
        "_gold_motoren_decimal",
        F.expr("try_cast(`Motoren` AS DECIMAL(38, 18))"),
    )
    .withColumn(
        "_gold_source_modified",
        F.expr("try_cast(`_source_modified` AS TIMESTAMP)"),
    )
    .withColumn(
        "_gold_ingested_at",
        F.expr("try_cast(`_ingested_at` AS TIMESTAMP)"),
    )
)

for source_column, staged_column in [
    ("_source_modified", "_gold_source_modified"),
    ("_ingested_at", "_gold_ingested_at"),
]:
    invalid_value = (
        staged.filter(F.col(source_column).isNotNull() & F.col(staged_column).isNull())
        .select(source_column)
        .limit(1)
        .collect()
    )
    if invalid_value:
        raise ValueError(
            f"{source_table}.{source_column} contains a value that cannot be cast "
            f"to its Gold type: {invalid_value[0][source_column]!r}"
        )

invalid_month = (
    staged.filter(
        F.col("Month").isNotNull()
        & (
            F.col("_gold_month_number").isNull()
            | F.col("_gold_month_year").isNull()
            | ~F.col("_gold_month_number").between(1, 12)
            | ~F.col("_gold_month_year").between(1, 9999)
        )
    )
    .select("Month")
    .limit(1)
    .collect()
)
if invalid_month:
    raise ValueError(
        f"{source_table}.Month must use the MM.YYYY format with a valid month "
        f"and year; found {invalid_month[0]['Month']!r}"
    )

invalid_motoren = (
    staged.filter(
        F.col("Motoren").isNotNull()
        & (
            F.col("_gold_motoren_decimal").isNull()
            | (
                F.col("_gold_motoren_decimal")
                != F.floor(F.col("_gold_motoren_decimal"))
            )
            | ~F.col("_gold_motoren_decimal").between(-2147483648, 2147483647)
        )
    )
    .select("Motoren")
    .distinct()
    .limit(10)
    .collect()
)
if invalid_motoren:
    values = [row["Motoren"] for row in invalid_motoren]
    raise ValueError(
        f"{source_table}.Motoren must contain whole numbers within the INT range; "
        f"invalid values include {values!r}"
    )

invalid_order_types = (
    staged.filter(
        F.col("_gold_order_type").isNotNull()
        & ~F.col("_gold_order_type").isin(allowed_order_types)
    )
    .select("_gold_order_type")
    .distinct()
    .limit(10)
    .collect()
)
if invalid_order_types:
    values = [row["_gold_order_type"] for row in invalid_order_types]
    raise ValueError(
        f"{source_table}.Order_Type contains unsupported values: {values!r}; "
        f"allowed values are {allowed_order_types!r}"
    )

gold = staged.select(
    F.col("_gold_month").alias("Month"),
    F.col("_gold_order_type").alias("Order_Type"),
    F.col("_gold_region").alias("Region"),
    F.col("_gold_motoren_decimal").cast("int").alias("Motoren"),
    F.col("_source_file").cast("string").alias("_source_file"),
    F.col("_gold_source_modified").alias("_source_modified"),
    F.col("_gold_ingested_at").alias("_ingested_at"),
)

gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_table)
print(f"Wrote {gold.count()} rows to {gold_table}")
