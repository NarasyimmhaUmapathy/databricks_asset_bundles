# Databricks notebook source
# MAGIC %md
# MAGIC # Max Kapa Rote Ampeln workbook ingestion
# MAGIC Reads staged workbooks, validates each new monthly snapshot, and
# MAGIC appends the `Sheet1` worksheet in long format. The filename date identifies
# MAGIC the snapshot; each month header identifies a forecast period.

# COMMAND ----------

import hashlib
import re
from datetime import date
from functools import reduce
from typing import TYPE_CHECKING, Any

from pyspark.sql import functions as F
from pyspark.sql import types as T

from scm.utilities.max_kapa_helpers import (
    descriptor_indexes_from_headers,
    find_forecast_month_columns,
    is_snapshot_filename,
    normalize_source_headers,
    parse_snapshot_date,
)

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


dbutils.widgets.text("catalog", "scm_dev")
dbutils.widgets.text("schema", "bronze_schema")
dbutils.widgets.text("landing_schema", "gold_schema")
dbutils.widgets.text("landing_volume", "max_rote_ampeln_kapa")
dbutils.widgets.text("target_table", "max_kapa_rote_ampeln")

catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
landing_schema = dbutils.widgets.get("landing_schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
target_table = dbutils.widgets.get("target_table").strip()

IDENT = r"[A-Za-z0-9_]+"
for label, value in [
    ("catalog", catalog),
    ("schema", schema),
    ("landing_schema", landing_schema),
    ("landing_volume", landing_volume),
    ("target_table", target_table),
]:
    if not re.fullmatch(IDENT, value):
        raise ValueError(
            f"{label} must contain only letters, digits and _, got {value!r}"
        )

source_table = f"{catalog}.{schema}.{target_table}"
volume_root = f"/Volumes/{catalog}/{landing_schema}/{landing_volume}"
staging_dir = f"{volume_root}/landing_zone/daily/sharepoint/max_rote_ampeln_kapa"
landing_dir = (
    f"{volume_root}/landing_zone/daily/sharepoint/"
    f"{target_table}/{date.today().isoformat()}"
)

DECIMAL = T.DecimalType(38, 10)
CORE_OUTPUT_TYPES = [
    ("snapshot_date", T.DateType()),
    ("forecast_month", T.DateType()),
    ("forecast_value", DECIMAL),
    ("_source_file", T.StringType()),
    ("_source_hash", T.StringType()),
    ("_staged_modified", T.TimestampType()),
    ("_ingested_at", T.TimestampType()),
]
CORE_OUTPUT_COLUMNS = [name for name, _ in CORE_OUTPUT_TYPES]

print(f"Staging folder:    {staging_dir}")
print(f"Target table:      {source_table}")
print(f"Landing volume:    {volume_root}")

# COMMAND ----------


def decimal_value(column_name: str) -> Any:
    return F.expr(f"try_cast(`{column_name}` AS DECIMAL(38, 10))")


def output_schema_description(dataframe: Any) -> list[tuple[str, str]]:
    return [(field.name, field.dataType.simpleString()) for field in dataframe.schema]


expected_core_schema = {
    name: data_type.simpleString() for name, data_type in CORE_OUTPUT_TYPES
}

# The target table is also the file-level idempotency ledger. A snapshot date
# already present with a different SHA-256 is rejected, never silently replaced.
processed_snapshots: dict[date, tuple[str, str]] = {}
if spark.catalog.tableExists(source_table):
    existing = spark.table(source_table)
    existing_schema = dict(output_schema_description(existing))
    if any(
        existing_schema.get(name) != data_type
        for name, data_type in expected_core_schema.items()
    ):
        raise ValueError(
            f"Target table {source_table} does not have the required long-format "
            f"metadata schema: {existing_schema!r}"
        )
    non_core_types = {
        name: data_type
        for name, data_type in existing_schema.items()
        if name not in expected_core_schema and data_type != "string"
    }
    if non_core_types:
        raise ValueError(
            f"Target table {source_table} has non-string source columns; "
            f"manual schema review is required: {non_core_types!r}"
        )
    for row in (
        existing.select("snapshot_date", "_source_file", "_source_hash")
        .distinct()
        .collect()
    ):
        snapshot_date = row["snapshot_date"]
        details = (row["_source_file"], row["_source_hash"])
        if snapshot_date in processed_snapshots:
            if processed_snapshots[snapshot_date] != details:
                raise ValueError(
                    f"Target table {source_table} already contains conflicting "
                    f"source metadata for snapshot {snapshot_date}"
                )
        else:
            processed_snapshots[snapshot_date] = details

try:
    dbutils.fs.ls(staging_dir)
except Exception as error:
    raise FileNotFoundError(
        f"Staging folder not found or inaccessible: {staging_dir}"
    ) from error

listed_files = (
    spark.read.format("binaryFile")
    .load(staging_dir)
    .select("path", "modificationTime", "length")
    .collect()
)
if not listed_files:
    raise FileNotFoundError(f"No files found in the staging folder: {staging_dir}")

source_files = []
for item in listed_files:
    file_name = item["path"].rstrip("/").rsplit("/", 1)[-1]
    if file_name.startswith("~$") or not file_name.lower().endswith(".xlsx"):
        continue
    if not is_snapshot_filename(file_name):
        print(f"Skipping workbook with unexpected filename: {file_name}")
        continue
    source_files.append(
        {
            "path": item["path"],
            "name": file_name,
            "snapshot_date": parse_snapshot_date(file_name),
            "modified": item["modificationTime"],
            "length": item["length"],
        }
    )

if not source_files:
    raise FileNotFoundError(
        f"No DD.MM.YYYY.xlsx snapshot workbooks found in {staging_dir}"
    )
source_files.sort(key=lambda item: (item["snapshot_date"], item["name"]))

snapshot_dates = [item["snapshot_date"] for item in source_files]
if len(snapshot_dates) != len(set(snapshot_dates)):
    raise ValueError(
        "Multiple workbooks for the same report date were found; "
        "resolve the duplicate files before ingestion"
    )

try:
    dbutils.fs.ls(volume_root)
except Exception as error:
    raise FileNotFoundError(
        f"Landing volume not found or inaccessible: {volume_root}"
    ) from error
dbutils.fs.mkdirs(landing_dir)

pending_files = []
for item in source_files:
    workbook = (
        spark.read.format("binaryFile")
        .load(item["path"])
        .select("content", "modificationTime", "length")
        .first()
    )
    if workbook is None or workbook["content"] is None:
        raise FileNotFoundError(f"Staged workbook is not accessible: {item['path']}")
    content = bytes(workbook["content"])
    item["content"] = content
    item["modified"] = workbook["modificationTime"]
    item["length"] = workbook["length"]
    item["source_hash"] = hashlib.sha256(content).hexdigest()

    previous = processed_snapshots.get(item["snapshot_date"])
    if previous:
        if previous[1] != item["source_hash"]:
            raise ValueError(
                f"Changed workbook detected for report date "
                f"{item['snapshot_date']}: {item['name']} differs from the "
                f"previously ingested {previous[0]}. Changed snapshots require "
                "manual handling and will not be appended or overwritten."
            )
        print(f"Already ingested unchanged snapshot; skipping: {item['name']}")
        continue
    pending_files.append(item)

if not pending_files:
    dbutils.notebook.exit("NO_NEW_FILES: all available snapshots were processed")

# COMMAND ----------

for item in pending_files:
    file_name = item["name"]
    landing_file = f"{landing_dir}/{file_name}"
    with open(landing_file, "wb") as workbook_file:
        workbook_file.write(item["content"])
    print(f"Saved source workbook: {landing_file} ({item['length']} bytes)")

    source_df = (
        spark.read.format("excel")
        .option("headerRows", 1)
        .option("inferColumnTypes", False)
        .option("dataAddress", "Sheet1!A1:AZ100000")
        .load(landing_file)
    )
    source_headers = list(source_df.columns)
    month_columns = find_forecast_month_columns(source_headers)

    if not month_columns:
        raise ValueError(f"No forecast-month columns found in {file_name}")
    first_month_index = month_columns[0][0]
    descriptor_indexes = descriptor_indexes_from_headers(
        source_headers, first_month_index
    )
    normalized_headers = normalize_source_headers(source_headers)
    descriptor_names = [normalized_headers[index] for index in descriptor_indexes]
    if not descriptor_indexes:
        raise ValueError(
            f"No source columns found before forecast months in {file_name}"
        )
    reserved_columns = set(descriptor_names).intersection(CORE_OUTPUT_COLUMNS)
    if reserved_columns:
        raise ValueError(
            f"Source headers in {file_name} conflict with output metadata columns: "
            f"{sorted(reserved_columns)!r}"
        )

    month_dates = [month_date for _, month_date in month_columns]
    if len(month_dates) != len(set(month_dates)):
        raise ValueError(f"Duplicate forecast-month headers in {file_name}")
    if month_dates != sorted(month_dates):
        raise ValueError(f"Forecast-month columns are not chronological in {file_name}")

    temporary_columns = [f"_source_col_{index}" for index in range(len(source_headers))]
    renamed_df = source_df.toDF(*temporary_columns)

    relevant_indexes = descriptor_indexes + [index for index, _ in month_columns]
    nonempty_source_row = reduce(
        lambda left, right: left | right,
        [
            F.col(temporary_columns[index]).isNotNull()
            & (F.trim(F.col(temporary_columns[index]).cast("string")) != "")
            for index in relevant_indexes
        ],
        F.lit(False),
    )
    rows = renamed_df.filter(nonempty_source_row)
    if rows.limit(1).count() == 0:
        raise ValueError(f"No data rows found in {file_name}")

    error_checks = []
    for index in relevant_indexes:
        raw_value = F.trim(F.col(temporary_columns[index]).cast("string"))
        error_checks.append(
            F.when(
                raw_value.rlike(
                    r"(?i)^(ERROR:|#(REF!|DIV/0!|VALUE!|N/A|NAME\?|NUM!|NULL!))"
                ),
                F.struct(
                    F.lit(source_headers[index]).alias("column"),
                    raw_value.alias("value"),
                ),
            )
        )
    excel_error = (
        rows.select(F.explode(F.array(*error_checks)).alias("_error"))
        .filter(F.col("_error").isNotNull())
        .limit(1)
        .first()
    )
    if excel_error:
        raise ValueError(
            f"Excel error value in {file_name}, column "
            f"{excel_error['_error']['column']!r}: "
            f"{excel_error['_error']['value']!r}"
        )

    formula_text_checks = []
    for index in relevant_indexes:
        column_name = source_headers[index]
        raw_value = F.trim(F.col(temporary_columns[index]).cast("string"))
        formula_text_checks.append(
            F.when(
                raw_value.rlike(r"(?i)^=?(IF|COUNTIF|COUNTIFS|SUM|VLOOKUP)\("),
                F.struct(
                    F.lit(column_name).alias("column"),
                    raw_value.alias("value"),
                ),
            )
        )
    formula_text = (
        rows.select(F.explode(F.array(*formula_text_checks)).alias("_formula"))
        .filter(F.col("_formula").isNotNull())
        .limit(1)
        .first()
    )
    if formula_text:
        raise ValueError(
            f"Excel formula text was returned instead of a calculated value in "
            f"{file_name}, column {formula_text['_formula']['column']!r}: "
            f"{formula_text['_formula']['value']!r}"
        )

    numeric_errors = []
    for index, _ in month_columns:
        source_column = temporary_columns[index]
        raw_value = F.trim(F.col(source_column).cast("string"))
        numeric_errors.append(
            F.when(
                (raw_value != "") & decimal_value(source_column).isNull(),
                F.struct(
                    F.lit(source_headers[index]).alias("column"),
                    raw_value.alias("value"),
                ),
            )
        )
    invalid_numeric = (
        rows.select(F.explode(F.array(*numeric_errors)).alias("_invalid"))
        .filter(F.col("_invalid").isNotNull())
        .limit(1)
        .first()
    )
    if invalid_numeric:
        raise ValueError(
            f"Non-numeric measure in {file_name}, column "
            f"{invalid_numeric['_invalid']['column']!r}: "
            f"{invalid_numeric['_invalid']['value']!r}"
        )

    source_fields = [
        F.col(temporary_columns[index]).cast("string").alias(normalized_headers[index])
        for index in descriptor_indexes
    ]

    forecast_values = F.array(
        *[
            F.struct(
                F.lit(month_date).cast(T.DateType()).alias("forecast_month"),
                F.when(
                    F.col(temporary_columns[index]).isNull()
                    | (F.trim(F.col(temporary_columns[index]).cast("string")) == ""),
                    F.lit(None).cast(DECIMAL),
                )
                .otherwise(decimal_value(temporary_columns[index]))
                .alias("forecast_value"),
            )
            for index, month_date in month_columns
        ]
    )
    long_df = (
        rows.select(
            *source_fields,
            F.lit(item["snapshot_date"]).cast(T.DateType()).alias("snapshot_date"),
            F.explode(forecast_values).alias("_forecast"),
        )
        .select(
            *descriptor_names,
            "snapshot_date",
            F.col("_forecast.forecast_month").alias("forecast_month"),
            F.col("_forecast.forecast_value").alias("forecast_value"),
        )
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_source_hash", F.lit(item["source_hash"]))
        .withColumn("_staged_modified", F.lit(item["modified"]).cast("timestamp"))
        .withColumn("_ingested_at", F.current_timestamp())
        .select(*descriptor_names, *CORE_OUTPUT_COLUMNS)
    )

    actual_schema = output_schema_description(long_df)
    expected_schema = [(name, "string") for name in descriptor_names] + [
        (name, data_type.simpleString()) for name, data_type in CORE_OUTPUT_TYPES
    ]
    if actual_schema != expected_schema:
        raise TypeError(
            f"Unexpected output schema for {file_name}: "
            f"expected {expected_schema!r}, got {actual_schema!r}"
        )

    if spark.catalog.tableExists(source_table):
        existing_source_columns = [
            field.name
            for field in spark.table(source_table).schema
            if field.name not in expected_core_schema
        ]
        for column_name in existing_source_columns:
            if column_name not in long_df.columns:
                long_df = long_df.withColumn(
                    column_name, F.lit(None).cast(T.StringType())
                )
        long_df = long_df.select(
            *[name for name in long_df.columns if name not in expected_core_schema],
            *CORE_OUTPUT_COLUMNS,
        )

    row_count = long_df.count()
    if row_count == 0:
        raise ValueError(f"No rows produced from {file_name}")
    long_df.write.option("mergeSchema", "true").mode("append").saveAsTable(source_table)
    processed_snapshots[item["snapshot_date"]] = (
        file_name,
        item["source_hash"],
    )
    print(
        f"Appended {file_name}: {row_count} long-format rows across "
        f"{len(month_columns)} forecast months"
    )

print(
    f"Finished: appended {len(pending_files)} new snapshot(s); "
    f"the unchanged snapshots were skipped."
)
