# Databricks notebook source
# MAGIC %md
# MAGIC # Monthly Consensus Demand folder ingestion
# MAGIC Lists monthly Excel snapshots from SharePoint, preserves the raw workbooks,
# MAGIC and appends their forecast data in long form to a Bronze Delta table.
# MAGIC
# MAGIC Each source row retains its descriptor columns through `Szenario`. Month
# MAGIC columns are unpivoted into `Monat_Jahr` and `Menge`. Blank month cells are
# MAGIC retained as null quantities, and explicit zeros are retained as zero.
# MAGIC Unchanged source versions are skipped; a changed file is appended as a correction.

# COMMAND ----------

import re
from datetime import date
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlparse

import pandera.pyspark as pa
from pyspark.sql import functions as F
from pyspark.sql import types as T

from scm.utilities.consensus_demand_helpers import (
    SOURCE_FILE,
    parse_month,
    source_month,
    source_version_changed,
)
from scm.utilities.excel_helpers import clean_header, unique_headers

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


dbutils.widgets.text("catalog", "scm_dev")
dbutils.widgets.text("schema", "bronze_schema")
dbutils.widgets.text("landing_volume", "scm")
dbutils.widgets.text("connection", "scm_sharepoint")
dbutils.widgets.text("folder_url", "")
dbutils.widgets.text("data_address", "Details!A1:AR100000")
dbutils.widgets.text("header_rows", "1")
dbutils.widgets.text("target_table", "")


catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
connection_name = dbutils.widgets.get("connection").strip()
raw_folder_url = dbutils.widgets.get("folder_url").strip()
data_address = dbutils.widgets.get("data_address").strip()
header_rows = int(dbutils.widgets.get("header_rows").strip() or "1")
target_table = dbutils.widgets.get("target_table").strip()

IDENT = r"[A-Za-z0-9_]+"
for label, value in [
    ("catalog", catalog),
    ("schema", schema),
    ("landing_volume", landing_volume),
    ("target_table", target_table),
]:
    if not re.fullmatch(IDENT, value):
        raise ValueError(
            f"{label} must contain only letters, digits and _, got {value!r}"
        )
if not re.fullmatch(r"[A-Za-z0-9_-]+", connection_name):
    raise ValueError(f"Invalid connection name {connection_name!r}")

parsed_folder_url = urlparse(raw_folder_url)
if (
    parsed_folder_url.scheme != "https"
    or not parsed_folder_url.netloc.endswith(".sharepoint.com")
    or parsed_folder_url.query
    or parsed_folder_url.path.lower().endswith("allitems.aspx")
):
    raise ValueError(
        "folder_url must be a direct https://<tenant>.sharepoint.com/... folder path, "
        "not a SharePoint AllItems.aspx browser page"
    )
folder_url = f"https://{parsed_folder_url.netloc}{parsed_folder_url.path.rstrip('/')}/"

full_table = f"{catalog}.{schema}.{target_table}"
volume_root = f"/Volumes/{catalog}/{schema}/{landing_volume}"
landing_dir = (
    f"{volume_root}/landing_zone/daily/sharepoint/"
    f"{target_table}/{date.today().isoformat()}"
)

print(f"SharePoint folder: {folder_url}")
print(f"Connection:        {connection_name}")
print(f"Sheet/range:       {data_address}")
print(f"Target table:      {full_table}")
print(f"Landing directory: {landing_dir}")

# COMMAND ----------

EXPECTED_DESCRIPTOR_COLUMNS = [
    "Customer_Region",
    "Customer_Sub_Region",
    "Customer_Group",
    "Customer_ID",
    "Location_ID",
    "Production_Line",
    "Product_Family",
    "Engine_Type",
    "EKZ",
    "Product_ID",
    "Business_Unit",
    "BR_1",
    "BR_2",
    "Kennzahl",
    "Version",
    "Szenario",
]

OUTPUT_SCHEMA = pa.DataFrameSchema(
    {
        **{
            name: pa.Column(T.StringType(), nullable=True)
            for name in EXPECTED_DESCRIPTOR_COLUMNS
        },
        "Monat_Jahr": pa.Column(T.DateType(), nullable=False),
        "Menge": pa.Column(T.DecimalType(38, 10), nullable=True),
        "_source_file": pa.Column(T.StringType(), nullable=False),
        "_source_modified": pa.Column(T.TimestampType(), nullable=False),
        "_ingested_at": pa.Column(T.TimestampType(), nullable=False),
    },
    strict=True,
)


def try_decimal(column_name: str) -> Any:
    """Parse a decimal without failing the Spark query on malformed values."""
    return F.expr(f"try_cast(`{column_name}` AS DECIMAL(38, 10))")


def validate_output_schema(dataframe: Any, description: str) -> Any:
    """Validate column order and schema, reporting Pandera's collected errors."""
    expected_columns = list(OUTPUT_SCHEMA.columns)
    if dataframe.columns != expected_columns:
        raise ValueError(
            f"Column order mismatch for {description}: "
            f"expected {expected_columns!r}, got {dataframe.columns!r}"
        )
    validated = OUTPUT_SCHEMA.validate(dataframe)
    errors = validated.pandera.errors
    if errors:
        raise ValueError(f"Pandera validation failed for {description}: {errors!r}")
    return validated


# Folder listing and source metadata (the binary content is not selected here).
listed_files = (
    spark.read.format("binaryFile")
    .option("databricks.connection", connection_name)
    .load(folder_url)
    .select("path", "modificationTime", "length")
    .collect()
)
if not listed_files:
    raise FileNotFoundError(
        f"No files found or folder is not accessible via '{connection_name}': "
        f"{folder_url}"
    )

source_files = []
for item in listed_files:
    source_path = item["path"]
    file_name = unquote(urlparse(source_path).path.rstrip("/").rsplit("/", 1)[-1])
    if file_name.startswith("~$") or not file_name.lower().endswith(".xlsx"):
        continue
    if not SOURCE_FILE.fullmatch(file_name):
        print(f"Skipping non-monthly workbook: {file_name}")
        continue
    source_files.append(
        {
            "path": source_path,
            "name": file_name,
            "period": source_month(file_name),
            "modified": item["modificationTime"],
        }
    )

if not source_files:
    raise FileNotFoundError(
        f"No matching Monthly_Consensus Demand workbooks found in {folder_url}"
    )
source_files.sort(key=lambda item: (item["period"], item["name"]))

existing_source_modified = {}
if spark.catalog.tableExists(full_table):
    existing = spark.table(full_table)
    validate_output_schema(existing.limit(0), f"existing table {full_table}")
    existing_source_modified = {
        row["_source_file"]: row["_source_modified"]
        for row in existing.groupBy("_source_file")
        .agg(F.max_by("_source_modified", "_ingested_at").alias("_source_modified"))
        .collect()
        if row["_source_file"]
    }

pending_files = [
    item
    for item in source_files
    if source_version_changed(
        item["modified"], existing_source_modified.get(item["name"])
    )
]
for item in source_files:
    previous_modified = existing_source_modified.get(item["name"])
    if not source_version_changed(item["modified"], previous_modified):
        print(f"Unchanged source version; skipping: {item['name']}")
    elif previous_modified is not None:
        print(
            f"Corrected source detected; appending replacement version: {item['name']}"
        )

if not pending_files:
    dbutils.notebook.exit("NO_NEW_FILES: all matching workbooks were processed")

try:
    dbutils.fs.ls(volume_root)
except Exception as error:
    raise FileNotFoundError(
        f"Landing volume not found or not accessible: {volume_root}"
    ) from error
dbutils.fs.mkdirs(landing_dir)

# COMMAND ----------

for item in pending_files:
    file_name = item["name"]
    raw = (
        spark.read.format("binaryFile")
        .option("databricks.connection", connection_name)
        .load(item["path"])
        .select("content")
        .first()
    )
    if raw is None or raw["content"] is None:
        raise FileNotFoundError(
            f"File is not accessible via '{connection_name}': {item['path']}"
        )

    landing_file = f"{landing_dir}/{file_name}"
    with open(landing_file, "wb") as workbook_file:
        workbook_file.write(raw["content"])
    print(f"Saved raw workbook: {landing_file} ({item['name']})")

    reader = (
        spark.read.format("excel")
        .option("headerRows", header_rows)
        .option("inferColumnTypes", False)
        .option("dataAddress", data_address)
    )
    source_df = reader.load(landing_file)
    source_headers = source_df.columns

    scenario_indices = [
        index
        for index, header in enumerate(source_headers)
        if clean_header(header, normalize_br_columns=True).casefold() == "szenario"
    ]
    if len(scenario_indices) != 1:
        raise ValueError(
            f"Expected exactly one Szenario column in {file_name}, "
            f"found {len(scenario_indices)}"
        )
    scenario_index = scenario_indices[0]
    if scenario_index == 0:
        raise ValueError(f"No descriptor columns found before Szenario in {file_name}")
    descriptor_indices = range(scenario_index + 1)
    descriptor_names = unique_headers(
        [source_headers[index] for index in descriptor_indices],
        normalize_br_columns=True,
    )
    if descriptor_names != EXPECTED_DESCRIPTOR_COLUMNS:
        raise ValueError(
            f"Unexpected descriptor schema in {file_name}: {descriptor_names!r}"
        )

    month_columns = []
    for index in range(scenario_index + 1, len(source_headers)):
        header = str(source_headers[index] or "").strip()
        if not header or header.casefold().startswith("_c"):
            continue
        try:
            month_date = parse_month(header, file_name)
        except ValueError as error:
            raise ValueError(
                f"Unexpected column after Szenario in {file_name}: {header!r}"
            ) from error
        month_columns.append((index, month_date))

    if not month_columns:
        raise ValueError(f"No month columns found after Szenario in {file_name}")
    month_dates = [month_date for _, month_date in month_columns]
    if len(set(month_dates)) != len(month_dates):
        raise ValueError(f"Duplicate month headers in {file_name}")
    if month_dates != sorted(month_dates):
        raise ValueError(f"Month columns are not in chronological order in {file_name}")
    if source_df.limit(1).count() == 0:
        raise ValueError(f"No data rows found in {file_name}")

    temporary_columns = [f"_source_col_{index}" for index in range(len(source_headers))]
    renamed_df = source_df.toDF(*temporary_columns)

    relevant_indices = list(descriptor_indices) + [index for index, _ in month_columns]
    excel_error_cells = []
    for index in relevant_indices:
        column_name = temporary_columns[index]
        raw_value = F.col(column_name).cast("string")
        excel_error_cells.append(
            F.when(
                F.trim(raw_value).rlike(r"(?i)^ERROR:"),
                F.struct(
                    F.lit(str(source_headers[index])).alias("column"),
                    raw_value.alias("value"),
                ),
            )
        )
    excel_error = (
        renamed_df.select(F.explode(F.array(*excel_error_cells)).alias("_error"))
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

    invalid_month_cells = []
    for index, _ in month_columns:
        column_name = temporary_columns[index]
        raw_value = F.col(column_name)
        trimmed_value = F.trim(raw_value.cast("string"))
        invalid_month_cells.append(
            F.when(
                raw_value.isNotNull()
                & (trimmed_value != "")
                & try_decimal(column_name).isNull(),
                F.struct(
                    F.lit(str(source_headers[index])).alias("column"),
                    raw_value.cast("string").alias("value"),
                ),
            )
        )
    invalid_month_value = (
        renamed_df.select(F.explode(F.array(*invalid_month_cells)).alias("_invalid"))
        .filter(F.col("_invalid").isNotNull())
        .limit(1)
        .first()
    )
    if invalid_month_value:
        raise ValueError(
            f"Non-numeric forecast quantity in {file_name}, column "
            f"{invalid_month_value['_invalid']['column']!r}: "
            f"{invalid_month_value['_invalid']['value']!r}"
        )

    month_values = F.array(
        *[
            F.struct(
                F.lit(month_date).cast("date").alias("Monat_Jahr"),
                try_decimal(temporary_columns[index]).alias("Menge"),
            )
            for index, month_date in month_columns
        ]
    )
    long_df = renamed_df.select(
        *[
            F.col(temporary_columns[index])
            .cast(T.StringType())
            .alias(descriptor_names[index])
            for index in descriptor_indices
        ],
        F.explode(month_values).alias("_month_quantity"),
    ).select(
        *[F.col(name) for name in descriptor_names],
        F.col("_month_quantity.Monat_Jahr").alias("Monat_Jahr"),
        F.col("_month_quantity.Menge").alias("Menge"),
    )

    long_df = (
        long_df.withColumn("_source_file", F.lit(file_name))
        .withColumn("_source_modified", F.lit(item["modified"]).cast("timestamp"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    long_df = validate_output_schema(long_df, f"workbook {file_name}")
    long_df.write.mode("append").saveAsTable(full_table)
    print(
        f"Appended {file_name}: {len(month_columns)} months "
        f"({month_dates[0]} through {month_dates[-1]})"
    )

print(
    f"Finished: processed {len(pending_files)} new workbook(s); "
    f"skipped {len(source_files) - len(pending_files)} previously processed workbook(s)"
)
