# Databricks notebook source
# MAGIC %md
# MAGIC # Monthly Consensus Demand folder ingestion
# MAGIC Lists monthly Excel snapshots from SharePoint, preserves the raw workbooks,
# MAGIC and appends their forecast data in long form to a Bronze Delta table.
# MAGIC
# MAGIC Each source row retains its descriptor columns through `Szenario`. Month
# MAGIC columns are unpivoted into `Monat_Jahr` and `Menge`. Blank month cells are
# MAGIC retained as null quantities, and explicit zeros are retained as zero.
# MAGIC Processed workbooks are skipped on subsequent runs by source filename.

# COMMAND ----------

import re
import time
import unicodedata
from datetime import date
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlparse

import pandera.pyspark as pa
from pyspark.sql import functions as F
from pyspark.sql import types as T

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
folder_url = (
    f"https://{parsed_folder_url.netloc}{parsed_folder_url.path.rstrip('/')}/"
)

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

MONTH_NUMBERS = {
    "jan": 1,
    "january": 1,
    "januar": 1,
    "feb": 2,
    "february": 2,
    "februar": 2,
    "mar": 3,
    "march": 3,
    "maerz": 3,
    "märz": 3,
    "mrz": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "mai": 5,
    "jun": 6,
    "june": 6,
    "juni": 6,
    "jul": 7,
    "july": 7,
    "juli": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "september": 9,
    "oct": 10,
    "okt": 10,
    "october": 10,
    "oktober": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "dez": 12,
    "december": 12,
    "dezember": 12,
}
MONTH_HEADER = re.compile(r"^([A-Za-zÄÖÜäöü]+)[ _-]+(\d{4})$")
SOURCE_FILE = re.compile(
    r"^Monthly_Consensus Demand_(.+?)_Adjusted Szenario\.xlsx$", re.IGNORECASE
)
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


def clean_header(name: object) -> str:
    """Normalize a source descriptor header for Delta."""
    if not name:
        return "col"
    name = (
        str(name)
        .replace("\u20ac", "eur")
        .replace("\u00df", "ss")
        .replace("\u1e9e", "ss")
    )
    name = re.sub(r"(?i)^BR([12])$", r"BR_\1", name.strip())
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    name = re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_")
    return name or "col"


def unique_headers(columns: list[str]) -> list[str]:
    """Clean headers and suffix duplicates (_2, _3, ...)."""
    seen, result = set(), []
    for column in columns:
        base = clean_header(column)
        candidate, suffix = base, 1
        while candidate.lower() in seen:
            suffix += 1
            candidate = f"{base}_{suffix}"
        seen.add(candidate.lower())
        result.append(candidate)
    return result


def try_decimal(column_name: str) -> Any:
    """Parse a decimal without failing the Spark query on malformed values."""
    return F.expr(f"try_cast(`{column_name}` AS DECIMAL(38, 10))")


def parse_month(value: str, source: str) -> date:
    """Parse a month header or filename period as the first day of that month."""
    match = MONTH_HEADER.fullmatch(value.strip())
    if not match:
        raise ValueError(f"Invalid month/year {value!r} in {source}")
    month_number = MONTH_NUMBERS.get(match.group(1).casefold())
    if month_number is None:
        raise ValueError(f"Unknown month name {match.group(1)!r} in {source}")
    return date(int(match.group(2)), month_number, 1)


def source_month(file_name: str) -> date:
    match = SOURCE_FILE.fullmatch(file_name)
    if not match:
        raise ValueError(f"Unexpected monthly workbook name {file_name!r}")
    return parse_month(match.group(1), file_name)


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

already_processed = set()
if spark.catalog.tableExists(full_table):
    existing = spark.table(full_table)
    validate_output_schema(existing.limit(0), f"existing table {full_table}")
    already_processed = {
        row["_source_file"]
        for row in existing.select("_source_file").distinct().collect()
        if row["_source_file"]
    }

pending_files = [item for item in source_files if item["name"] not in already_processed]
for item in source_files:
    if item["name"] in already_processed:
        print(f"Already processed; skipping: {item['name']}")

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
        if clean_header(header).casefold() == "szenario"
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
        [source_headers[index] for index in descriptor_indices]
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

    relevant_indices = list(descriptor_indices) + [
        index for index, _ in month_columns
    ]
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
