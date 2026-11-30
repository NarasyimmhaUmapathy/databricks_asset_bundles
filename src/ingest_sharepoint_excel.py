# Databricks notebook source
# MAGIC %md
# MAGIC # SharePoint Excel ingestion (fest_plan_poc bundle)
# MAGIC Loads one Excel sheet from SharePoint into a bronze Delta table (full overwrite), running as the bundle's `run_as` service principal.
# MAGIC
# MAGIC 1. **Change check**: reads only the file metadata through the UC connection and exits if the file is unchanged since the last load (`_source_modified`).
# MAGIC 2. **Download**: copies the `.xlsx` into the landing volume (same `binaryFile` read the scm bundle uses for Master Montage).
# MAGIC 3. **Load**: reads the sheet from the landing volume and overwrites the target table.
# MAGIC
# MAGIC `file_url`: the browser address-bar URL (`/:x:/r/.../_layouts/15/Doc.aspx?sourcedoc=...&file=<name>.xlsx`) or a direct path (`.../Shared%20Documents/.../<name>.xlsx`). Teams sharing links (`/:x:/t/...`) are rejected.

# COMMAND ----------

import re
import time
import unicodedata
from datetime import date
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, unquote, urlparse

from excel_column_selection import parse_excel_column_selection
from pyspark.sql import functions as F

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


dbutils.widgets.text("catalog", "scm_dev")
dbutils.widgets.text("schema", "bronze_schema")
dbutils.widgets.text("landing_volume", "scm")
dbutils.widgets.text("connection", "scm_sharepoint")
dbutils.widgets.text("file_url", "")
dbutils.widgets.text("data_address", "")
dbutils.widgets.text("header_rows", "1")
dbutils.widgets.text("target_table", "")
dbutils.widgets.text("source_columns", "")
dbutils.widgets.text("expected_data_columns", "")
dbutils.widgets.dropdown("force_reload", "false", ["false", "true"])


catalog = dbutils.widgets.get("catalog").strip()
schema = dbutils.widgets.get("schema").strip()
landing_volume = dbutils.widgets.get("landing_volume").strip()
connection_name = dbutils.widgets.get("connection").strip()
raw_url = dbutils.widgets.get("file_url").strip()
data_address = dbutils.widgets.get("data_address").strip()
header_rows = int(dbutils.widgets.get("header_rows").strip() or "1")
target_table = dbutils.widgets.get("target_table").strip()
source_columns_spec = dbutils.widgets.get("source_columns").strip()
expected_data_columns_text = dbutils.widgets.get("expected_data_columns").strip()
force_reload = dbutils.widgets.get("force_reload") == "true"
if expected_data_columns_text and not re.fullmatch(
    r"[1-9][0-9]*", expected_data_columns_text
):
    raise ValueError("expected_data_columns must be a positive integer when provided")
expected_data_columns = (
    int(expected_data_columns_text) if expected_data_columns_text else None
)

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
if not re.fullmatch(r"[A-Za-z0-9_\-]+", connection_name):
    raise ValueError(f"Invalid connection name {connection_name!r}")

# --- validate file_url ---
EXCEL_EXT = (".xlsx", ".xlsm", ".xls")
parsed = urlparse(raw_url)
if parsed.scheme != "https" or not parsed.netloc.endswith(".sharepoint.com"):
    raise ValueError(
        f"file_url must be an https://<tenant>.sharepoint.com/... URL, got {raw_url!r}"
    )
if re.match(r"^/:[a-z]:/r/", parsed.path) and parsed.path.endswith(
    "/_layouts/15/Doc.aspx"
):
    # Address-bar link (same format as Master_Montage in the scm bundle): keep the full URL, sourcedoc is required
    file_name = (parse_qs(parsed.query).get("file") or [""])[0]
    file_url = raw_url
elif re.match(r"^/:[a-z]:/", parsed.path):
    raise ValueError(
        "file_url is a Teams/SharePoint sharing link (/:x:/t/... or similar), which the connector cannot read. "
        "Open the file in Excel for the web and copy the browser address bar URL (/:x:/r/.../Doc.aspx?sourcedoc=...)."
    )
else:
    file_name = unquote(parsed.path.rsplit("/", 1)[-1])
    file_url = f"https://{parsed.netloc}{parsed.path}"  # drop ?web=1 etc.
if not file_name.lower().endswith(EXCEL_EXT):
    raise ValueError(
        f"file_url must point to an Excel file (.xlsx/.xlsm/.xls), got file name {file_name!r}"
    )

full_table = f"{catalog}.{schema}.{target_table}"
volume_root = f"/Volumes/{catalog}/{schema}/{landing_volume}"
landing_dir = f"{volume_root}/landing_zone/daily/sharepoint/{target_table}/{date.today().isoformat()}"

print(f"File:         {file_name}")
print(f"Connection:   {connection_name}")
print(f"Sheet/range:  {data_address or '(first sheet)'}")
print(f"Target table: {full_table}")
print(f"Landing dir:  {landing_dir}")
print(f"Force reload: {force_reload}")

# COMMAND ----------

# Change check: metadata only (content column is not selected)
meta = (
    spark.read.format("binaryFile")
    .option("databricks.connection", connection_name)
    .load(file_url)
    .select("path", "modificationTime", "length")
    .collect()
)
if not meta:
    raise FileNotFoundError(
        f"File not found or not accessible via '{connection_name}': {file_name}"
    )

source_modified = meta[0]["modificationTime"]
previous_modified = None
if spark.catalog.tableExists(full_table):
    existing = spark.table(full_table)
    if "_source_modified" in existing.columns:
        previous_modified = existing.agg(F.max("_source_modified")).first()[0]

changed = (
    force_reload or previous_modified is None or source_modified > previous_modified
)
print(f"SharePoint last modified: {source_modified}  ({meta[0]['length']} bytes)")
print(f"Last loaded version:      {previous_modified}")
print(f"Reload needed:            {changed}")

dbutils.jobs.taskValues.set(key="changed", value=bool(changed))
if not changed:
    dbutils.notebook.exit("UNCHANGED: file not modified since last load")

# COMMAND ----------

# Download the workbook into the landing volume
try:
    dbutils.fs.ls(volume_root)
except Exception as e:
    raise FileNotFoundError(
        f"Landing volume not found or not accessible: {volume_root}"
    ) from e

raw = (
    spark.read.format("binaryFile")
    .option("databricks.connection", connection_name)
    .load(file_url)
    .select("content")
    .first()["content"]
)
dbutils.fs.mkdirs(landing_dir)
landing_file = f"{landing_dir}/{target_table}_{int(time.time())}.xlsx"
with open(landing_file, "wb") as f:
    f.write(raw)
print(f"Saved {len(raw)} bytes to {landing_file}")
dbutils.jobs.taskValues.set(key="landing_file", value=landing_file)

# COMMAND ----------


def clean_header(name: object) -> str:
    """Normalize a column header for Delta."""
    if not name:
        return "col"
    name = (
        str(name)
        .replace("\u20ac", "eur")
        .replace("\u00df", "ss")
        .replace("\u1e9e", "ss")
    )
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    name = re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_")
    return name or "col"


def unique_headers(columns: list[str]) -> list[str]:
    """Clean headers and suffix duplicates (_2, _3, ...)."""
    seen, result = set(), []
    for c in columns:
        base = clean_header(c)
        candidate, i = base, 1
        while candidate.lower() in seen:
            i += 1
            candidate = f"{base}_{i}"
        seen.add(candidate.lower())
        result.append(candidate)
    return result


reader = (
    spark.read.format("excel")
    .option("headerRows", header_rows)
    .option("inferColumnTypes", True)
)
if data_address:
    reader = reader.option("dataAddress", data_address)

df = reader.load(landing_file)
selected_indexes = parse_excel_column_selection(
    len(df.columns), source_columns_spec, expected_data_columns
)
if source_columns_spec:
    source_headers = df.columns
    temporary_columns = [f"_source_col_{i}" for i in range(len(source_headers))]
    df = df.toDF(*temporary_columns).select(
        *[temporary_columns[i] for i in selected_indexes]
    )
    df = df.toDF(*[source_headers[i] for i in selected_indexes])
df = df.toDF(*unique_headers(df.columns)).na.drop(how="all")
df = (
    df.withColumn("_source_file", F.lit(file_name))
    .withColumn("_source_modified", F.lit(source_modified).cast("timestamp"))
    .withColumn("_ingested_at", F.current_timestamp())
)

df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_table)

loaded = spark.table(full_table)
row_count = loaded.count()
data_column_count = len(loaded.columns) - 3
print(f"Loaded {row_count} rows, {data_column_count} data columns into {full_table}")
if row_count == 0:
    raise RuntimeError(
        f"{full_table} is empty after load - check data_address / header_rows"
    )
