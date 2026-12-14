# Databricks notebook source
# MAGIC %md
# MAGIC # FAI: DEV compared with the Excel hard copy
# MAGIC
# MAGIC Read-only comparison. The Excel file is a historical snapshot, not live IBP
# MAGIC data. Specify its existing Databricks-accessible path before running.
# MAGIC No tables or files are written by this notebook.

# COMMAND ----------

from typing import TYPE_CHECKING, Any

from pyspark.sql import functions as F

if TYPE_CHECKING:
    dbutils: Any
    display: Any
    spark: Any

dbutils.widgets.text("excel_path", "")
excel_path = dbutils.widgets.get("excel_path").strip()
if not excel_path:
    raise ValueError("Set excel_path to a Databricks-accessible Excel file.")

start_date = "2025-01-01"
end_date = "2026-10-01"
fact_table = "scm_dev.gold_schema.fct_fai_ekz"
source_table = "scm_dev.gold_schema.pbh_btg_report_time_structure"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Input checks
# MAGIC Source nulls are shown separately from explicit zeroes. The FAI build may
# MAGIC turn missing actual quantities into zero, so fact zeroes alone are not proof
# MAGIC that the upstream source contains zeroes.

# COMMAND ----------

source = spark.table(source_table).where(
    F.col("calendar_year_month").between(start_date, end_date)
    & F.col("value_type").isin("Actual", "RSP (into market)")
)
source_quality = (
    source.groupBy("calendar_year_month", "value_type", "planning_month_key")
    .agg(
        F.count(F.lit(1)).alias("rows"),
        F.count("engines_qty_sold").alias("non_null_quantities"),
        F.sum("engines_qty_sold").alias("quantity"),
    )
    .orderBy("calendar_year_month", "value_type", "planning_month_key")
)
display(source_quality)

fact = (
    spark.table(fact_table)
    .where(
        (F.col("business_unit") == "Engines")
        & F.col("calendar_month_date").between(start_date, end_date)
    )
    .select(
        F.col("calendar_month_date").alias("month"),
        "company_code_key",
        "customer_key",
        F.col("engine_type_ekz_key").alias("ekz_key"),
        "klu_key",
        F.col("actual_qty").alias("sales"),
        F.col("plan_lag4").alias("lag4"),
        F.col("plan_lag3").alias("lag3"),
        F.col("plan_lag2").alias("lag2"),
        F.col("plan_lag1").alias("lag1"),
    )
)
display(
    fact.groupBy("month")
    .agg(
        F.count(F.lit(1)).alias("fact_rows"),
        *[
            F.count(name).alias(f"non_null_{name}")
            for name in ("sales", "lag4", "lag3", "lag2", "lag1")
        ],
    )
    .orderBy("month")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Excel sheets
# MAGIC Sheet and column names follow the original stakeholder notebook.
# MAGIC Full outer comparisons retain unmatched keys and preserve null measures.

# COMMAND ----------


def read_excel(sheet_range):
    return spark.sql(
        """
        SELECT * FROM read_files(
          :path, format => 'excel', headerRows => 1,
          dataAddress => :sheet_range, schemaEvolutionMode => 'none'
        )
        """,
        args={"path": excel_path, "sheet_range": sheet_range},
    ).where(F.col("Month Name").isNotNull())


def excel_measure(name, alias):
    return F.col(name).cast("double").alias(alias)


def load_sheet(sheet_range, month_column, keys, lag4_column):
    frame = read_excel(sheet_range)
    result = frame.select(
        F.col(month_column).cast("date").alias("month"),
        *keys,
        excel_measure("Sales", "sales"),
        excel_measure(lag4_column, "lag4"),
        *[excel_measure(f"Lag -{lag}", f"lag{lag}") for lag in (3, 2, 1)],
    )
    return result.where(F.col("month").between(start_date, end_date))


excel_total = load_sheet("Total!A1:M100", "Month", [], "Lag -4")
excel_company = load_sheet(
    "Buchungskreise!A1:N2000",
    "Month ",
    [F.col("Company Code").cast("string").alias("company_code_key")],
    "Lag -4 ",
)
excel_customer = load_sheet(
    "Customer!A1:Q40000",
    "Month ",
    [
        F.col("Company Code").cast("string").alias("company_code_key"),
        F.col("Customer Number").cast("string").alias("customer_key"),
    ],
    "Lag -4 ",
)
excel_klu = load_sheet(
    "KLU!A1:S150000",
    "Month",
    [
        F.col("Company Code").cast("string").alias("company_code_key"),
        F.split(F.col("Customer & KLU"), "-").getItem(0).alias("customer_key"),
        F.split(F.col("Customer & KLU"), "-").getItem(1).alias("klu_key"),
    ],
    "Lag -4",
)

for label, frame in (
    ("Total", excel_total),
    ("Buchungskreise", excel_company),
    ("Customer", excel_customer),
    ("KLU", excel_klu),
):
    count = frame.count()
    print(f"{label}: {count} rows in the comparison period")
    if count == 0:
        raise ValueError(f"{label} has no rows in the comparison period.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Differences by month and key
# MAGIC Delta is DEV minus Excel. A null delta means one or both values are
# MAGIC missing; it is not treated as zero. Check the `match_status` and row counts.

# COMMAND ----------

measures = ("sales", "lag4", "lag3", "lag2", "lag1")


def aggregate(frame, keys, prefix):
    return frame.groupBy(*keys).agg(
        F.count(F.lit(1)).alias(f"{prefix}_rows"),
        *[F.sum(name).alias(f"{prefix}_{name}") for name in measures],
        *[F.count(name).alias(f"{prefix}_{name}_non_null") for name in measures],
    )


def compare(excel, keys):
    excel_agg = aggregate(excel, keys, "excel").alias("x")
    fact_agg = aggregate(fact, keys, "dev").alias("d")
    condition = F.lit(True)
    for key in keys:
        condition = condition & F.col(f"x.{key}").eqNullSafe(F.col(f"d.{key}"))
    joined = excel_agg.join(fact_agg, condition, "full")
    return joined.select(
        *[F.coalesce(F.col(f"x.{key}"), F.col(f"d.{key}")).alias(key) for key in keys],
        F.when(F.col("x.excel_rows").isNull(), F.lit("dev_only"))
        .when(F.col("d.dev_rows").isNull(), F.lit("excel_only"))
        .otherwise(F.lit("matched"))
        .alias("match_status"),
        F.col("x.excel_rows"),
        F.col("d.dev_rows"),
        *[
            column
            for name in measures
            for column in (
                F.col(f"x.excel_{name}"),
                F.col(f"d.dev_{name}"),
                (F.col(f"d.dev_{name}") - F.col(f"x.excel_{name}")).alias(
                    f"delta_{name}"
                ),
                F.col(f"x.excel_{name}_non_null"),
                F.col(f"d.dev_{name}_non_null"),
            )
        ],
    )


for label, frame, keys in (
    ("Total", excel_total, ["month"]),
    ("Company", excel_company, ["month", "company_code_key"]),
    ("Customer", excel_customer, ["month", "company_code_key", "customer_key"]),
    ("KLU", excel_klu, ["month", "company_code_key", "customer_key", "klu_key"]),
):
    print(f"Comparison: {label}")
    result = compare(frame, keys)
    display(result.orderBy(F.abs(F.col("delta_lag4")).desc_nulls_last()))
