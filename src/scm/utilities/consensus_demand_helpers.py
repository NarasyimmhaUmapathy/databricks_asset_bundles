from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


@dataclass(frozen=True)
class ConsensusDemandSchema:
    business_dimensions: tuple[str, ...]
    lag_key: tuple[str, ...]
    required_gold_columns: tuple[str, ...]
    month_numbers: Mapping[str, int]
    max_lag_months: int

    @property
    def attribute_dimensions(self) -> tuple[str, ...]:
        return tuple(
            column for column in self.business_dimensions if column not in self.lag_key
        )


_business_dimensions = (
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
)

# Identity of a forecast line across releases. The remaining business
# dimensions (customer region/group, product hierarchy) are descriptive
# attributes that are restated between releases (e.g. the March 2026 region
# reorganisation) and must not break the release-to-release comparison.
_lag_key = (
    "Customer_ID",
    "Location_ID",
    "Production_Line",
    "Product_ID",
)

CONSENSUS_DEMAND_SCHEMA = ConsensusDemandSchema(
    business_dimensions=_business_dimensions,
    lag_key=_lag_key,
    max_lag_months=5,
    required_gold_columns=(
        *_business_dimensions,
        "Kennzahl",
        "Version",
        "Szenario",
        "Monat_Jahr",
        "Menge",
        "_source_file",
        "_source_modified",
        "_ingested_at",
    ),
    month_numbers=MappingProxyType(
        {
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
    ),
)

MONTH_HEADER = re.compile(r"^([A-Za-zÄÖÜäöü]+)[ _-]+(\d{4})$")
SOURCE_FILE = re.compile(
    r"^Monthly_Consensus Demand_(.+?)_Adjusted Szenario\.xlsx$", re.IGNORECASE
)
AUTHORITATIVE_SCENARIO_PATTERN = r"^Demand .+ - (?:Adjusted|Adjuested) Szenario$"
AUTHORITATIVE_SCENARIO = re.compile(AUTHORITATIVE_SCENARIO_PATTERN)
IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")


def consensus_demand_table_names(dbutils: Any) -> tuple[str, str]:
    widgets = {
        "source_catalog": "scm_dev",
        "source_schema": "bronze_schema",
        "source_table": "monthly_consensus_demand_test",
        "target_catalog": "scm_dev",
        "target_schema": "gold_schema",
        "target_table": "monthly_consensus_demand",
    }
    for name, default in widgets.items():
        dbutils.widgets.text(name, default)

    values = {name: dbutils.widgets.get(name).strip() for name in widgets}
    for name, value in values.items():
        if not IDENTIFIER.fullmatch(value):
            raise ValueError(
                f"{name} must contain only letters, digits and _, got {value!r}"
            )

    source_name = ".".join(
        values[name] for name in ("source_catalog", "source_schema", "source_table")
    )
    target_name = ".".join(
        values[name] for name in ("target_catalog", "target_schema", "target_table")
    )
    return source_name, target_name


def parse_month(value: str, source: str) -> date:
    match = MONTH_HEADER.fullmatch(value.strip())
    if not match:
        raise ValueError(f"Invalid month/year {value!r} in {source}")
    month_number = CONSENSUS_DEMAND_SCHEMA.month_numbers.get(match.group(1).casefold())
    if month_number is None:
        raise ValueError(f"Unknown month name {match.group(1)!r} in {source}")
    return date(int(match.group(2)), month_number, 1)


def source_month(file_name: str) -> date:
    match = SOURCE_FILE.fullmatch(file_name)
    if not match:
        raise ValueError(f"Unexpected monthly workbook name {file_name!r}")
    return parse_month(match.group(1), file_name)


def is_authoritative_scenario(value: str) -> bool:
    return bool(AUTHORITATIVE_SCENARIO.fullmatch(value))


def missing_snapshot_months(snapshot_months: list[date]) -> list[date]:
    months = sorted(set(snapshot_months))
    if any(month.day != 1 for month in months):
        raise ValueError(
            "Snapshot months must be normalized to the first of each month"
        )
    if len(months) < 2:
        return []

    present = set(months)
    missing = []
    year, month = months[0].year, months[0].month
    while (year, month) < (months[-1].year, months[-1].month):
        month += 1
        if month == 13:
            year += 1
            month = 1
        candidate = date(year, month, 1)
        if candidate not in present:
            missing.append(candidate)
    return missing


def months_between(delivery_month: date, snapshot_month: date) -> int:
    if delivery_month.day != 1 or snapshot_month.day != 1:
        raise ValueError("Delivery and snapshot dates must be month-aligned")
    return (delivery_month.year - snapshot_month.year) * 12 + (
        delivery_month.month - snapshot_month.month
    )


def source_version_changed(
    source_modified: datetime, previous_source_modified: datetime | None
) -> bool:
    return (
        previous_source_modified is None or source_modified != previous_source_modified
    )


def snapshot_month_map(source_files: list[str]) -> dict[str, date]:
    return {file_name: source_month(file_name) for file_name in source_files}


def duplicate_snapshot_months(
    source_months: Mapping[str, date],
) -> dict[date, list[str]]:
    files_by_month: dict[date, list[str]] = {}
    for file_name, month in source_months.items():
        files_by_month.setdefault(month, []).append(file_name)
    return {
        month: file_names
        for month, file_names in files_by_month.items()
        if len(file_names) > 1
    }


def _quantity_totals(dataframe: DataFrame, prefix: str) -> DataFrame:
    from pyspark.sql import functions as F

    quantity = F.col("consensus_demand_qty")
    return dataframe.groupBy("snapshot_month", "delivery_month").agg(
        F.count(F.lit(1)).alias(f"{prefix}_rows"),
        F.sum(quantity).alias(f"{prefix}_sum"),
        F.sum(F.when(quantity.isNull(), 1).otherwise(0)).alias(f"{prefix}_nulls"),
        F.sum(F.when(quantity == 0, 1).otherwise(0)).alias(f"{prefix}_zeros"),
    )


def _check_quantity_reconciliation(
    before: DataFrame, after: DataFrame, source_table: str
) -> None:
    from pyspark.sql import functions as F

    before_totals = _quantity_totals(before, "before")
    after_totals = _quantity_totals(after, "after")
    mismatch = (
        before_totals.join(
            after_totals,
            on=["snapshot_month", "delivery_month"],
            how="full",
        )
        .filter(
            ~F.col("before_rows").eqNullSafe(F.col("after_rows"))
            | ~F.col("before_sum").eqNullSafe(F.col("after_sum"))
            | ~F.col("before_nulls").eqNullSafe(F.col("after_nulls"))
            | ~F.col("before_zeros").eqNullSafe(F.col("after_zeros"))
        )
        .limit(1)
        .first()
    )
    if mismatch:
        raise ValueError(
            f"Quantity reconciliation failed for {source_table}: {mismatch.asDict()!r}"
        )


def prepare_consensus_demand_gold(source: DataFrame, source_table: str) -> DataFrame:
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    missing_columns = sorted(
        set(CONSENSUS_DEMAND_SCHEMA.required_gold_columns) - set(source.columns)
    )
    if missing_columns:
        raise ValueError(
            f"Missing required columns in {source_table}: {missing_columns!r}"
        )

    if (
        source.filter(F.col("_source_file").isNull() | F.col("_ingested_at").isNull())
        .limit(1)
        .first()
    ):
        raise ValueError(f"Null source file or ingestion timestamp in {source_table}")

    source_versions = source.groupBy("_source_file").agg(
        F.max("_ingested_at").alias("_latest_ingested_at"),
        F.countDistinct("_ingested_at").alias("_source_version_count"),
    )
    latest = (
        source.join(source_versions, on="_source_file", how="inner")
        .filter(F.col("_ingested_at") == F.col("_latest_ingested_at"))
        .withColumn("source_corrected", F.col("_source_version_count") > 1)
    )

    for column in ("Kennzahl", "Version", "Szenario"):
        values = [row[column] for row in latest.select(column).distinct().collect()]
        values.sort(key=lambda value: "" if value is None else str(value))
        print(f"Distinct {column} values: {values!r}")

    measure_rows = latest.filter(
        F.col("Kennzahl") == "Consensus Demand (Customer)"
    ).filter(F.col("Version") == "Monthly S&OP")
    scenarios = [
        row["Szenario"] for row in measure_rows.select("Szenario").distinct().collect()
    ]
    excluded_scenarios = [
        value
        for value in scenarios
        if not isinstance(value, str) or not is_authoritative_scenario(value)
    ]
    if excluded_scenarios:
        print(f"Excluding non-authoritative Szenario values: {excluded_scenarios!r}")

    filtered = measure_rows.filter(
        F.col("Szenario").rlike(AUTHORITATIVE_SCENARIO_PATTERN)
    )
    if not filtered.limit(1).count():
        raise ValueError(
            f"No rows match the authoritative Consensus Demand filters in {source_table}"
        )

    invalid_metadata = (
        filtered.filter(
            F.col("_source_file").isNull()
            | F.col("_source_modified").isNull()
            | F.col("_ingested_at").isNull()
        )
        .limit(1)
        .first()
    )
    if invalid_metadata:
        raise ValueError(f"Null source lineage in filtered rows from {source_table}")

    source_files = [
        row["_source_file"]
        for row in filtered.select("_source_file").distinct().collect()
    ]
    release_months = snapshot_month_map(source_files)
    for month, file_names in duplicate_snapshot_months(release_months).items():
        print(f"WARNING: Multiple source files map to snapshot {month}: {file_names!r}")
    gaps = missing_snapshot_months(list(release_months.values()))
    if gaps:
        print(f"WARNING: Missing monthly S&OP snapshots: {gaps!r}")
    else:
        print(
            f"Snapshot coverage: {min(release_months.values())} through "
            f"{max(release_months.values())}, with no gaps"
        )

    release_rows = [(file_name, month) for file_name, month in release_months.items()]
    release_schema = T.StructType(
        [
            T.StructField("_source_file", T.StringType(), nullable=False),
            T.StructField("snapshot_month", T.DateType(), nullable=False),
        ]
    )
    release_lookup = source.sparkSession.createDataFrame(
        release_rows, schema=release_schema
    )
    staged = (
        filtered.join(F.broadcast(release_lookup), on="_source_file", how="inner")
        .withColumn(
            "_parsed_delivery_month",
            F.expr("try_cast(`Monat_Jahr` AS DATE)"),
        )
        .withColumn("_parsed_quantity", F.expr("try_cast(`Menge` AS DECIMAL(38, 10))"))
    )

    invalid_month = (
        staged.filter(
            F.col("Monat_Jahr").isNull() | F.col("_parsed_delivery_month").isNull()
        )
        .select("Monat_Jahr", "_source_file")
        .limit(1)
        .first()
    )
    if invalid_month:
        raise ValueError(
            f"Invalid Monat_Jahr in {source_table}: {invalid_month.asDict()!r}"
        )

    invalid_quantity = (
        staged.filter(F.col("Menge").isNotNull() & F.col("_parsed_quantity").isNull())
        .select("Menge", "_source_file")
        .limit(1)
        .first()
    )
    if invalid_quantity:
        raise ValueError(
            f"Non-numeric Menge in {source_table}: {invalid_quantity.asDict()!r}"
        )

    business_key = list(CONSENSUS_DEMAND_SCHEMA.business_dimensions)
    base = staged.select(
        "snapshot_month",
        F.trunc("_parsed_delivery_month", "month").alias("delivery_month"),
        *business_key,
        F.col("_parsed_quantity").alias("consensus_demand_qty"),
        F.coalesce(F.col("_parsed_quantity") < 0, F.lit(False)).alias(
            "negative_quantity"
        ),
        "Kennzahl",
        "Version",
        "Szenario",
        "_source_file",
        "_source_modified",
        "_ingested_at",
        "source_corrected",
    )

    negative_count = base.filter(F.col("negative_quantity")).count()
    if negative_count:
        examples = (
            base.filter(F.col("negative_quantity"))
            .select(
                "snapshot_month",
                "delivery_month",
                "consensus_demand_qty",
                "_source_file",
            )
            .limit(5)
            .collect()
        )
        print(
            f"WARNING: {negative_count} negative demand quantities; "
            f"examples: {[row.asDict() for row in examples]!r}"
        )

    target_key = business_key + ["snapshot_month", "delivery_month"]
    duplicate = (
        base.groupBy(*target_key).count().filter(F.col("count") > 1).limit(1).first()
    )
    if duplicate:
        raise ValueError(
            f"Duplicate target key in {source_table}: {duplicate.asDict()!r}"
        )

    lag_key = list(CONSENSUS_DEMAND_SCHEMA.lag_key)
    attribute_columns = list(CONSENSUS_DEMAND_SCHEMA.attribute_dimensions)
    lag_target_key = lag_key + ["snapshot_month", "delivery_month"]
    lag_duplicate = (
        base.groupBy(*lag_target_key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .first()
    )
    if lag_duplicate:
        raise ValueError(
            f"Duplicate lag key in {source_table}: {lag_duplicate.asDict()!r}"
        )

    # Each release plans a limited window of delivery months. Inside that window
    # a forecast line missing from the release means zero demand; outside it the
    # month was not planned yet, so no row is generated.
    release_window = base.groupBy("snapshot_month").agg(
        F.min("delivery_month").alias("_window_start"),
        F.max("delivery_month").alias("_window_end"),
        F.max("Kennzahl").alias("_release_kennzahl"),
        F.max("Version").alias("_release_version"),
        F.max("Szenario").alias("_release_szenario"),
        F.max("_source_file").alias("_release_source_file"),
        F.max("_source_modified").alias("_release_source_modified"),
        F.max("_ingested_at").alias("_release_ingested_at"),
        F.max(F.col("source_corrected").cast("int"))
        .cast("boolean")
        .alias("_release_source_corrected"),
    )
    line_months = base.select(*lag_key, "delivery_month").distinct()
    grid = line_months.join(
        F.broadcast(release_window),
        (line_months["delivery_month"] >= release_window["_window_start"])
        & (line_months["delivery_month"] <= release_window["_window_end"]),
        "inner",
    )

    # Latest attribute values per forecast line, so lines can be grouped
    # consistently across releases (e.g. by today's customer region).
    latest_attributes = (
        base.groupBy(*lag_key)
        .agg(
            F.max_by(
                F.struct(*attribute_columns),
                F.struct("snapshot_month", "delivery_month"),
            ).alias("_latest")
        )
        .select(
            *lag_key,
            *[
                F.col(f"_latest.{column}").alias(f"current_{column}")
                for column in attribute_columns
            ],
        )
    )

    missing = (
        grid.join(base.select(*lag_target_key), on=lag_target_key, how="left_anti")
        .join(latest_attributes, on=lag_key, how="inner")
        .select(
            "snapshot_month",
            "delivery_month",
            *[
                F.col(f"current_{column}").alias(column)
                if column in attribute_columns
                else F.col(column)
                for column in business_key
            ],
            F.lit(None).cast(T.DecimalType(38, 10)).alias("consensus_demand_qty"),
            F.lit(False).alias("negative_quantity"),
            F.col("_release_kennzahl").alias("Kennzahl"),
            F.col("_release_version").alias("Version"),
            F.col("_release_szenario").alias("Szenario"),
            F.col("_release_source_file").alias("_source_file"),
            F.col("_release_source_modified").alias("_source_modified"),
            F.col("_release_ingested_at").alias("_ingested_at"),
            F.col("_release_source_corrected").alias("source_corrected"),
            F.lit(True).alias("is_filled_row"),
        )
    )
    lines = (
        base.withColumn("is_filled_row", F.lit(False))
        .unionByName(missing)
        .withColumnRenamed("consensus_demand_qty", "source_qty")
        .withColumn(
            "source_qty_null",
            F.col("source_qty").isNull() & ~F.col("is_filled_row"),
        )
        # Empty source cells and filled rows stay NULL: no entry is not zero.
        .withColumn("consensus_demand_qty", F.col("source_qty"))
        .join(latest_attributes, on=lag_key, how="inner")
    )

    line_partition = lag_key + ["delivery_month"]
    w = Window.partitionBy(*line_partition).orderBy("snapshot_month")
    w_line = Window.partitionBy(*line_partition)
    max_lag = CONSENSUS_DEMAND_SCHEMA.max_lag_months
    gold = (
        lines.withColumn(
            "_previous_snapshot_month",
            F.lag("snapshot_month", 1).over(w),
        )
        .withColumn("_previous_quantity", F.lag("consensus_demand_qty", 1).over(w))
        .withColumn(
            "previous_release_qty",
            F.when(
                F.months_between("snapshot_month", "_previous_snapshot_month").cast(
                    "int"
                )
                == 1,
                F.col("_previous_quantity"),
            ).cast(T.DecimalType(38, 10)),
        )
        .withColumn(
            "delta_vs_previous_release",
            F.when(
                F.col("consensus_demand_qty").isNotNull()
                & F.col("previous_release_qty").isNotNull(),
                F.col("consensus_demand_qty") - F.col("previous_release_qty"),
            ),
        )
        .withColumn(
            "delta_pct",
            F.when(
                F.col("delta_vs_previous_release").isNotNull()
                & (F.col("previous_release_qty") != 0),
                F.col("delta_vs_previous_release") / F.col("previous_release_qty"),
            ),
        )
        .withColumn(
            "horizon_months",
            F.months_between("delivery_month", "snapshot_month").cast("int"),
        )
        .withColumn(
            "in_lag_window",
            F.col("horizon_months").between(0, max_lag),
        )
        # Number of lags 0..max_lag with a forecast value for this line and
        # delivery month (same value on every row of the line/delivery month).
        .withColumn(
            "lag_count",
            F.count(
                F.when(
                    F.col("in_lag_window") & F.col("consensus_demand_qty").isNotNull(),
                    1,
                )
            ).over(w_line),
        )
        .select(
            "snapshot_month",
            "delivery_month",
            *business_key,
            *[f"current_{column}" for column in attribute_columns],
            "consensus_demand_qty",
            "source_qty",
            "previous_release_qty",
            "delta_vs_previous_release",
            "delta_pct",
            "horizon_months",
            "in_lag_window",
            "lag_count",
            "is_filled_row",
            "source_qty_null",
            "negative_quantity",
            "Kennzahl",
            "Version",
            "Szenario",
            "_source_file",
            "_source_modified",
            "_ingested_at",
            "source_corrected",
        )
    )

    both_present = (
        F.col("consensus_demand_qty").isNotNull()
        & F.col("previous_release_qty").isNotNull()
    )
    invalid_delta = (
        gold.filter(
            (~both_present & F.col("delta_vs_previous_release").isNotNull())
            | (both_present & F.col("delta_vs_previous_release").isNull())
            | (
                F.col("delta_vs_previous_release").isNull()
                & F.col("delta_pct").isNotNull()
            )
            | ((F.col("previous_release_qty") == 0) & F.col("delta_pct").isNotNull())
            | (F.col("is_filled_row") & F.col("consensus_demand_qty").isNotNull())
            | ~F.col("lag_count").between(0, max_lag + 1)
        )
        .limit(1)
        .first()
    )
    if invalid_delta:
        raise ValueError(
            f"Invalid delta values in {source_table}: {invalid_delta.asDict()!r}"
        )

    invalid_horizon = (
        gold.filter(
            F.col("horizon_months")
            != F.months_between("delivery_month", "snapshot_month").cast("int")
        )
        .limit(1)
        .first()
    )
    if invalid_horizon:
        raise ValueError(f"Invalid horizon_months in {source_table}")

    gold_duplicate = (
        gold.groupBy(*lag_target_key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .first()
    )
    if gold_duplicate:
        raise ValueError(
            f"Duplicate lag key after gap filling in {source_table}: "
            f"{gold_duplicate.asDict()!r}"
        )

    # Observed rows must still reconcile 1:1 with the source quantities.
    observed = gold.filter(~F.col("is_filled_row")).withColumn(
        "consensus_demand_qty", F.col("source_qty")
    )
    _check_quantity_reconciliation(base, observed, source_table)
    return gold
