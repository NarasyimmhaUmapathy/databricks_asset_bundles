"""
Gold table of the Monthly Consensus Demand releases.

One row per monthly S&OP release (snapshot_month), delivery month and forecast line,
built from the bronze SharePoint workbook rows. Releases are compared on a stable
forecast-line key, so restated attributes (e.g. the March 2026 region reorganisation)
don't break the release-to-release comparison. Empty source cells and forecast lines
missing from a release stay NULL: no entry is not zero.

Mirrors de-datafactory-scm src/scm/consensus_demand_scm/tables.py. PySpark is imported
inside the functions so the unit tests run without a Spark installation.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

# Relative imports: the notebooks import this as scm.utilities, the tests as
# src.scm.utilities.
from .column_comments import COLUMN_COMMENTS
from .comment_utilities import apply_column_comments
from .consensus_demand_helpers import (
    AUTHORITATIVE_SCENARIO_PATTERN,
    CONSENSUS_DEMAND_SCHEMA,
    duplicate_snapshot_months,
    is_authoritative_scenario,
    missing_snapshot_months,
    source_month,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

COMMENTS_KEY = "monthly_consensus_demand"
MEASURE = "Consensus Demand (Customer)"
VERSION = "Monthly S&OP"
LINEAGE_COLUMNS = ("_source_file", "_source_modified", "_ingested_at")

_BUSINESS_DIMENSIONS = CONSENSUS_DEMAND_SCHEMA.business_dimensions
_LAG_KEY = CONSENSUS_DEMAND_SCHEMA.lag_key
_ATTRIBUTES = CONSENSUS_DEMAND_SCHEMA.attribute_dimensions
_MAX_LAG = CONSENSUS_DEMAND_SCHEMA.max_lag_months
_LAG_TARGET_KEY = [*_LAG_KEY, "snapshot_month", "delivery_month"]

GOLD_COLUMNS = (
    "snapshot_month",
    "delivery_month",
    *_BUSINESS_DIMENSIONS,
    *[f"current_{column}" for column in _ATTRIBUTES],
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
    *LINEAGE_COLUMNS,
    "source_corrected",
)


def _first_row(df: DataFrame, condition):
    return df.filter(condition).limit(1).first()


def _first_duplicate(df: DataFrame, key: list[str]):
    from pyspark.sql import functions as F

    return df.groupBy(*key).count().filter(F.col("count") > 1).limit(1).first()


def _latest_source_versions(source: DataFrame, source_table: str) -> DataFrame:
    """Keep the latest ingestion of each source file; flag files ingested more than once."""
    from pyspark.sql import functions as F

    required = set(CONSENSUS_DEMAND_SCHEMA.required_gold_columns)
    missing_columns = sorted(required - set(source.columns))
    if missing_columns:
        raise ValueError(
            f"Missing required columns in {source_table}: {missing_columns!r}"
        )
    if _first_row(
        source, F.col("_source_file").isNull() | F.col("_ingested_at").isNull()
    ):
        raise ValueError(f"Null source file or ingestion timestamp in {source_table}")

    versions = source.groupBy("_source_file").agg(
        F.max("_ingested_at").alias("_latest_ingested_at"),
        F.countDistinct("_ingested_at").alias("_source_version_count"),
    )
    return (
        source.join(versions, on="_source_file", how="inner")
        .filter(F.col("_ingested_at") == F.col("_latest_ingested_at"))
        .withColumn("source_corrected", F.col("_source_version_count") > 1)
    )


def _authoritative_rows(latest: DataFrame, source_table: str, logger) -> DataFrame:
    """Consensus Demand (Customer) rows of Monthly S&OP and the adjusted scenario only."""
    from pyspark.sql import functions as F

    measure_rows = latest.filter(
        (F.col("Kennzahl") == MEASURE) & (F.col("Version") == VERSION)
    )
    scenarios = [
        row["Szenario"] for row in measure_rows.select("Szenario").distinct().collect()
    ]
    excluded = sorted(
        str(value)
        for value in scenarios
        if not isinstance(value, str) or not is_authoritative_scenario(value)
    )
    if excluded:
        logger.info(
            f"[CONSENSUS_DEMAND] Excluding non-authoritative Szenario values: {excluded!r}"
        )

    filtered = measure_rows.filter(
        F.col("Szenario").rlike(AUTHORITATIVE_SCENARIO_PATTERN)
    )
    if not filtered.limit(1).count():
        raise ValueError(
            f"No rows match the authoritative Consensus Demand filters in {source_table}"
        )
    if _first_row(filtered, F.col("_source_modified").isNull()):
        raise ValueError(f"Null source lineage in filtered rows from {source_table}")
    return filtered


def _release_lookup(filtered: DataFrame, logger) -> DataFrame:
    """Map each source file to its release month (from the file name) and log gaps."""
    from pyspark.sql import types as T

    source_files = [
        row["_source_file"]
        for row in filtered.select("_source_file").distinct().collect()
    ]
    release_months = {file_name: source_month(file_name) for file_name in source_files}

    for month, file_names in duplicate_snapshot_months(release_months).items():
        logger.warning(
            f"[CONSENSUS_DEMAND] Multiple source files map to snapshot {month}: "
            f"{file_names!r}"
        )
    gaps = missing_snapshot_months(list(release_months.values()))
    if gaps:
        logger.warning(f"[CONSENSUS_DEMAND] Missing monthly S&OP snapshots: {gaps!r}")
    else:
        logger.info(
            f"[CONSENSUS_DEMAND] Snapshot coverage {min(release_months.values())} "
            f"through {max(release_months.values())}, with no gaps"
        )

    schema = T.StructType(
        [
            T.StructField("_source_file", T.StringType(), nullable=False),
            T.StructField("snapshot_month", T.DateType(), nullable=False),
        ]
    )
    return filtered.sparkSession.createDataFrame(
        list(release_months.items()), schema=schema
    )


def _observed_rows(
    filtered: DataFrame, releases: DataFrame, source_table: str, logger
) -> DataFrame:
    """Typed release rows (delivery month, decimal quantity), one row per target key."""
    from pyspark.sql import functions as F

    staged = (
        filtered.join(F.broadcast(releases), on="_source_file", how="inner")
        .withColumn("_parsed_delivery_month", F.expr("try_cast(`Monat_Jahr` AS DATE)"))
        .withColumn("_parsed_quantity", F.expr("try_cast(`Menge` AS DECIMAL(38, 10))"))
    )
    invalid_month = _first_row(
        staged,
        F.col("Monat_Jahr").isNull() | F.col("_parsed_delivery_month").isNull(),
    )
    if invalid_month:
        raise ValueError(
            f"Invalid Monat_Jahr in {source_table}: {invalid_month['Monat_Jahr']!r}"
        )
    invalid_quantity = _first_row(
        staged, F.col("Menge").isNotNull() & F.col("_parsed_quantity").isNull()
    )
    if invalid_quantity:
        raise ValueError(
            f"Non-numeric Menge in {source_table}: {invalid_quantity['Menge']!r}"
        )

    observed = staged.select(
        "snapshot_month",
        F.trunc("_parsed_delivery_month", "month").alias("delivery_month"),
        *_BUSINESS_DIMENSIONS,
        F.col("_parsed_quantity").alias("consensus_demand_qty"),
        F.coalesce(F.col("_parsed_quantity") < 0, F.lit(False)).alias(
            "negative_quantity"
        ),
        "Kennzahl",
        "Version",
        "Szenario",
        *LINEAGE_COLUMNS,
        "source_corrected",
    )

    negative_count = observed.filter(F.col("negative_quantity")).count()
    if negative_count:
        logger.warning(
            f"[CONSENSUS_DEMAND] {negative_count} negative demand quantities are kept "
            "and flagged"
        )

    for key, label in (
        ([*_BUSINESS_DIMENSIONS, "snapshot_month", "delivery_month"], "target key"),
        (_LAG_TARGET_KEY, "lag key"),
    ):
        duplicate = _first_duplicate(observed, key)
        if duplicate:
            raise ValueError(
                f"Duplicate {label} in {source_table}: {duplicate.asDict()!r}"
            )
    return observed


def _latest_attributes(observed: DataFrame) -> DataFrame:
    """Attribute values of each forecast line in its latest release (current_*)."""
    from pyspark.sql import functions as F

    latest = F.max_by(
        F.struct(*_ATTRIBUTES), F.struct("snapshot_month", "delivery_month")
    )
    return (
        observed.groupBy(*_LAG_KEY)
        .agg(latest.alias("_latest"))
        .select(
            *_LAG_KEY,
            *[
                F.col(f"_latest.{column}").alias(f"current_{column}")
                for column in _ATTRIBUTES
            ],
        )
    )


def _missing_line_rows(observed: DataFrame, latest_attributes: DataFrame) -> DataFrame:
    """
    NULL-quantity rows for forecast lines missing from a release, inside that
    release's delivery window. Outside the window the month was not planned yet, so no
    row is generated. Missing lines take their latest attributes and the release's
    lineage columns.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    release_columns = ("Kennzahl", "Version", "Szenario", *LINEAGE_COLUMNS)
    release_window = observed.groupBy("snapshot_month").agg(
        F.min("delivery_month").alias("_window_start"),
        F.max("delivery_month").alias("_window_end"),
        *[F.max(column).alias(f"_release_{column}") for column in release_columns],
        F.max(F.col("source_corrected").cast("int"))
        .cast("boolean")
        .alias("_release_source_corrected"),
    )
    line_months = observed.select(*_LAG_KEY, "delivery_month").distinct()
    grid = line_months.join(
        F.broadcast(release_window),
        line_months["delivery_month"].between(
            release_window["_window_start"], release_window["_window_end"]
        ),
        "inner",
    )
    return (
        grid.join(
            observed.select(*_LAG_TARGET_KEY), on=_LAG_TARGET_KEY, how="left_anti"
        )
        .join(latest_attributes, on=list(_LAG_KEY), how="inner")
        .select(
            "snapshot_month",
            "delivery_month",
            *[
                F.col(f"current_{column}").alias(column)
                if column in _ATTRIBUTES
                else F.col(column)
                for column in _BUSINESS_DIMENSIONS
            ],
            F.lit(None).cast(T.DecimalType(38, 10)).alias("consensus_demand_qty"),
            F.lit(False).alias("negative_quantity"),
            *[F.col(f"_release_{column}").alias(column) for column in release_columns],
            F.col("_release_source_corrected").alias("source_corrected"),
            F.lit(True).alias("is_filled_row"),
        )
    )


def _with_release_comparison(lines: DataFrame) -> DataFrame:
    """Previous-release quantity, deltas, horizon and lag_count per line and month."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    line_partition = [*_LAG_KEY, "delivery_month"]
    by_release = Window.partitionBy(*line_partition).orderBy("snapshot_month")
    by_line = Window.partitionBy(*line_partition)
    qty = F.col("consensus_demand_qty")
    previous_qty = F.col("previous_release_qty")
    delta = F.col("delta_vs_previous_release")
    previous_snapshot = F.lag("snapshot_month", 1).over(by_release)
    is_consecutive_release = F.months_between("snapshot_month", previous_snapshot) == 1

    return (
        lines.withColumn(
            "previous_release_qty",
            F.when(
                is_consecutive_release,
                F.lag("consensus_demand_qty", 1).over(by_release),
            ).cast(T.DecimalType(38, 10)),
        )
        .withColumn(
            "delta_vs_previous_release",
            F.when(qty.isNotNull() & previous_qty.isNotNull(), qty - previous_qty),
        )
        .withColumn(
            "delta_pct",
            F.when(delta.isNotNull() & (previous_qty != 0), delta / previous_qty),
        )
        .withColumn(
            "horizon_months",
            F.months_between("delivery_month", "snapshot_month").cast("int"),
        )
        .withColumn("in_lag_window", F.col("horizon_months").between(0, _MAX_LAG))
        # Number of lags 0.._MAX_LAG with a forecast value; the same on every row of a
        # forecast line and delivery month.
        .withColumn(
            "lag_count",
            F.count(F.when(F.col("in_lag_window") & qty.isNotNull(), 1)).over(by_line),
        )
    )


def _quantity_totals(df: DataFrame, prefix: str) -> DataFrame:
    from pyspark.sql import functions as F

    qty = F.col("consensus_demand_qty")
    return df.groupBy("snapshot_month", "delivery_month").agg(
        F.count(F.lit(1)).alias(f"{prefix}_rows"),
        F.sum(qty).alias(f"{prefix}_sum"),
        F.count_if(qty.isNull()).alias(f"{prefix}_nulls"),
        F.count_if(qty == 0).alias(f"{prefix}_zeros"),
    )


def _validate_gold(gold: DataFrame, observed: DataFrame, source_table: str) -> None:
    """Fail on inconsistent deltas or lag_count, duplicate lag keys, or observed rows
    that no longer reconcile with bronze."""
    from pyspark.sql import functions as F

    qty = F.col("consensus_demand_qty")
    previous_qty = F.col("previous_release_qty")
    delta = F.col("delta_vs_previous_release")
    both_present = qty.isNotNull() & previous_qty.isNotNull()
    invalid = _first_row(
        gold,
        (~both_present & delta.isNotNull())
        | (both_present & delta.isNull())
        | (delta.isNull() & F.col("delta_pct").isNotNull())
        | ((previous_qty == 0) & F.col("delta_pct").isNotNull())
        | (F.col("is_filled_row") & qty.isNotNull())
        | ~F.col("lag_count").between(0, _MAX_LAG + 1),
    )
    if invalid:
        raise ValueError(
            f"Invalid delta or lag_count values in {source_table}: {invalid.asDict()!r}"
        )

    duplicate = _first_duplicate(gold, _LAG_TARGET_KEY)
    if duplicate:
        raise ValueError(
            f"Duplicate lag key after gap filling in {source_table}: "
            f"{duplicate.asDict()!r}"
        )

    # Observed rows must still reconcile 1:1 with the source quantities per release
    # and delivery month.
    before = _quantity_totals(observed, "before")
    after = _quantity_totals(gold.filter(~F.col("is_filled_row")), "after")
    differs = [
        ~F.col(f"before_{m}").eqNullSafe(F.col(f"after_{m}"))
        for m in ("rows", "sum", "nulls", "zeros")
    ]
    mismatch = _first_row(
        before.join(after, on=["snapshot_month", "delivery_month"], how="full"),
        differs[0] | differs[1] | differs[2] | differs[3],
    )
    if mismatch:
        raise ValueError(
            f"Quantity reconciliation failed for {source_table}: {mismatch.asDict()!r}"
        )


def prepare_consensus_demand_gold(
    source: DataFrame, source_table: str, logger
) -> DataFrame:
    """Validated gold rows from the bronze table; raises ValueError on invalid data."""
    from pyspark.sql import functions as F

    latest = _latest_source_versions(source, source_table)
    filtered = _authoritative_rows(latest, source_table, logger)
    releases = _release_lookup(filtered, logger)
    observed = _observed_rows(filtered, releases, source_table, logger)
    latest_attributes = _latest_attributes(observed)

    lines = (
        observed.withColumn("is_filled_row", F.lit(False))
        .unionByName(_missing_line_rows(observed, latest_attributes))
        .withColumn("source_qty", F.col("consensus_demand_qty"))
        .withColumn(
            "source_qty_null", F.col("source_qty").isNull() & ~F.col("is_filled_row")
        )
        .join(latest_attributes, on=list(_LAG_KEY), how="inner")
    )
    gold = _with_release_comparison(lines).select(*GOLD_COLUMNS)
    _validate_gold(gold, observed, source_table)
    return gold


def build_consensus_demand_gold(spark, source_table: str, gold_table: str, logger):
    """Overwrite the gold table from bronze, then reapply its column comments."""
    logger.debug(f"[CONSENSUS_DEMAND] Reading '{source_table}'")
    gold = prepare_consensus_demand_gold(
        spark.read.table(source_table), source_table, logger
    )

    try:
        logger.debug(f"[CONSENSUS_DEMAND] Writing '{gold_table}'")
        (
            gold.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(gold_table)
        )
        logger.info(f"[CONSENSUS_DEMAND] Done writing '{gold_table}'")
    except Exception as e:
        logger.error(
            f"[CONSENSUS_DEMAND] Failed to write '{gold_table}': {e}", exc_info=True
        )
        raise RuntimeError(f"[CONSENSUS_DEMAND] Failed to write '{gold_table}'") from e

    # The overwrite replaces the schema and with it any column comments, so reapply
    # them on every run.
    apply_column_comments(spark, logger, gold_table, COLUMN_COMMENTS[COMMENTS_KEY])
