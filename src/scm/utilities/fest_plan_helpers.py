from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


REQUIRED_FEST_PLAN_COLUMNS = (
    "Month",
    "Order_Type",
    "Region",
    "Motoren",
    "_source_file",
    "_source_modified",
    "_ingested_at",
)
ALLOWED_ORDER_TYPES = ("Fixed Orders", "Forecast", "PREL-Orders")


def validate_and_prepare_fest_plan_gold(
    source: DataFrame, source_table: str
) -> DataFrame:
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    missing_columns = sorted(set(REQUIRED_FEST_PLAN_COLUMNS) - set(source.columns))
    unexpected_columns = sorted(set(source.columns) - set(REQUIRED_FEST_PLAN_COLUMNS))
    if missing_columns or unexpected_columns:
        raise ValueError(
            f"Unexpected Bronze schema for {source_table}: "
            f"missing={missing_columns!r}, unexpected={unexpected_columns!r}"
        )

    timestamp_columns = ("_source_modified", "_ingested_at")
    invalid_timestamp_types = {
        name: source.schema[name].dataType.simpleString()
        for name in timestamp_columns
        if not isinstance(source.schema[name].dataType, T.TimestampType)
    }
    if invalid_timestamp_types:
        raise TypeError(
            f"Expected timestamp columns in {source_table}, "
            f"got {invalid_timestamp_types!r}"
        )

    staged = (
        source.select(*REQUIRED_FEST_PLAN_COLUMNS)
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
        .withColumn(
            "_gold_motoren_decimal",
            F.expr("try_cast(`Motoren` AS DECIMAL(38, 18))"),
        )
    )

    invalid_month = F.col("Month").isNotNull() & (
        F.col("_gold_month_number").isNull()
        | F.col("_gold_month_year").isNull()
        | ~F.col("_gold_month_number").between(1, 12)
        | ~F.col("_gold_month_year").between(1, 9999)
    )
    invalid_motoren = F.col("Motoren").isNotNull() & (
        F.col("_gold_motoren_decimal").isNull()
        | (F.col("_gold_motoren_decimal") != F.floor(F.col("_gold_motoren_decimal")))
        | ~F.col("_gold_motoren_decimal").between(-2147483648, 2147483647)
    )
    order_type = F.col("Order_Type").cast("string")
    invalid_order_type = order_type.isNotNull() & ~order_type.isin(
        list(ALLOWED_ORDER_TYPES)
    )

    validation_error = (
        F.when(
            invalid_month,
            F.struct(
                F.lit("Month").alias("column"),
                F.col("Month").cast("string").alias("value"),
                F.lit("must use MM.YYYY with a valid month and year").alias("rule"),
            ),
        )
        .when(
            invalid_motoren,
            F.struct(
                F.lit("Motoren").alias("column"),
                F.col("Motoren").cast("string").alias("value"),
                F.lit("must be a whole number within the INT range").alias("rule"),
            ),
        )
        .when(
            invalid_order_type,
            F.struct(
                F.lit("Order_Type").alias("column"),
                order_type.alias("value"),
                F.lit(f"must be one of {list(ALLOWED_ORDER_TYPES)!r}").alias("rule"),
            ),
        )
    )
    validation = (
        staged.select(validation_error.alias("_error"))
        .agg(
            F.count(F.lit(1)).alias("_row_count"),
            F.first("_error", ignorenulls=True).alias("_error"),
        )
        .first()
    )
    # A global aggregate always returns one row; the check narrows Row | None for mypy.
    if validation is None or validation["_row_count"] == 0:
        raise RuntimeError(
            f"Bronze table {source_table} is empty; Gold was not replaced"
        )
    if validation["_error"] is not None:
        error = validation["_error"]
        raise ValueError(
            f"{source_table}.{error['column']} {error['rule']}; "
            f"found {error['value']!r}"
        )

    return staged.select(
        F.col("_gold_month").alias("Month"),
        order_type.alias("Order_Type"),
        F.col("Region").cast("string").alias("Region"),
        F.col("_gold_motoren_decimal").cast("int").alias("Motoren"),
        F.col("_source_file").cast("string").alias("_source_file"),
        F.col("_source_modified"),
        F.col("_ingested_at"),
    )
