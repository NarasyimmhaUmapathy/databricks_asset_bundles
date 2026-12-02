"""Registry of approved deterministic validators."""

from collections.abc import Callable, Mapping
from typing import Any

Validator = Callable[[Any, Mapping[str, Any]], tuple[int | None, int, str]]


class ValidatorRegistry:
    """Allow-list of executable validation functions."""

    def __init__(self) -> None:
        self._validators: dict[str, Validator] = {}

    def register(self, name: str, validator: Validator) -> None:
        if not isinstance(name, str) or not name.strip() or name in self._validators:
            raise ValueError(f"Validator name is empty or already registered: {name!r}")
        self._validators[name] = validator

    def get(self, name: str) -> Validator:
        try:
            return self._validators[name]
        except KeyError as error:
            raise ValueError(f"Unknown validator {name!r}; no code will be generated") from error

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._validators))


def _string_list(params: Mapping[str, Any], key: str, validator_name: str) -> list[str]:
    value = params.get(key)
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(item, str) or not item.strip() for item in value)
        or len(value) != len(set(value))
    ):
        raise ValueError(
            f"{validator_name} requires '{key}' to be a non-empty list "
            "of unique, non-empty strings"
        )
    return value


def _required_columns(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    expected = _string_list(params, "columns", "required_columns")
    missing = sorted(set(expected) - set(dataframe.columns))
    return len(expected), len(missing), (
        f"Missing columns: {missing}" if missing else "All required columns are present"
    )


def _not_null(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    from pyspark.sql import functions as F

    columns = _string_list(params, "columns", "not_null")
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(f"not_null references missing columns: {missing}")

    row_count = dataframe.count()
    expressions = [
        F.sum(F.when(F.col(name).isNull(), 1).otherwise(0)).alias(f"nulls_{index}")
        for index, name in enumerate(columns)
    ]
    row = dataframe.agg(*expressions).first()
    failures = sum(int(value or 0) for value in row)
    checked = row_count * len(columns)
    return checked, failures, f"Null cells found across {len(columns)} column(s): {failures}"


def _unique(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    from pyspark.sql import functions as F

    columns = _string_list(params, "columns", "unique")
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(f"unique references missing columns: {missing}")

    duplicate_groups = dataframe.groupBy(*columns).count().filter(F.col("count") > 1)
    duplicate_rows = duplicate_groups.agg(
        F.sum(F.col("count") - 1).alias("duplicate_rows")
    ).first()["duplicate_rows"]
    failures = int(duplicate_rows or 0)
    return dataframe.count(), failures, f"Duplicate rows beyond the first occurrence: {failures}"


def _allowed_values(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    from pyspark.sql import functions as F

    column = params.get("column")
    values = params.get("values")
    if (
        not isinstance(column, str)
        or not column.strip()
        or not isinstance(values, list)
        or not values
    ):
        raise ValueError("allowed_values requires 'column' and a non-empty 'values' list")
    if any(value is None or isinstance(value, (dict, list)) for value in values):
        raise ValueError("allowed_values entries must be non-null scalar values")
    if column not in dataframe.columns:
        raise ValueError(f"allowed_values references missing column {column!r}")

    failures = dataframe.filter(
        F.col(column).isNotNull() & ~F.col(column).isin(values)
    ).count()
    return dataframe.count(), failures, f"Values outside approved set: {failures}"


def build_default_registry() -> ValidatorRegistry:
    """Create the initial allow-list of reviewed validators."""
    registry = ValidatorRegistry()
    registry.register("required_columns", _required_columns)
    registry.register("not_null", _not_null)
    registry.register("unique", _unique)
    registry.register("allowed_values", _allowed_values)
    return registry
