"""Registry of approved deterministic validators."""

from collections.abc import Callable, Mapping
from typing import Any

Validator = Callable[[Any, Mapping[str, Any]], tuple[int | None, int, str]]


class ValidatorRegistry:
    def __init__(self) -> None:
        self._validators: dict[str, Validator] = {}

    def register(self, name: str, validator: Validator) -> None:
        if not name or name in self._validators:
            raise ValueError(f"Validator name is empty or already registered: {name!r}")
        self._validators[name] = validator

    def get(self, name: str) -> Validator:
        try:
            return self._validators[name]
        except KeyError as error:
            raise ValueError(
                f"Unknown validator {name!r}; no code will be generated"
            ) from error

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._validators))


def _required_columns(
    dataframe: Any, params: Mapping[str, Any]
) -> tuple[int, int, str]:
    expected = params.get("columns")
    if (
        not isinstance(expected, list)
        or not expected
        or not all(isinstance(x, str) for x in expected)
    ):
        raise ValueError("required_columns requires a non-empty 'columns' list")
    missing = sorted(set(expected) - set(dataframe.columns))
    return (
        len(expected),
        len(missing),
        f"Missing columns: {missing}"
        if missing
        else "All required columns are present",
    )


def _not_null(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    from pyspark.sql import functions as F

    columns = params.get("columns")
    if (
        not isinstance(columns, list)
        or not columns
        or not all(isinstance(x, str) for x in columns)
    ):
        raise ValueError("not_null requires a non-empty 'columns' list")
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(f"not_null references missing columns: {missing}")
    checked = dataframe.count() * len(columns)
    failures = sum(dataframe.filter(F.col(name).isNull()).count() for name in columns)
    return (
        checked,
        failures,
        f"Null values found across {len(columns)} column(s): {failures}",
    )


def _unique(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    columns = params.get("columns")
    if (
        not isinstance(columns, list)
        or not columns
        or not all(isinstance(x, str) for x in columns)
    ):
        raise ValueError("unique requires a non-empty 'columns' list")
    missing = sorted(set(columns) - set(dataframe.columns))
    if missing:
        raise ValueError(f"unique references missing columns: {missing}")
    duplicate_groups = dataframe.groupBy(*columns).count().filter("count > 1")
    failures = duplicate_groups.count()
    return dataframe.count(), failures, f"Duplicate key groups found: {failures}"


def _allowed_values(dataframe: Any, params: Mapping[str, Any]) -> tuple[int, int, str]:
    from pyspark.sql import functions as F

    column = params.get("column")
    values = params.get("values")
    if not isinstance(column, str) or not isinstance(values, list) or not values:
        raise ValueError(
            "allowed_values requires 'column' and a non-empty 'values' list"
        )
    if column not in dataframe.columns:
        raise ValueError(f"allowed_values references missing column {column!r}")
    failures = dataframe.filter(
        F.col(column).isNotNull() & ~F.col(column).isin(values)
    ).count()
    return dataframe.count(), failures, f"Values outside approved set: {failures}"


def build_default_registry() -> ValidatorRegistry:
    registry = ValidatorRegistry()
    registry.register("required_columns", _required_columns)
    registry.register("not_null", _not_null)
    registry.register("unique", _unique)
    registry.register("allowed_values", _allowed_values)
    return registry
