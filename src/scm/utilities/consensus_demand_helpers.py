from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from types import MappingProxyType
from typing import Any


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


def source_version_changed(
    source_modified: datetime, previous_source_modified: datetime | None
) -> bool:
    return (
        previous_source_modified is None or source_modified != previous_source_modified
    )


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
