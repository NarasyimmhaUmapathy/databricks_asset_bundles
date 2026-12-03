import re
from datetime import date

from .excel_helpers import clean_header, unique_headers


SNAPSHOT_FILENAME = re.compile(r"^\d{2}\.\d{2}\.\d{4}\.xlsx$", re.IGNORECASE)
FORECAST_MONTH_HEADER = re.compile(r"^(0[1-9]|1[0-2])\.(\d{4})$")


def is_snapshot_filename(file_name: str) -> bool:
    return bool(SNAPSHOT_FILENAME.fullmatch(file_name))


def parse_snapshot_date(file_name: str) -> date:
    if not is_snapshot_filename(file_name):
        raise ValueError(
            f"Expected a snapshot filename in DD.MM.YYYY.xlsx format, got {file_name!r}"
        )
    return date(
        int(file_name[6:10]),
        int(file_name[3:5]),
        int(file_name[0:2]),
    )


def parse_forecast_month_header(header: str) -> date:
    match = FORECAST_MONTH_HEADER.fullmatch(header.strip())
    if not match:
        raise ValueError(
            f"Expected a forecast month header in MM.YYYY format, got {header!r}"
        )
    return date(int(match.group(2)), int(match.group(1)), 1)


def find_forecast_month_columns(headers: list[object]) -> list[tuple[int, date]]:
    month_columns = []
    past_last_month = False
    for index, header in enumerate(headers):
        header_text = str(header or "").strip()
        if re.fullmatch(r"\d{1,2}\.\d{4}", header_text):
            if past_last_month:
                raise ValueError(
                    f"Forecast month appears after a trailing non-month column: "
                    f"{header_text!r}"
                )
            month_columns.append((index, parse_forecast_month_header(header_text)))
        elif month_columns:
            past_last_month = True
    return month_columns


def normalize_source_headers(headers: list[object]) -> list[str]:
    candidates = []
    for index, header in enumerate(headers):
        value = str(header or "").strip()
        if not value or re.fullmatch(r"_c\d+", value, re.IGNORECASE):
            value = f"source_column_{index + 1}"
        candidates.append(value)
    return unique_headers(candidates)


def descriptor_indexes_from_headers(
    headers: list[object], forecast_start_index: int
) -> list[int]:
    bkm_kz_index = next(
        (
            index
            for index, header in enumerate(headers[:forecast_start_index])
            if clean_header(header).casefold() == "bkm_kz"
        ),
        0,
    )
    return [
        index
        for index, header in enumerate(
            headers[bkm_kz_index:forecast_start_index], bkm_kz_index
        )
        if str(header or "").strip()
        or re.fullmatch(r"_c\d+", str(header or "").strip(), re.IGNORECASE)
    ]
