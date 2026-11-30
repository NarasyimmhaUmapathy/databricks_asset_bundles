import re


def parse_excel_column_selection(
    source_column_count: int,
    selection: str,
    expected_column_count: int | None = None,
) -> list[int]:
    if source_column_count < 0:
        raise ValueError("source_column_count cannot be negative")

    if selection.strip():
        indexes = []
        for token in selection.split(","):
            match = re.fullmatch(r"\s*([A-Za-z]+)(?:\s*:\s*([A-Za-z]+))?\s*", token)
            if not match:
                raise ValueError(f"Invalid Excel column selection {token!r}")

            first = _excel_column_number(match.group(1))
            last = _excel_column_number(match.group(2) or match.group(1))
            if last < first:
                raise ValueError(f"Excel column range is reversed: {token!r}")
            indexes.extend(range(first - 1, last))

        if len(indexes) != len(set(indexes)):
            raise ValueError(
                f"Excel column selection contains duplicates: {selection!r}"
            )
        if any(index >= source_column_count for index in indexes):
            raise ValueError(
                f"Excel column selection {selection!r} exceeds the "
                f"{source_column_count} source columns"
            )
    else:
        indexes = list(range(source_column_count))

    if expected_column_count is not None and len(indexes) != expected_column_count:
        raise ValueError(
            f"Expected {expected_column_count} selected columns, found {len(indexes)}"
        )
    return indexes


def _excel_column_number(label: str) -> int:
    number = 0
    for character in label.upper():
        number = number * 26 + ord(character) - ord("A") + 1
    return number
