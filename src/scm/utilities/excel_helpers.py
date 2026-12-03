import re
import unicodedata
from urllib.parse import parse_qs, unquote, urlparse


EXCEL_EXTENSIONS = (".xlsx", ".xlsm", ".xls")


def parse_sharepoint_file_url(raw_url: str) -> tuple[str, str]:
    parsed = urlparse(raw_url)
    if parsed.scheme != "https" or not parsed.netloc.endswith(".sharepoint.com"):
        raise ValueError(
            f"file_url must be an https://<tenant>.sharepoint.com/... URL, got {raw_url!r}"
        )

    query = parse_qs(parsed.query)
    if re.match(r"^/:[a-z]:/r/", parsed.path) and parsed.path.endswith(
        "/_layouts/15/Doc.aspx"
    ):
        file_name = (query.get("file") or [""])[0]
        file_url = raw_url
    elif re.match(r"^/:[a-z]:/", parsed.path):
        raise ValueError(
            "file_url is a Teams/SharePoint sharing link (/:x:/t/... or similar), "
            "which the connector cannot read. Open the file in Excel for the web "
            "and copy the browser address bar URL (/:x:/r/.../Doc.aspx?sourcedoc=...)."
        )
    elif parsed.path.lower().endswith("/_layouts/15/doc.aspx"):
        file_name = (query.get("file") or [""])[0]
        file_url = raw_url
    else:
        file_name = unquote(parsed.path.rsplit("/", 1)[-1])
        file_url = f"https://{parsed.netloc}{parsed.path}"

    if not file_name.lower().endswith(EXCEL_EXTENSIONS):
        raise ValueError(
            f"file_url must point to an Excel file (.xlsx/.xlsm/.xls), "
            f"got file name {file_name!r}"
        )
    return file_name, file_url


def parse_excel_column_selection(
    source_column_count: int,
    selection: str,
    expected_column_count: int | None = None,
) -> list[int]:
    if source_column_count < 0:
        raise ValueError("source_column_count cannot be negative")

    if selection.strip():
        indexes: list[int] = []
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


def clean_header(name: object, *, normalize_br_columns: bool = False) -> str:
    """Normalize a source column header for Delta."""
    if not name:
        return "col"
    name = (
        str(name)
        .replace("\u20ac", "eur")
        .replace("\u00df", "ss")
        .replace("\u1e9e", "ss")
    )
    if normalize_br_columns:
        name = re.sub(r"(?i)^BR([12])$", r"BR_\1", name.strip())
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    name = re.sub(r"[^a-zA-Z0-9]+", "_", name).strip("_")
    return name or "col"


def unique_headers(
    columns: list[str], *, normalize_br_columns: bool = False
) -> list[str]:
    """Clean headers and suffix duplicates (_2, _3, ...)."""
    seen, result = set(), []
    for column in columns:
        base = clean_header(column, normalize_br_columns=normalize_br_columns)
        candidate, suffix = base, 1
        while candidate.lower() in seen:
            suffix += 1
            candidate = f"{base}_{suffix}"
        seen.add(candidate.lower())
        result.append(candidate)
    return result
