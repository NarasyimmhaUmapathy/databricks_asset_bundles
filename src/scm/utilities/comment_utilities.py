"""Column comment helpers, copied from de-datafactory-scm src/scm/utilities/comment_utilities.py."""

from collections.abc import Mapping


def quote_identifier(identifier: str) -> str:
    """Backtick-quote a single identifier component, doubling any embedded backticks."""
    return "`" + identifier.replace("`", "``") + "`"


def escape_comment(comment: str) -> str:
    """Escape a comment for a single-quoted SQL string literal: backslashes first, then apostrophes."""
    return comment.replace("\\", "\\\\").replace("'", "\\'")


def apply_column_comments(
    spark, logger, full_relation_name: str, column_comments: Mapping[str, str]
) -> None:
    """
    Apply `column_comments` ({column_name: comment}) to the table or view `full_relation_name`
    (`catalog.schema.relation`) via COMMENT ON COLUMN (DBR 16.1+).

    Every registered column must exist in the relation (matched case-insensitively); otherwise
    nothing is applied and a warning is logged. Current columns without a registered comment
    are logged as a warning. SQL, permission and runtime errors propagate to the caller.
    """
    if not column_comments:
        logger.warning(
            f"[COMMENTS] No column comments given for '{full_relation_name}'"
        )
        return

    parts = full_relation_name.split(".")
    if len(parts) != 3 or not all(parts):
        logger.warning(
            f"[COMMENTS] Expected 'catalog.schema.relation', got '{full_relation_name}'"
        )
        return
    quoted_relation = ".".join(quote_identifier(part) for part in parts)

    if not spark.catalog.tableExists(full_relation_name):
        logger.warning(f"[COMMENTS] Relation '{full_relation_name}' does not exist")
        return

    actual_columns = {
        column.lower(): column for column in spark.table(full_relation_name).columns
    }

    missing = [
        column for column in column_comments if column.lower() not in actual_columns
    ]
    if missing:
        logger.warning(
            f"[COMMENTS] '{full_relation_name}' has no column(s) {missing} registered for comments"
        )
        return

    registered = {column.lower() for column in column_comments}
    undocumented = [
        column for key, column in actual_columns.items() if key not in registered
    ]
    if undocumented:
        logger.warning(
            f"[COMMENTS] '{full_relation_name}': {len(undocumented)} current column(s) without a registered "
            f"comment: {undocumented}"
        )

    for column, comment in column_comments.items():
        quoted_column = quote_identifier(actual_columns[column.lower()])
        spark.sql(
            f"COMMENT ON COLUMN {quoted_relation}.{quoted_column} IS '{escape_comment(comment)}'"  # noqa: S608 # nosec
        )

    logger.info(
        f"[COMMENTS] Applied {len(column_comments)} column comment(s) to '{full_relation_name}'"
    )
