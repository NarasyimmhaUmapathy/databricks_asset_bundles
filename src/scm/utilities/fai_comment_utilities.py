from collections.abc import Mapping


def _quote_identifier(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


def _escape_comment(comment: str) -> str:
    return comment.replace("\\", "\\\\").replace("'", "\\'")


def apply_column_comments(
    spark, logger, full_relation_name: str, column_comments: Mapping[str, str]
) -> None:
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
    quoted_relation = ".".join(_quote_identifier(part) for part in parts)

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
        logger.warning(f"[COMMENTS] '{full_relation_name}' has no column(s) {missing}")
        return

    for column, comment in column_comments.items():
        quoted_column = _quote_identifier(actual_columns[column.lower()])
        spark.sql(
            f"COMMENT ON COLUMN {quoted_relation}.{quoted_column} IS '{_escape_comment(comment)}'"
        )

    logger.info(
        f"[COMMENTS] Applied {len(column_comments)} column comment(s) to '{full_relation_name}'"
    )
