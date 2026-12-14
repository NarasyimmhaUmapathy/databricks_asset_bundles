# Databricks notebook source
import logging
import re
from typing import TYPE_CHECKING, Any

from scm.forecast_accuracy_scm.tables import build_fai_pipeline

if TYPE_CHECKING:
    dbutils: Any
    spark: Any

dbutils.widgets.text("catalog", "scm_dev")
dbutils.widgets.text("gold_schema", "gold_schema")

catalog = dbutils.widgets.get("catalog").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()

for label, value in (("catalog", catalog), ("gold_schema", gold_schema)):
    if not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(
            f"{label} must contain only letters, digits and _, got {value!r}"
        )

logger = logging.getLogger("fai")
logger.setLevel(logging.INFO)
if not logger.handlers:
    logger.addHandler(logging.StreamHandler())

logger.info(
    f"[MAIN] Starting FAI pipeline for catalog='{catalog}', schema='{gold_schema}'"
)
build_fai_pipeline(
    spark,
    {"catalog-name": catalog, "gold-schema-name": gold_schema},
    logger,
)
logger.info("[MAIN] FAI pipeline finished")
