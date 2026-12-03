# Databricks notebook source
# MAGIC %md
# MAGIC # Create Max Kapa Rote Ampeln staging folder
# MAGIC Creates the staging directory in the existing Unity Catalog Volume.

# COMMAND ----------

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    dbutils: Any

staging_folder = (
    "/Volumes/scm_dev/gold_schema/max_rote_ampeln_kapa/"
    "landing_zone/daily/sharepoint/max_rote_ampeln_kapa"
)

dbutils.fs.mkdirs(staging_folder)
dbutils.fs.ls(staging_folder)
print(f"Staging folder is ready: {staging_folder}")
