# Databricks notebook source
# MAGIC %md
# MAGIC # Consensus Demand Gold table
# MAGIC Prepare the monthly-vintage rows in a shared helper, then replace Gold.

# COMMAND ----------

from typing import TYPE_CHECKING, Any

from scm.utilities.consensus_demand_helpers import (
    consensus_demand_table_names,
    prepare_consensus_demand_gold,
)

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


source_name, target_name = consensus_demand_table_names(dbutils)
gold = prepare_consensus_demand_gold(spark.table(source_name), source_name)

gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_name)
print(f"Wrote Consensus Demand history to {target_name}")
