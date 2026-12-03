# Databricks notebook source
# DBTITLE 1,Consensus Demand Gold table
# MAGIC %md
# MAGIC # Consensus Demand Gold table
# MAGIC Build and validate the monthly release rows in `scm.utilities.consensus_demand_gold`,
# MAGIC replace the Gold table and reapply its column comments.

# COMMAND ----------

# DBTITLE 1,Run the gold load
import logging
from typing import TYPE_CHECKING, Any

from scm.utilities.consensus_demand_gold import build_consensus_demand_gold
from scm.utilities.consensus_demand_helpers import consensus_demand_table_names

if TYPE_CHECKING:
    dbutils: Any
    spark: Any


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    force=True,
)
logger = logging.getLogger("scm.consensus_demand_gold")

source_name, target_name = consensus_demand_table_names(dbutils)
build_consensus_demand_gold(spark, source_name, target_name, logger)
