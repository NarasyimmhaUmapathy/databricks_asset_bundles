import importlib.resources as resources

from scm.forecast_accuracy_scm.fai_comments import COLUMN_COMMENTS
from scm.utilities.fai_comment_utilities import apply_column_comments

SOURCE_TABLE = "pbh_btg_report_time_structure"

MAPPING_TABLES = {
    "mapping_klu_8141": "mapping_klu_8141.csv",
    "mapping_customer": "mapping_customer.csv",
}

FAI_GRAIN = "calendar_month_date, company_code_key, reference_customer, klu_key"

# '#' and 'Not assigned' are no business unit. RSP rows carry 'Not assigned', so plan-only lines
# must fall back to the KLU's business unit from actuals instead of keeping that label.
VALID_BUSINESS_UNIT = "business_unit IS NOT NULL AND business_unit NOT IN ('#', 'Not assigned')"
DOMINANT_BUSINESS_UNIT = "MAX_BY(business_unit, STRUCT(COALESCE(ABS(engines_qty_sold), 0) AS qty, business_unit))"

FAI_ATTRIBUTES = f"""
         MAX(calendar_year_month_label) AS calendar_year_month_label,
         MAX(company_code) AS company_code,
         MAX_BY(customer_name, customer_key = reference_customer) AS customer_name,
         MAX_BY(world_region_customer, customer_key = reference_customer) AS world_region_customer,
         MAX(engine_type_ekz_key) AS engine_type_ekz_key,
         MAX(engine_type_ekz_name) AS engine_type_ekz_name,
         MAX(klu) AS klu,
         {DOMINANT_BUSINESS_UNIT}
         FILTER (WHERE {VALID_BUSINESS_UNIT}) AS business_unit,"""


def _mapping_csv_path(csv_name: str) -> str:
    path = resources.files("scm.forecast_accuracy_scm.mapping_lists").joinpath(csv_name)
    return f"file:{path}"


def _weighted_fai_expr(base_expr: str, lag_prefix: str, alias: str) -> str:
    """Lag4=40%, Lag3=30%, Lag2=20%, Lag1=10% weighted LEAST/GREATEST accuracy, always 0-100%."""
    terms = []
    for i, (lag, weight) in enumerate([(4, "0.4"), (3, "0.3"), (2, "0.2"), (1, "0.1")]):
        lag_col = f"{lag_prefix}{lag}"
        op = "  " if i == 0 else "+ "
        terms.append(
            f"{op}{weight} * CASE WHEN COALESCE({lag_col}, 0) > 0 "
            f"THEN LEAST({base_expr}, {lag_col}) / GREATEST({base_expr}, {lag_col}) ELSE 0 END"
        )
    body = "\n      ".join(terms)
    return f"CASE WHEN {base_expr} > 0 THEN\n      {body}\n      ELSE 0 END AS {alias}"


def _create_mapping_tables(spark, config, logger):
    catalog = config["catalog-name"]
    schema = config["gold-schema-name"]

    for table_name, csv_name in MAPPING_TABLES.items():
        target_table = f"{catalog}.{schema}.{table_name}"
        if spark.catalog.tableExists(target_table):
            logger.info(f"[MAPPING] '{target_table}' already exists — skipping reload")
        else:
            csv_path = _mapping_csv_path(csv_name)
            logger.debug(f"[MAPPING] Creating '{target_table}' from '{csv_path}'")
            source_df = spark.read.csv(csv_path, header=True)
            source_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

        # Applied whether the table was just created or already existed, so its comments are repo-managed too.
        apply_column_comments(spark, logger, target_table, COLUMN_COMMENTS[table_name])


def _build_fai_klu_base(spark, config, logger):
    catalog = config["catalog-name"]
    schema = config["gold-schema-name"]
    source_table = f"{catalog}.{schema}.{SOURCE_TABLE}"
    mapping_klu = f"{catalog}.{schema}.mapping_klu_8141"
    mapping_customer = f"{catalog}.{schema}.mapping_customer"

    logger.debug("[FAI_BASE] Building 'fai_klu_base' temp view")
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW fai_klu_base AS
    WITH source AS (
      SELECT
        CONCAT(
          CASE MONTH(src.calendar_year_month)
            WHEN 1 THEN 'JAN' WHEN 2 THEN 'FEB' WHEN 3 THEN 'MÄR'
            WHEN 4 THEN 'APR' WHEN 5 THEN 'MAI' WHEN 6 THEN 'JUN'
            WHEN 7 THEN 'JUL' WHEN 8 THEN 'AUG' WHEN 9 THEN 'SEP'
            WHEN 10 THEN 'OKT' WHEN 11 THEN 'NOV' WHEN 12 THEN 'DEZ'
          END,
          CAST(YEAR(src.calendar_year_month) AS STRING)
        ) AS calendar_year_month_label,
        src.company_code_key,
        src.company_code,
        src.customer_key,
        src.customer_name,
        src.ibp_customer_id_key,
        CASE
          WHEN src.ibp_customer_id_key = '#'
          THEN COALESCE(m_cust.customer_alternativ, src.customer_key)
          ELSE src.ibp_customer_id_key
        END AS reference_customer,
        src.world_region_customer,
        src.engine_type_ekz_key,
        src.engine_type_ekz_name,
        COALESCE(m_klu.klu_25, src.klu_key) AS klu_key,
        src.klu,
        src.value_type,
        src.engines_qty_sold,
        src.business_unit,
        src.calendar_year_month AS calendar_month_date,
        CASE
          WHEN src.planning_month_key IS NOT NULL AND src.planning_month_key != '#'
          THEN make_date(
            CAST(SUBSTRING(src.planning_month_key, 4) AS INT),
            CAST(SUBSTRING(src.planning_month_key, 1, 2) AS INT), 1
          )
        END AS planning_month_date
      FROM {source_table} src
      LEFT JOIN {mapping_klu} m_klu
        ON src.klu_key = m_klu.klu_8141
      LEFT JOIN (
        SELECT kunde, MAX(NULLIF(customer_alternativ, '#')) AS customer_alternativ
        FROM {mapping_customer}
        GROUP BY kunde
      ) m_cust
        ON src.customer_key = m_cust.kunde
      WHERE src.value_type IN ('Actual', 'RSP (into market)')
    ),

    ist AS (
      SELECT {FAI_GRAIN},{FAI_ATTRIBUTES}
             SUM(engines_qty_sold) AS actual_qty
      FROM source
      WHERE value_type = 'Actual'
      GROUP BY {FAI_GRAIN}
    ),

    rsp AS (
      SELECT {FAI_GRAIN},{FAI_ATTRIBUTES}
             SUM(CASE WHEN months_between(calendar_month_date, planning_month_date) = 0 THEN engines_qty_sold END) AS plan_lag0,
             SUM(CASE WHEN months_between(calendar_month_date, planning_month_date) = 1 THEN engines_qty_sold END) AS plan_lag1,
             SUM(CASE WHEN months_between(calendar_month_date, planning_month_date) = 2 THEN engines_qty_sold END) AS plan_lag2,
             SUM(CASE WHEN months_between(calendar_month_date, planning_month_date) = 3 THEN engines_qty_sold END) AS plan_lag3,
             SUM(CASE WHEN months_between(calendar_month_date, planning_month_date) = 4 THEN engines_qty_sold END) AS plan_lag4
      FROM source
      WHERE value_type = 'RSP (into market)' AND planning_month_date IS NOT NULL
        AND months_between(calendar_month_date, planning_month_date) BETWEEN 0 AND 4
      GROUP BY {FAI_GRAIN}
    ),

    klu_bu AS (
      SELECT klu_key, {DOMINANT_BUSINESS_UNIT} AS business_unit
      FROM source
      WHERE value_type = 'Actual'
        AND {VALID_BUSINESS_UNIT}
      GROUP BY klu_key
    ),

    lag_data AS (
      SELECT
        COALESCE(i.calendar_year_month_label, r.calendar_year_month_label) AS calendar_year_month_label,
        COALESCE(i.calendar_month_date, r.calendar_month_date) AS calendar_month_date,
        COALESCE(i.company_code_key, r.company_code_key) AS company_code_key,
        COALESCE(i.company_code, r.company_code) AS company_code,
        COALESCE(i.reference_customer, r.reference_customer) AS customer_key,
        COALESCE(r.customer_name, i.customer_name) AS customer_name,
        COALESCE(i.reference_customer, r.reference_customer) AS reference_customer,
        COALESCE(i.world_region_customer, r.world_region_customer) AS world_region_customer,
        COALESCE(i.engine_type_ekz_key, r.engine_type_ekz_key)
          AS engine_type_ekz_key,
        COALESCE(i.engine_type_ekz_name, r.engine_type_ekz_name)
          AS engine_type_ekz_name,
        COALESCE(i.klu_key, r.klu_key) AS klu_key,
        COALESCE(i.klu, r.klu) AS klu,
        COALESCE(i.business_unit, r.business_unit, b.business_unit, 'Not assigned') AS business_unit,
        COALESCE(i.actual_qty, 0) AS actual_qty,
        r.plan_lag0, r.plan_lag1, r.plan_lag2, r.plan_lag3, r.plan_lag4
      FROM ist i
      FULL OUTER JOIN rsp r
        ON  i.calendar_month_date = r.calendar_month_date
        AND i.company_code_key = r.company_code_key
        AND i.reference_customer = r.reference_customer
        AND i.klu_key = r.klu_key
      LEFT JOIN klu_bu b
        ON b.klu_key = COALESCE(i.klu_key, r.klu_key)
    ),

    with_base AS (
      SELECT
        *,
        CASE
          WHEN actual_qty >= COALESCE(plan_lag0, 0) THEN actual_qty
          ELSE plan_lag0
        END AS comparison_base
      FROM lag_data
    )

    SELECT
      calendar_year_month_label,
      calendar_month_date,
      company_code_key,
      company_code,
      customer_key,
      customer_name,
      reference_customer,
      world_region_customer,
      engine_type_ekz_key,
      engine_type_ekz_name,
      klu_key,
      klu,
      business_unit,
      actual_qty,
      plan_lag0,
      plan_lag1,
      plan_lag2,
      plan_lag3,
      plan_lag4,
      comparison_base,
      (comparison_base - plan_lag0) AS delta_lag0,
      (comparison_base - plan_lag1) AS delta_lag1,
      (comparison_base - plan_lag2) AS delta_lag2,
      (comparison_base - plan_lag3) AS delta_lag3,
      (comparison_base - plan_lag4) AS delta_lag4,
      {_weighted_fai_expr("actual_qty", "plan_lag", "fai_weighted")},
      {_weighted_fai_expr("comparison_base", "plan_lag", "fai_hardness_2")}
    FROM with_base
    """)  # noqa: S608 # nosec


def _write_fact_table(spark, config, logger):
    catalog = config["catalog-name"]
    schema = config["gold-schema-name"]
    fact_table = f"{catalog}.{schema}.fct_fai_ekz"

    logger.debug(f"[FACT] Writing '{fact_table}' from 'fai_klu_base'")
    spark.sql(f"CREATE OR REPLACE TABLE {fact_table} AS SELECT * FROM fai_klu_base")  # noqa: S608 # nosec
    apply_column_comments(spark, logger, fact_table, COLUMN_COMMENTS["fct_fai_ekz"])


def _create_netting_view(spark, config, logger):
    catalog = config["catalog-name"]
    schema = config["gold-schema-name"]
    fact_table = f"{catalog}.{schema}.fct_fai_ekz"
    netting_view = f"{catalog}.{schema}.v_fai_ekz"

    logger.debug(f"[NETTING] Creating view '{netting_view}'")
    spark.sql(f"""
    CREATE OR REPLACE VIEW {netting_view} AS
    WITH agg AS (
      SELECT calendar_year_month_label, calendar_month_date,business_unit,
             company_code_key, company_code,
             customer_key, customer_name, reference_customer, world_region_customer,
             engine_type_ekz_key, engine_type_ekz_name,
             SUM(actual_qty) AS sum_actual,
             SUM(plan_lag0) AS sum_lag0, SUM(plan_lag1) AS sum_lag1,
             SUM(plan_lag2) AS sum_lag2, SUM(plan_lag3) AS sum_lag3, SUM(plan_lag4) AS sum_lag4,
             GREATEST(SUM(actual_qty), COALESCE(SUM(plan_lag0), 0)) AS sum_cb,
             (COALESCE(SUM(plan_lag4), 0) + COALESCE(SUM(plan_lag3), 0)
               + COALESCE(SUM(plan_lag2), 0) + COALESCE(SUM(plan_lag1), 0)) AS sum_lags
      FROM {fact_table}
      GROUP BY ALL
    )
    SELECT *,
      {_weighted_fai_expr("sum_actual", "sum_lag", "fai_weighted")},
      {_weighted_fai_expr("sum_cb", "sum_lag", "fai_hardness_2")}
    FROM agg
    """)  # noqa: S608 # nosec
    apply_column_comments(spark, logger, netting_view, COLUMN_COMMENTS["v_fai_ekz"])


def build_fai_pipeline(spark, config, logger):
    _create_mapping_tables(spark, config, logger)
    _build_fai_klu_base(spark, config, logger)
    _write_fact_table(spark, config, logger)
    _create_netting_view(spark, config, logger)
