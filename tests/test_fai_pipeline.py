from pathlib import Path

from scm.forecast_accuracy_scm.tables import (
    MAPPING_TABLES,
    _build_fai_klu_base,
    _mapping_csv_path,
    _weighted_fai_expr,
)


def test_mapping_csv_resources_are_available():
    for csv_name in MAPPING_TABLES.values():
        path = _mapping_csv_path(csv_name).removeprefix("file:")
        assert Path(path).is_file()


def test_weighted_fai_expression_uses_expected_lag_weights():
    expression = _weighted_fai_expr("actual_qty", "plan_lag", "fai_weighted")

    assert "0.4 * CASE" in expression
    assert "0.3 * CASE" in expression
    assert "0.2 * CASE" in expression
    assert "0.1 * CASE" in expression
    assert "CASE WHEN actual_qty > 0" in expression
    assert "ELSE 0 END AS fai_weighted" in expression


class TestBuildFaiKluBase:
    def test_aggregates_actual_and_plan_to_reference_customer_grain(self, mocker):
        spark = mocker.MagicMock()
        _build_fai_klu_base(
            spark,
            {"catalog-name": "catalog", "gold-schema-name": "schema"},
            mocker.MagicMock(),
        )

        statement = spark.sql.call_args.args[0]
        assert (
            statement.count(
                "GROUP BY calendar_month_date, company_code_key, reference_customer, klu_key"
            )
            == 2
        )
        assert (
            "COALESCE(i.reference_customer, r.reference_customer) AS customer_key"
            in statement
        )
        assert "GROUP BY ALL" not in statement
        assert "MAX(CASE WHEN r.lag" not in statement

    def test_deduplicates_customer_mapping(self, mocker):
        spark = mocker.MagicMock()
        _build_fai_klu_base(
            spark,
            {"catalog-name": "catalog", "gold-schema-name": "schema"},
            mocker.MagicMock(),
        )

        statement = spark.sql.call_args.args[0]
        assert "MAX(NULLIF(customer_alternativ, '#'))" in statement
        assert "GROUP BY kunde" in statement
        assert "SELECT DISTINCT kunde" not in statement
