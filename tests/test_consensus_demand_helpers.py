import unittest
from datetime import date, datetime

from src.scm.utilities.consensus_demand_helpers import (
    CONSENSUS_DEMAND_SCHEMA,
    consensus_demand_table_names,
    duplicate_snapshot_months,
    is_authoritative_scenario,
    missing_snapshot_months,
    source_month,
    source_version_changed,
)


class FakeWidgets:
    def __init__(self, values=None):
        self.values = values or {}
        self.defaults = {}

    def text(self, name, default):
        self.defaults[name] = default

    def get(self, name):
        return self.values.get(name, self.defaults[name])


class FakeDbutils:
    def __init__(self, values=None):
        self.widgets = FakeWidgets(values)


class ConsensusDemandHelperTests(unittest.TestCase):
    def test_schema_configuration_groups_dimensions_columns_and_months(self):
        self.assertIn("Product_ID", CONSENSUS_DEMAND_SCHEMA.business_dimensions)
        self.assertIn("Menge", CONSENSUS_DEMAND_SCHEMA.required_gold_columns)
        self.assertEqual(CONSENSUS_DEMAND_SCHEMA.month_numbers["märz"], 3)
        with self.assertRaises(TypeError):
            CONSENSUS_DEMAND_SCHEMA.month_numbers["jan"] = 12

    def test_lag_key_is_a_subset_and_attributes_are_the_rest(self):
        lag_key = CONSENSUS_DEMAND_SCHEMA.lag_key
        attributes = CONSENSUS_DEMAND_SCHEMA.attribute_dimensions
        self.assertTrue(
            set(lag_key) <= set(CONSENSUS_DEMAND_SCHEMA.business_dimensions)
        )
        self.assertEqual(
            set(lag_key) | set(attributes),
            set(CONSENSUS_DEMAND_SCHEMA.business_dimensions),
        )
        self.assertFalse(set(lag_key) & set(attributes))
        # Region and customer group are restated between releases and must
        # not be part of the release-to-release comparison key.
        for column in ("Customer_Region", "Customer_Sub_Region", "Customer_Group"):
            self.assertIn(column, attributes)
        self.assertEqual(CONSENSUS_DEMAND_SCHEMA.max_lag_months, 5)

    def test_table_name_helper_registers_defaults_and_returns_full_names(self):
        dbutils = FakeDbutils()

        self.assertEqual(
            consensus_demand_table_names(dbutils),
            (
                "scm_dev.bronze_schema.monthly_consensus_demand_test",
                "scm_dev.gold_schema.monthly_consensus_demand",
            ),
        )
        self.assertEqual(
            dbutils.widgets.defaults["source_table"],
            "monthly_consensus_demand_test",
        )

    def test_table_name_helper_rejects_invalid_identifiers(self):
        dbutils = FakeDbutils({"source_table": "bronze.table"})

        with self.assertRaisesRegex(ValueError, "source_table"):
            consensus_demand_table_names(dbutils)

    def test_parses_verified_english_and_german_source_filenames(self):
        self.assertEqual(
            source_month(
                "Monthly_Consensus Demand_Oktober 2025_Adjusted Szenario.xlsx"
            ),
            date(2025, 10, 1),
        )
        self.assertEqual(
            source_month("Monthly_Consensus Demand_März 2026_Adjusted Szenario.xlsx"),
            date(2026, 3, 1),
        )

    def test_rejects_unexpected_or_invalid_source_month(self):
        with self.assertRaisesRegex(ValueError, "Unexpected monthly workbook name"):
            source_month("Monthly_Consensus Demand_March_2026.xlsx")
        with self.assertRaisesRegex(ValueError, "Unknown month name"):
            source_month("Monthly_Consensus Demand_Foo 2026_Adjusted Szenario.xlsx")

    def test_parses_all_observed_snapshot_files_without_coverage_gaps(self):
        source_files = [
            "Monthly_Consensus Demand_Oktober 2025_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_November 2025_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Dezember 2025_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Januar 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Februar 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_März 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_April 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Mai 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Juni 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Juli 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_August 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_September 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_Oktober 2026_Adjusted Szenario.xlsx",
            "Monthly_Consensus Demand_November 2026_Adjusted Szenario.xlsx",
        ]
        self.assertEqual(
            missing_snapshot_months([source_month(name) for name in source_files]), []
        )

    def test_accepts_observed_authoritative_scenario_spellings_only(self):
        self.assertTrue(
            is_authoritative_scenario("Demand Oktober 2026 - Adjuested Szenario")
        )
        self.assertTrue(
            is_authoritative_scenario("Demand April 2026 - Adjusted Szenario")
        )
        self.assertFalse(is_authoritative_scenario("Forecast - Adjusted Szenario"))
        self.assertFalse(
            is_authoritative_scenario("demand April 2026 - Adjusted Szenario")
        )

    def test_finds_gaps_in_snapshot_coverage(self):
        self.assertEqual(
            missing_snapshot_months(
                [date(2025, 10, 1), date(2025, 12, 1), date(2026, 1, 1)]
            ),
            [date(2025, 11, 1)],
        )
        self.assertEqual(
            missing_snapshot_months(
                [date(2025, 10, 1), date(2025, 11, 1), date(2025, 12, 1)]
            ),
            [],
        )

    def test_finds_gaps_across_a_year_boundary(self):
        self.assertEqual(
            missing_snapshot_months(
                [date(2025, 11, 1), date(2026, 1, 1), date(2026, 2, 1)]
            ),
            [date(2025, 12, 1)],
        )

    def test_rejects_snapshot_months_not_on_the_first(self):
        with self.assertRaisesRegex(ValueError, "first of each month"):
            missing_snapshot_months([date(2025, 10, 2), date(2025, 11, 1)])

    def test_detects_new_and_corrected_source_versions(self):
        unchanged = datetime(2026, 11, 27, 11, 29, 36)
        changed = datetime(2026, 11, 28, 8, 0)
        self.assertTrue(source_version_changed(unchanged, None))
        self.assertFalse(source_version_changed(unchanged, unchanged))
        self.assertTrue(source_version_changed(changed, unchanged))

    def test_finds_multiple_files_for_one_release_month(self):
        self.assertEqual(
            duplicate_snapshot_months(
                {
                    "release_a": date(2026, 11, 1),
                    "release_b": date(2026, 11, 1),
                    "release_c": date(2026, 12, 1),
                }
            ),
            {date(2026, 11, 1): ["release_a", "release_b"]},
        )


if __name__ == "__main__":
    unittest.main()
