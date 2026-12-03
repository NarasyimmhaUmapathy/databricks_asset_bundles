import unittest
from datetime import date

from src.scm.utilities.excel_helpers import clean_header
from src.scm.utilities.max_kapa_helpers import (
    descriptor_indexes_from_headers,
    find_forecast_month_columns,
    is_snapshot_filename,
    normalize_source_headers,
    parse_forecast_month_header,
    parse_snapshot_date,
)


class MaxKapaHelperTests(unittest.TestCase):
    def test_recognizes_and_parses_snapshot_filename(self):
        file_name = "21.05.2026.xlsx"

        self.assertTrue(is_snapshot_filename(file_name))
        self.assertEqual(parse_snapshot_date(file_name), date(2026, 5, 21))

    def test_rejects_invalid_snapshot_date(self):
        with self.assertRaisesRegex(ValueError, "day is out of range"):
            parse_snapshot_date("31.02.2026.xlsx")

    def test_rejects_unexpected_filename(self):
        self.assertFalse(is_snapshot_filename("Monthly_21.05.2026.xlsx"))
        with self.assertRaisesRegex(ValueError, "DD.MM.YYYY.xlsx"):
            parse_snapshot_date("Monthly_21.05.2026.xlsx")

    def test_parses_forecast_month_as_first_day(self):
        self.assertEqual(parse_forecast_month_header("05.2026"), date(2026, 5, 1))

    def test_ignores_columns_after_last_forecast_month(self):
        self.assertEqual(
            find_forecast_month_columns(["BKM - KZ", "11.2026", "12.2026", "Filter"]),
            [(1, date(2026, 11, 1)), (2, date(2026, 12, 1))],
        )

    def test_rejects_forecast_month_after_trailing_column(self):
        with self.assertRaisesRegex(ValueError, "after a trailing non-month column"):
            find_forecast_month_columns(["10.2026", "Filter", "11.2026"])

    def test_normalizes_stable_master_headers(self):
        source_headers = [
            "Dispo",
            "Monat 4-6",
            "Monat 7ff.",
            "Report J/N",
            "BKM - KZ",
            "Kreditor",
            "BKM - Werkzeug",
            "Name 1",
            "Auf Ariba",
            "Kategorie",
            "Kommentar",
            "Letzte Änderung",
            "Rückst. Mo",
            "Status",
            "No. of Negative values",
        ]
        self.assertEqual(
            [clean_header(header) for header in source_headers],
            [
                "Dispo",
                "Monat_4_6",
                "Monat_7ff",
                "Report_J_N",
                "BKM_KZ",
                "Kreditor",
                "BKM_Werkzeug",
                "Name_1",
                "Auf_Ariba",
                "Kategorie",
                "Kommentar",
                "Letzte_Anderung",
                "Ruckst_Mo",
                "Status",
                "No_of_Negative_values",
            ],
        )

    def test_normalizes_all_source_headers_and_names_blank_columns(self):
        self.assertEqual(
            normalize_source_headers(["", "BKM - KZ", "Kreditor", "BKM - Werkzeug"]),
            ["source_column_1", "BKM_KZ", "Kreditor", "BKM_Werkzeug"],
        )

    def test_keeps_columns_from_bkm_kz_and_when_it_is_missing(self):
        self.assertEqual(
            descriptor_indexes_from_headers(
                ["", "BKM - KZ", "Kreditor", "BKM - Werkzeug", "10.2026"], 4
            ),
            [1, 2, 3],
        )
        self.assertEqual(
            descriptor_indexes_from_headers(
                ["Kreditor", "BKM - Werkzeug", "10.2026"], 2
            ),
            [0, 1],
        )

    def test_rejects_invalid_forecast_month(self):
        for value in ("00.2026", "13.2026", "5.2026", "05/2026"):
            with (
                self.subTest(value=value),
                self.assertRaisesRegex(ValueError, "MM.YYYY"),
            ):
                parse_forecast_month_header(value)


if __name__ == "__main__":
    unittest.main()
