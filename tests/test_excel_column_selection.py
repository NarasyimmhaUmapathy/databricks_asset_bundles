import unittest

from src.scm.utilities.excel_helpers import (
    clean_header,
    parse_excel_column_selection,
    parse_sharepoint_file_url,
    unique_headers,
)


class ParseExcelColumnSelectionTests(unittest.TestCase):
    def test_selects_configured_columns_and_range(self):
        indexes = parse_excel_column_selection(69, "A,B,H,I,J,L:BQ", 63)

        self.assertEqual(indexes[:5], [0, 1, 7, 8, 9])
        self.assertEqual(indexes[5:], list(range(11, 69)))

    def test_empty_selection_keeps_all_columns(self):
        self.assertEqual(parse_excel_column_selection(4, ""), [0, 1, 2, 3])

    def test_rejects_selection_beyond_source_width(self):
        with self.assertRaisesRegex(ValueError, "exceeds the 10 source columns"):
            parse_excel_column_selection(10, "A:K")

    def test_rejects_duplicate_columns(self):
        with self.assertRaisesRegex(ValueError, "contains duplicates"):
            parse_excel_column_selection(4, "A,B,A")

    def test_rejects_wrong_expected_column_count(self):
        with self.assertRaisesRegex(ValueError, "Expected 3 selected columns, found 2"):
            parse_excel_column_selection(4, "A,B", 3)


class ParseSharePointFileUrlTests(unittest.TestCase):
    def test_doc_aspx_path_uses_query_filename_and_preserves_url(self):
        url = (
            "https://deutzworld.sharepoint.com/teams/Project00270/"
            "_layouts/15/Doc.aspx?sourcedoc=id&file=Rev01%20SCM%20Inbound%20"
            "Audit%20Plan%20%2B%20Performance%20Indicators.xlsx"
        )

        self.assertEqual(
            parse_sharepoint_file_url(url),
            ("Rev01 SCM Inbound Audit Plan + Performance Indicators.xlsx", url),
        )

    def test_address_bar_doc_link_still_uses_query_filename(self):
        url = (
            "https://deutzworld.sharepoint.com/:x:/r/teams/Project00273/"
            "_layouts/15/Doc.aspx?sourcedoc=id&file=Fest%20Plan.xlsx"
        )

        self.assertEqual(
            parse_sharepoint_file_url(url),
            ("Fest Plan.xlsx", url),
        )

    def test_direct_excel_path_still_drops_query(self):
        url = (
            "https://deutzworld.sharepoint.com/teams/Project00273/"
            "Shared%20Documents/Fest%20Plan.xlsx?web=1"
        )

        self.assertEqual(
            parse_sharepoint_file_url(url),
            (
                "Fest Plan.xlsx",
                "https://deutzworld.sharepoint.com/teams/Project00273/"
                "Shared%20Documents/Fest%20Plan.xlsx",
            ),
        )

    def test_teams_sharing_link_remains_rejected(self):
        url = "https://deutzworld.sharepoint.com/:x:/t/Project00270/Doc.aspx"

        with self.assertRaisesRegex(ValueError, "sharing link"):
            parse_sharepoint_file_url(url)


class HeaderNormalizationTests(unittest.TestCase):
    def test_normalizes_accents_and_special_characters(self):
        self.assertEqual(clean_header("Übersicht € ß"), "Ubersicht_eur_ss")

    def test_suffixes_duplicate_normalized_headers(self):
        self.assertEqual(
            unique_headers(["Order Type", "Order-Type", "Order Type"]),
            ["Order_Type", "Order_Type_2", "Order_Type_3"],
        )

    def test_br_column_normalization_is_opt_in(self):
        self.assertEqual(clean_header("BR1"), "BR1")
        self.assertEqual(clean_header("BR1", normalize_br_columns=True), "BR_1")


if __name__ == "__main__":
    unittest.main()
