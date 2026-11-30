import unittest

from src.excel_column_selection import parse_excel_column_selection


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


if __name__ == "__main__":
    unittest.main()
