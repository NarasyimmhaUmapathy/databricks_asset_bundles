import unittest
from unittest import mock

from src.scm.utilities import consensus_demand_gold as gold_module
from src.scm.utilities.column_comments import COLUMN_COMMENTS
from src.scm.utilities.comment_utilities import (
    apply_column_comments,
    escape_comment,
    quote_identifier,
)
from src.scm.utilities.consensus_demand_gold import (
    GOLD_COLUMNS,
    build_consensus_demand_gold,
)

SOURCE = "scm_dev.bronze_schema.monthly_consensus_demand_test"
TARGET = "scm_dev.gold_schema.monthly_consensus_demand"


class GoldColumnTests(unittest.TestCase):
    def test_gold_has_the_42_published_columns_without_duplicates(self):
        self.assertEqual(len(GOLD_COLUMNS), 42)
        self.assertEqual(len(set(GOLD_COLUMNS)), 42)
        self.assertEqual(GOLD_COLUMNS[:2], ("snapshot_month", "delivery_month"))

    def test_every_gold_column_has_a_comment(self):
        comments = COLUMN_COMMENTS[gold_module.COMMENTS_KEY]
        self.assertEqual(set(comments), set(GOLD_COLUMNS))
        for column, comment in comments.items():
            self.assertEqual(comment, comment.strip(), column)
            self.assertTrue(comment, column)


class BuildConsensusDemandGoldTests(unittest.TestCase):
    def setUp(self):
        prepare = mock.patch.object(gold_module, "prepare_consensus_demand_gold")
        comments = mock.patch.object(gold_module, "apply_column_comments")
        self.prepare = prepare.start()
        self.apply_comments = comments.start()
        self.addCleanup(mock.patch.stopall)
        self.spark = mock.MagicMock()
        self.logger = mock.MagicMock()

    def _save_as_table(self):
        writer = self.prepare.return_value.write.format.return_value
        return writer.mode.return_value.option.return_value.saveAsTable

    def test_reads_bronze_overwrites_gold_and_applies_comments(self):
        build_consensus_demand_gold(self.spark, SOURCE, TARGET, self.logger)

        self.spark.read.table.assert_called_once_with(SOURCE)
        self.prepare.assert_called_once_with(
            self.spark.read.table.return_value, SOURCE, self.logger
        )
        write = self.prepare.return_value.write
        write.format.assert_called_once_with("delta")
        write.format.return_value.mode.assert_called_once_with("overwrite")
        write.format.return_value.mode.return_value.option.assert_called_once_with(
            "overwriteSchema", "true"
        )
        self._save_as_table().assert_called_once_with(TARGET)
        self.apply_comments.assert_called_once_with(
            self.spark,
            self.logger,
            TARGET,
            COLUMN_COMMENTS["monthly_consensus_demand"],
        )

    def test_wraps_write_errors_and_skips_comments(self):
        self._save_as_table().side_effect = Exception("boom")

        with self.assertRaisesRegex(RuntimeError, f"Failed to write '{TARGET}'"):
            build_consensus_demand_gold(self.spark, SOURCE, TARGET, self.logger)

        self.logger.error.assert_called_once()
        self.apply_comments.assert_not_called()

    def test_invalid_source_data_propagates_without_writing(self):
        self.prepare.side_effect = ValueError("Duplicate lag key")

        with self.assertRaisesRegex(ValueError, "Duplicate lag key"):
            build_consensus_demand_gold(self.spark, SOURCE, TARGET, self.logger)

        self.apply_comments.assert_not_called()


class CommentUtilitiesTests(unittest.TestCase):
    def test_quotes_identifiers_and_escapes_comments(self):
        self.assertEqual(quote_identifier("a`b"), "`a``b`")
        self.assertEqual(escape_comment("it's a\\b"), "it\\'s a\\\\b")

    def test_applies_one_comment_per_column_case_insensitively(self):
        spark = mock.MagicMock()
        spark.catalog.tableExists.return_value = True
        spark.table.return_value.columns = ["Product_ID", "extra"]
        logger = mock.MagicMock()

        apply_column_comments(spark, logger, TARGET, {"product_id": "KLU"})

        spark.sql.assert_called_once_with(
            "COMMENT ON COLUMN `scm_dev`.`gold_schema`.`monthly_consensus_demand`"
            ".`Product_ID` IS 'KLU'"
        )
        logger.warning.assert_called_once()  # "extra" has no registered comment

    def test_applies_nothing_when_a_registered_column_is_missing(self):
        spark = mock.MagicMock()
        spark.catalog.tableExists.return_value = True
        spark.table.return_value.columns = ["Product_ID"]

        apply_column_comments(spark, mock.MagicMock(), TARGET, {"missing": "x"})

        spark.sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
