"""Unit tests for contract validation and the basic validator registry."""

import unittest

from src.validation.engine import validate_contract
from src.validation.registry import build_default_registry


class FakeFrame:
    columns = ["id", "value"]


class ValidationContractTests(unittest.TestCase):
    def test_default_registry_exposes_only_approved_validators(self) -> None:
        self.assertEqual(
            build_default_registry().names(),
            ("allowed_values", "not_null", "required_columns", "unique"),
        )

    def test_required_columns_passes_for_present_columns(self) -> None:
        validator = build_default_registry().get("required_columns")
        checked, failed, message = validator(FakeFrame(), {"columns": ["id", "value"]})
        self.assertEqual((checked, failed), (2, 0))
        self.assertIn("present", message)

    def test_required_columns_reports_missing_columns(self) -> None:
        validator = build_default_registry().get("required_columns")
        checked, failed, message = validator(
            FakeFrame(), {"columns": ["id", "missing"]}
        )
        self.assertEqual((checked, failed), (2, 1))
        self.assertIn("missing", message)

    def test_contract_requires_rationale_and_valid_severity(self) -> None:
        contract = {
            "contract_id": "example",
            "version": 1,
            "dataset": "sample",
            "rules": [
                {
                    "id": "r1",
                    "validator": "required_columns",
                    "severity": "urgent",
                    "params": {},
                    "rationale": "present",
                }
            ],
        }
        with self.assertRaisesRegex(ValueError, "invalid severity"):
            validate_contract(contract)

    def test_contract_rejects_duplicate_rule_ids(self) -> None:
        rule = {
            "id": "same",
            "validator": "required_columns",
            "severity": "error",
            "params": {},
            "rationale": "technical schema check",
        }
        contract = {
            "contract_id": "example",
            "version": 1,
            "dataset": "sample",
            "rules": [rule, rule],
        }
        with self.assertRaisesRegex(ValueError, "unique"):
            validate_contract(contract)


if __name__ == "__main__":
    unittest.main()
