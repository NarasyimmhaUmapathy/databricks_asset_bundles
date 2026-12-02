"""Unit tests for contract validation and deterministic engine behaviour."""

import unittest

from src.validation.engine import ValidationEngine, validate_contract
from src.validation.registry import ValidatorRegistry, build_default_registry


def make_contract(rules: list[dict] | None = None) -> dict:
    return {
        "contract_id": "example",
        "version": 1,
        "dataset": "sample",
        "rules": rules or [
            {
                "id": "required-id",
                "validator": "required_columns",
                "severity": "error",
                "params": {"columns": ["id"]},
                "rationale": "The identifier is required by the consumer.",
            }
        ],
    }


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
        checked, failed, message = validator(FakeFrame(), {"columns": ["id", "missing"]})
        self.assertEqual((checked, failed), (2, 1))
        self.assertIn("missing", message)

    def test_registry_rejects_duplicate_and_blank_names(self) -> None:
        registry = ValidatorRegistry()
        registry.register("example", lambda _df, _params: (1, 0, "ok"))
        with self.assertRaises(ValueError):
            registry.register("example", lambda _df, _params: (1, 0, "ok"))
        with self.assertRaises(ValueError):
            registry.register(" ", lambda _df, _params: (1, 0, "ok"))

    def test_contract_rejects_boolean_version(self) -> None:
        contract = make_contract()
        contract["version"] = True
        with self.assertRaisesRegex(ValueError, "positive integer"):
            validate_contract(contract)

    def test_contract_requires_rationale_and_valid_severity(self) -> None:
        contract = make_contract()
        contract["rules"][0]["severity"] = "urgent"
        with self.assertRaisesRegex(ValueError, "invalid severity"):
            validate_contract(contract)
        contract = make_contract()
        contract["rules"][0]["rationale"] = " "
        with self.assertRaisesRegex(ValueError, "rationale"):
            validate_contract(contract)

    def test_contract_rejects_duplicate_rule_ids(self) -> None:
        rule = make_contract()["rules"][0]
        with self.assertRaisesRegex(ValueError, "unique"):
            validate_contract(make_contract([rule, rule]))

    def test_engine_executes_registered_validator(self) -> None:
        engine = ValidationEngine(build_default_registry())
        results = engine.execute(FakeFrame(), make_contract())
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0].status, "passed")
        self.assertEqual(results[0].checked_count, 1)
        self.assertEqual(results[0].failed_count, 0)

    def test_engine_rejects_unknown_validator_before_running_any_rule(self) -> None:
        calls = []
        registry = ValidatorRegistry()
        registry.register("known", lambda _df, _params: (1, 0, "ok"))
        contract = make_contract([
            {
                "id": "first",
                "validator": "known",
                "severity": "error",
                "params": {},
                "rationale": "test preflight",
            },
            {
                "id": "second",
                "validator": "not-approved",
                "severity": "error",
                "params": {},
                "rationale": "test preflight",
            },
        ])
        original = registry.get("known")

        def tracked(dataframe, params):
            calls.append(True)
            return original(dataframe, params)

        registry = ValidatorRegistry()
        registry.register("known", tracked)
        with self.assertRaisesRegex(ValueError, "Unknown validator"):
            ValidationEngine(registry).execute(FakeFrame(), contract)
        self.assertEqual(calls, [])

    def test_engine_records_rule_execution_error_and_continues(self) -> None:
        registry = ValidatorRegistry()
        registry.register("broken", lambda _df, _params: (_ for _ in ()).throw(RuntimeError("boom")))
        registry.register("healthy", lambda _df, _params: (1, 0, "ok"))
        contract = make_contract([
            {
                "id": "broken-rule",
                "validator": "broken",
                "severity": "warning",
                "params": {},
                "rationale": "exercise error handling",
            },
            {
                "id": "healthy-rule",
                "validator": "healthy",
                "severity": "info",
                "params": {},
                "rationale": "ensure later rules still run",
            },
        ])
        results = ValidationEngine(registry).execute(FakeFrame(), contract)
        self.assertEqual([result.status for result in results], ["error", "passed"])
        self.assertIn("boom", results[0].message)

    def test_engine_rejects_invalid_validator_counts(self) -> None:
        registry = ValidatorRegistry()
        registry.register("bad-counts", lambda _df, _params: (1, 2, "impossible"))
        results = ValidationEngine(registry).execute(
            FakeFrame(),
            make_contract([{
                "id": "bad-count",
                "validator": "bad-counts",
                "severity": "error",
                "params": {},
                "rationale": "exercise result validation",
            }]),
        )
        self.assertEqual(results[0].status, "error")

    def test_engine_rejects_boolean_checked_count(self) -> None:
        registry = ValidatorRegistry()
        registry.register("boolean-count", lambda _df, _params: (True, 0, "invalid"))
        results = ValidationEngine(registry).execute(
            FakeFrame(),
            make_contract([{
                "id": "boolean-count",
                "validator": "boolean-count",
                "severity": "error",
                "params": {},
                "rationale": "booleans are not valid row counts",
            }]),
        )
        self.assertEqual(results[0].status, "error")


if __name__ == "__main__":
    unittest.main()
