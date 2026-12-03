"""Load versioned validation contracts and execute approved validators."""

import json
from pathlib import Path
from typing import Any

from .registry import ValidatorRegistry
from .result import ValidationResult

VALID_SEVERITIES = {"critical", "error", "warning", "info"}


def load_contract(path: str | Path) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8") as contract_file:
        contract = json.load(contract_file)
    validate_contract(contract)
    return contract


def validate_contract(contract: dict[str, Any]) -> None:
    if not isinstance(contract, dict):
        raise ValueError("Contract must be a JSON object")
    if (
        not isinstance(contract.get("contract_id"), str)
        or not contract["contract_id"].strip()
    ):
        raise ValueError("Contract requires a non-empty contract_id")
    if not isinstance(contract.get("version"), int) or contract["version"] < 1:
        raise ValueError("Contract version must be a positive integer")
    if not isinstance(contract.get("dataset"), str) or not contract["dataset"].strip():
        raise ValueError("Contract requires a non-empty dataset")
    rules = contract.get("rules")
    if not isinstance(rules, list):
        raise ValueError("Contract rules must be a list")
    seen: set[str] = set()
    for rule in rules:
        if not isinstance(rule, dict):
            raise ValueError("Each rule must be a JSON object")
        rule_id = rule.get("id")
        if not isinstance(rule_id, str) or not rule_id.strip() or rule_id in seen:
            raise ValueError(f"Rule IDs must be non-empty and unique: {rule_id!r}")
        seen.add(rule_id)
        if not isinstance(rule.get("validator"), str) or not rule["validator"].strip():
            raise ValueError(f"Rule {rule_id!r} requires a validator")
        if rule.get("severity") not in VALID_SEVERITIES:
            raise ValueError(f"Rule {rule_id!r} has an invalid severity")
        if not isinstance(rule.get("params", {}), dict):
            raise ValueError(f"Rule {rule_id!r} params must be an object")
        if not isinstance(rule.get("rationale"), str) or not rule["rationale"].strip():
            raise ValueError(f"Rule {rule_id!r} requires a rationale")


class ValidationEngine:
    def __init__(self, registry: ValidatorRegistry) -> None:
        self.registry = registry

    def execute(
        self, dataframe: Any, contract: dict[str, Any]
    ) -> list[ValidationResult]:
        validate_contract(contract)
        results = []
        for rule in contract["rules"]:
            checked, failed, message = self.registry.get(rule["validator"])(
                dataframe, rule.get("params", {})
            )
            results.append(
                ValidationResult(
                    rule_id=rule["id"],
                    validator=rule["validator"],
                    severity=rule["severity"],
                    status="passed" if failed == 0 else "failed",
                    checked_count=checked,
                    failed_count=failed,
                    message=message,
                    details={"rationale": rule["rationale"]},
                )
            )
        return results
