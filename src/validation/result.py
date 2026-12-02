"""Structured results emitted by deterministic validation rules."""

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class ValidationResult:
    rule_id: str
    validator: str
    severity: str
    status: str
    checked_count: int | None
    failed_count: int | None
    message: str
    details: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
