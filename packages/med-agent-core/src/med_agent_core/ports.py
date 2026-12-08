"""Pure-stdlib hexagonal ports for optional OpenMRS clinical enrichers and safety packs.

Core ``openmrs_ai_engine`` executes QueryStore record assembly, deterministic
citation/temporal verification, and southbound OpenAI-compatible streaming.
Optional enrichment and medication-safety packs live under ``openmrs_ai_extensions``
and attach through these ``Protocol`` interfaces only when explicitly enabled via
``OPENMRS_AI_ENABLED_ENRICHERS``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Mapping, Protocol, Sequence, Tuple, runtime_checkable


@dataclass(frozen=True)
class EnrichmentDisclosure:
    """Transparency metadata surfaced in response provenance for enabled enrichers."""

    enricher_id: str
    version: str
    kind: str  # "guideline_kb" | "terminology_glossary" | "medication_safety"
    scope_summary: str
    limitations: str
    license: str = "MPL-2.0"

    def to_dict(self) -> Dict[str, str]:
        return {
            "enricher_id": self.enricher_id,
            "version": self.version,
            "kind": self.kind,
            "scope_summary": self.scope_summary,
            "limitations": self.limitations,
            "license": self.license,
        }


@dataclass(frozen=True)
class EnrichmentInput:
    """Read-only per-turn inputs supplied to an enabled ``ContextEnricher``."""

    patient_uuid: str
    question: str
    records: Sequence[Mapping[str, Any]]
    citation_map: Mapping[str, Mapping[str, Any]]
    conversation: Sequence[Mapping[str, str]]
    max_tokens: int
    token_counter: Callable[[str], int]


@dataclass(frozen=True)
class EnrichmentOutput:
    """Bounded prompt context and citable references emitted by a ``ContextEnricher``."""

    enricher_id: str
    heading: str
    prompt_block: str
    token_count: int
    disclosure: EnrichmentDisclosure
    new_references: Tuple[Mapping[str, Any], ...] = ()
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SafetyWarningItem:
    """Structured medication-safety warning compatible with ChartSearchAI ``safetyCheck``."""

    severity: str
    category: str  # "drug_drug" | "drug_allergy" | "drug_condition"
    summary: str
    substances: Tuple[str, ...] = ()
    reference_ids: Tuple[str, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "severity": self.severity,
            "category": self.category,
            "summary": self.summary,
            "substances": list(self.substances),
            "referenceIds": list(self.reference_ids),
        }


@dataclass(frozen=True)
class SafetyCheckOutcome:
    """In-process medication-safety check result mapped onto the ChartSearchAI envelope."""

    status: str  # "checked" | "limited" | "unavailable"
    package_id: str
    package_version: str
    warnings: Tuple[SafetyWarningItem, ...] = ()
    prompt_facts_block: str = ""
    drug_references: Tuple[Mapping[str, Any], ...] = ()
    issues: Tuple[str, ...] = ()

    def to_wire_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": "1.0",
            "status": self.status,
            "package": {
                "id": self.package_id,
                "version": self.package_version,
            },
            "warnings": [w.to_dict() for w in self.warnings],
            "issues": list(self.issues),
        }


@runtime_checkable
class ContextEnricher(Protocol):
    """Structural typing port (``PEP 544``) for lazy context enrichers."""

    enricher_id: str
    disclosure: EnrichmentDisclosure

    def enrich(self, inp: EnrichmentInput) -> EnrichmentOutput | None: ...


@runtime_checkable
class MedicationSafetyChecker(Protocol):
    """Structural typing port (``PEP 544``) for in-process medication-safety packs."""

    checker_id: str
    disclosure: EnrichmentDisclosure

    def evaluate(
        self,
        *,
        patient_uuid: str,
        question: str,
        records: Sequence[Mapping[str, Any]],
    ) -> SafetyCheckOutcome: ...


__all__ = [
    "ContextEnricher",
    "EnrichmentDisclosure",
    "EnrichmentInput",
    "EnrichmentOutput",
    "MedicationSafetyChecker",
    "SafetyCheckOutcome",
    "SafetyWarningItem",
]


class InconsistentSnapshotError(ValueError):
    """Raised when paginated clinical record reads disagree on snapshot identity."""
