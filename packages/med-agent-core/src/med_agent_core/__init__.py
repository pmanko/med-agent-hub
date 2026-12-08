"""Pure-stdlib domain core for OpenMRS ChartSearchAI clinical reasoning.

This package MUST remain importable under ``python -S`` with zero third-party
dependencies and zero third-party or extension imports.
"""

from __future__ import annotations

from . import temporal
from .chart_serializer import render_chart
from .context_selection import (
    CHART_MARKER,
    RECENT_CLINICAL_CORE_LIMIT,
    TURN_RECORDS_HEADER,
    drop_oldest_completed_turns,
    is_mandatory_record,
    is_supplemental_record,
    rank_records_for_question,
    requester_line,
    selection_query_text,
    split_chart_for_prefix,
    strip_citation_tokens,
    strip_prior_assistant_citations_and_coalesce,
)
from .ports import (
    ContextEnricher,
    EnrichmentDisclosure,
    EnrichmentInput,
    EnrichmentOutput,
    InconsistentSnapshotError,
    MedicationSafetyChecker,
    SafetyCheckOutcome,
    SafetyWarningItem,
)
from .ranked_candidates import RefetchLedgerFn, resolve_ranked_hits_with_retry
from .table_blocks import (
    block_temporal_text_and_refs,
    citation_indices,
    enforce_product_citation_contract,
    normalize_product_blocks,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "CHART_MARKER",
    "ContextEnricher",
    "EnrichmentDisclosure",
    "EnrichmentInput",
    "EnrichmentOutput",
    "InconsistentSnapshotError",
    "MedicationSafetyChecker",
    "RECENT_CLINICAL_CORE_LIMIT",
    "RefetchLedgerFn",
    "SafetyCheckOutcome",
    "SafetyWarningItem",
    "TURN_RECORDS_HEADER",
    "block_temporal_text_and_refs",
    "citation_indices",
    "drop_oldest_completed_turns",
    "enforce_product_citation_contract",
    "is_mandatory_record",
    "is_supplemental_record",
    "normalize_product_blocks",
    "rank_records_for_question",
    "render_chart",
    "requester_line",
    "resolve_ranked_hits_with_retry",
    "selection_query_text",
    "split_chart_for_prefix",
    "strip_citation_tokens",
    "strip_prior_assistant_citations_and_coalesce",
    "temporal",
]
