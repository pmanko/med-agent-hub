"""Reusable clinical answer, review, grounding, and optional gather stages."""

import asyncio
import inspect
import json
import logging
import os
import re
import unicodedata
from contextlib import asynccontextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import httpx

from . import ddi_client, drug_safety, model_provisioner, router_memory, temporal
from .config import EXPERT_DRY_MULTIPLIER, llm_config, resolve_hub_build_revision
from .context_sources import (
    CHART_MARKER,
    ChatTokenCounter,
    ContextSourceError,
    InsufficientContextError,
    is_chart_message,
)
from .levels_loader import resolve_backend_model
from .prompt_loader import load_prompt

logger = logging.getLogger(__name__)

# Small-model tool-calling degrades over long chains; keep the loop short.
MAX_TOOL_ITERATIONS = 3

# The orchestrator, medical_expert, and synthesis system prompts are read from
# files per request (server/prompt_loader.load_prompt) under server/prompts/, so a
# prompt edit changes behaviour with no rebuild. A missing file fails loud — the
# files are the single source of truth.


def _tool_definitions(has_expert: bool = True) -> List[Dict[str, Any]]:
    """Optional specialist tools; evidence retrieval is owned by context sources."""
    tools: List[Dict[str, Any]] = [
        {
            "type": "function",
            "function": {
                "name": "medical_expert",
                "description": (
                    "Consult a clinical expert to interpret THIS patient's chart against "
                    "the question. The expert receives the same numbered evidence ledger, "
                    "including any KnowledgeReference records supplied by context sources. "
                    "Use for "
                    "clinical judgment and interpretation, not for plain chart lookup you "
                    "can answer yourself. Example -> "
                    'medical_expert({"query": "Given the chart\'s regimen, is it still '
                    'WHO-recommended, and what is the concern if not?"}).'
                ),
                "parameters": {
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "A focused clinical question for the expert about this chart.",
                        }
                    },
                    "required": ["query"],
                },
            },
        },
    ]
    if not has_expert:
        tools = [t for t in tools if t["function"]["name"] != "medical_expert"]
    return tools


def _prepare_drug_safety(
    chart_text: str,
    mappings: List[Dict[str, Any]],
    records: List[Dict[str, Any]],
    question: str,
    anchor: Optional[str],
    enabled: bool,
    *,
    exposure_complete: bool = False,
) -> Tuple[str, List[Dict[str, Any]], Optional[Any]]:
    """Build patient drug context and inject deterministic drug-reference records.
    patient's clinical context from the RAW querystore records (reference_date resolved the same
    way temporal grounding resolves "now" — a demo dataset has no real wall-clock activity), then
    injects matching drug-reference records into the chart. No-op (unchanged inputs, None context)
    when disabled or there is no chart to inject into."""
    if not enabled or not chart_text:
        return chart_text, mappings, None
    reference_date = temporal.resolve_anchor(
        anchor or os.environ.get("HUB_ANCHOR"),
        chart_text,
        timezone_name=os.environ.get("HUB_TIMEZONE"),
    )
    if ddi_client.ddi_service_enabled():
        return ddi_client.prepare_ddi_context(
            chart_text,
            mappings,
            records,
            question,
            reference_date,
            exposure_complete=exposure_complete,
        )
    dataset = drug_safety.load_dataset()
    patient_context = drug_safety.build_patient_context(
        records, reference_date, dataset, exposure_complete=exposure_complete
    )
    new_text, new_mappings = drug_safety.inject_drug_references(
        chart_text,
        mappings,
        question,
        patient_context.age_years,
        dataset,
        active_order_atc_codes=patient_context.active_drug_atc_codes,
    )
    return new_text, new_mappings, patient_context


def _compute_safety_check(
    patient_context: Optional[Any],
    answer_text: str,
    question: str,
    enabled: bool,
) -> "drug_safety.SafetyCheckResult":
    """Post-answer deterministic safety result with package and coverage provenance."""
    if isinstance(patient_context, ddi_client.DdiPatientContext) or (
        enabled and ddi_client.ddi_service_enabled()
    ):
        ddi_ctx = (
            patient_context
            if isinstance(patient_context, ddi_client.DdiPatientContext)
            else None
        )
        return ddi_client.compute_ddi_safety_check(
            ddi_ctx, answer_text, question, enabled
        )
    dataset = drug_safety.load_dataset()
    if not enabled:
        return drug_safety.SafetyCheckResult(
            status=drug_safety.STATUS_UNAVAILABLE,
            warnings=[],
            package=dataset.package_metadata(),
            coverage=drug_safety.build_safety_coverage(
                patient_context, execution_complete=False
            ),
            identity_confidence="unavailable",
            issues=["check_disabled"],
        )
    return drug_safety.check_answer_safety(
        answer_text, question, patient_context, dataset
    )


_INLINE_CITATION_RE = re.compile(r"\[(\d+)\]")


def _citation_indices(citations: List[int], answer: Optional[str] = None) -> List[int]:
    """Union structured citations with inline ``[N]`` markers, preserving first-seen order."""
    out: List[int] = []
    seen: set[int] = set()
    for raw in citations or []:
        try:
            idx = int(raw)
        except (TypeError, ValueError):
            continue
        if idx not in seen:
            out.append(idx)
            seen.add(idx)
    if answer:
        for match in _INLINE_CITATION_RE.finditer(answer):
            idx = int(match.group(1))
            if idx not in seen:
                out.append(idx)
                seen.add(idx)
    return out


def _normalize_product_blocks(
    blocks: List[Any],
) -> Tuple[List[Any], List[Dict[str, Any]]]:
    """Validate table rows against their declared columns and repair one safe flat form.

    JSON Schema cannot express that the keys in every ``row.cells`` object must equal the dynamic
    ``columns[*].key`` values. Small models can therefore satisfy the grammar while emitting one
    cell per row under a placeholder key. When all cells form complete, citation-consistent groups
    in declared column order, rebuild those rows deterministically. Otherwise withhold the malformed
    block and surface a blocking product-contract issue.
    """

    def valid_cell(value: Any) -> bool:
        return (
            isinstance(value, dict)
            and set(value) == {"text", "refs"}
            and isinstance(value.get("text"), str)
            and isinstance(value.get("refs"), list)
            and all(isinstance(ref, int) for ref in value["refs"])
        )

    _EMPTY_CELL_PLACEHOLDERS = frozenset(
        {"", "-", "—", "–", "n/a", "na", "none", "active", "ongoing", "current", "unknown"}
    )

    def cell_matches_column(
        column: Any, cell: Dict[str, Any], *, allow_placeholder: bool = False
    ) -> bool:
        # Only date/weight columns have a regex-verifiable text shape — most real columns
        # (Medication, Dose, Route, Frequency, ...) are free text with no such format. For those,
        # this check has no opinion and defers entirely to the citation-consistency check below
        # (every cell in a repaired group shares the same non-empty refs): that is what actually
        # proves the flat cells were grouped correctly, independent of column semantics. Treating
        # "no verifiable format" as a hard failure — the previous behavior — meant every non-date/
        # weight table was silently dropped, regardless of whether the repair was correct.
        if not isinstance(column, dict):
            return False
        descriptor = " ".join(
            str(column.get(field) or "").casefold() for field in ("key", "label")
        )
        text = str(cell.get("text") or "").strip()
        if allow_placeholder and text.casefold() in _EMPTY_CELL_PLACEHOLDERS:
            return True
        if re.search(r"\bdate\b", descriptor):
            return re.fullmatch(r"\d{4}-\d{2}-\d{2}", text) is not None
        if re.search(r"\bweight\b", descriptor):
            return (
                re.fullmatch(
                    r"-?\d+(?:\.\d+)?\s*(?:kg|kgs?|kilograms?|lb|lbs?|pounds?)",
                    text,
                    flags=re.IGNORECASE,
                )
                is not None
            )
        return True

    normalized: List[Any] = []
    issues: List[Dict[str, Any]] = []
    for position, block in enumerate(blocks or []):
        columns = block.get("columns") if isinstance(block, dict) else None
        rows = block.get("rows") if isinstance(block, dict) else None
        keys = [
            str(column.get("key") or "").strip()
            for column in (columns or [])
            if isinstance(column, dict)
        ]
        base_valid = (
            isinstance(block, dict)
            and block.get("kind") == "table"
            and isinstance(block.get("title"), str)
            and isinstance(columns, list)
            and len(keys) == len(columns)
            and bool(keys)
            and all(keys)
            and len(set(keys)) == len(keys)
            and isinstance(rows, list)
            and bool(rows)
        )
        row_cells = [
            row.get("cells") if isinstance(row, dict) else None for row in (rows or [])
        ]

        def canonical_row_cells(cells: Any) -> Optional[Dict[str, Any]]:
            if (
                not isinstance(cells, dict)
                or not cells
                or len(cells) > len(keys)
                or not all(valid_cell(cell) for cell in cells.values())
            ):
                return None
            if set(cells) == set(keys):
                return cells
            remapped: Dict[str, Any] = {}
            used_cols: set[str] = set()
            for ck, cell in cells.items():
                ck_str = str(ck or "").strip()
                if not ck_str:
                    return None
                exact_cols = [
                    (col, col_key)
                    for col, col_key in zip(columns or [], keys)
                    if col_key not in used_cols
                    and ck_str in {col_key, str((col or {}).get("label") or "").strip()}
                ]
                if len(exact_cols) == 1:
                    chosen_col, chosen_key = exact_cols[0]
                else:
                    folded = ck_str.casefold()
                    ci_cols = [
                        (col, col_key)
                        for col, col_key in zip(columns or [], keys)
                        if col_key not in used_cols
                        and folded
                        in {
                            t.casefold()
                            for t in (col_key, str((col or {}).get("label") or "").strip())
                            if t
                        }
                    ]
                    if len(ci_cols) != 1:
                        return None
                    chosen_col, chosen_key = ci_cols[0]
                if ck != chosen_key and not cell_matches_column(
                    chosen_col, cell, allow_placeholder=True
                ):
                    return None
                used_cols.add(chosen_key)
                remapped[chosen_key] = cell
            for col_key in keys:
                if col_key not in remapped:
                    remapped[col_key] = {"text": "", "refs": []}
            return remapped

        canonical_cells = (
            [canonical_row_cells(cells) for cells in row_cells] if base_valid else []
        )
        if base_valid and all(c is not None for c in canonical_cells):
            non_empty_cols = [
                (col, col_key)
                for col, col_key in zip(columns or [], keys)
                if any(
                    str((c or {}).get(col_key, {}).get("text") or "").strip()
                    for c in canonical_cells
                )
            ]
            if not non_empty_cols:
                issues.append(
                    {
                        "id": "table_contract",
                        "status": "fail",
                        "severity": "block",
                        "reason": (
                            f"Structured table {position + 1} was withheld because every column was empty."
                        ),
                        "source_indices": _block_temporal_text_and_refs([block])[1],
                    }
                )
                continue
            kept_keys = [col_key for _col, col_key in non_empty_cols]
            pruned_cells = [
                {col_key: c[col_key] for col_key in kept_keys}
                for c in canonical_cells
                if c is not None
            ]
            if len(kept_keys) == len(keys) and all(
                c == orig for c, orig in zip(pruned_cells, row_cells)
            ):
                normalized.append(block)
            else:
                repaired = dict(block)
                repaired["columns"] = [col for col, _col_key in non_empty_cols]
                repaired["rows"] = [{"cells": c} for c in pruned_cells]
                normalized.append(repaired)
            continue

        repairable = (
            base_valid
            and len(row_cells) % len(keys) == 0
            and all(
                isinstance(cells, dict)
                and len(cells) == 1
                and all(valid_cell(cell) for cell in cells.values())
                for cells in row_cells
            )
        )
        repaired_rows: List[Dict[str, Any]] = []
        if repairable:
            flat_cells = [next(iter(cells.values())) for cells in row_cells]
            for start in range(0, len(flat_cells), len(keys)):
                group = flat_cells[start : start + len(keys)]
                ref_sets = {tuple(cell["refs"]) for cell in group}
                if (
                    len(ref_sets) != 1
                    or not next(iter(ref_sets), ())
                    or not all(
                        cell_matches_column(column, cell)
                        for column, cell in zip(columns, group)
                    )
                ):
                    repairable = False
                    break
                repaired_rows.append(
                    {"cells": {key: cell for key, cell in zip(keys, group)}}
                )
        if repairable:
            repaired = dict(block)
            repaired["rows"] = repaired_rows
            normalized.append(repaired)
            continue

        issues.append(
            {
                "id": "table_contract",
                "status": "fail",
                "severity": "block",
                "reason": (
                    f"Structured table {position + 1} was withheld because its row cells did not "
                    "match the declared column keys and could not be repaired safely."
                ),
                "source_indices": _block_temporal_text_and_refs([block])[1]
                if isinstance(block, dict)
                else [],
            }
        )
    return normalized, issues


def _enforce_product_citation_contract(
    answer: str, citations: List[int], blocks: List[Any]
) -> Tuple[str, List[int], List[Dict[str, Any]]]:
    """Canonicalize explicit citation usage for product envelopes without mutating prose.

    Grouped bracket lists (e.g. ``[19, 17]``) are expanded into separate ``[19][17]`` tokens so
    inline link renderers match every cited record. Explicit inline markers and table-cell refs take
    precedence when present; otherwise declared top-level ``citations`` remain attached cleanly so
    downstream reference resolution and grounding still cover every declared source without
    editing prose or blocking on unscoped arrays.
    """
    answer, _grouped_indices = temporal.canonicalize_citations(answer)
    declared = _citation_indices(citations)
    inline = _citation_indices([], answer)
    block_refs = _block_temporal_text_and_refs(blocks or [])[1]
    explicit = _citation_indices(inline + block_refs)
    if explicit:
        return answer, explicit, []
    return answer, declared, []


def _resolve_references(
    citations: List[int],
    mappings: List[Dict[str, Any]],
    *,
    answer: Optional[str] = None,
    blocks: Optional[List[Any]] = None,
    grounding_status: Optional[str] = None,
    answer_usage_location: str = "answer",
) -> List[Dict[str, Any]]:
    """Resolve 1-based ``[N]`` citation indices into rich reference objects using chart mappings.

    ``grounding_status`` is a UI lifecycle hint, not a verdict. Product staged profiles use
    ``checking`` for immediately resolved references; final grounding verdicts are attached by
    ``_ground_references`` only after optional answer review has produced the final answer.
    """
    by_index = {
        m.get("index"): m for m in (mappings or []) if isinstance(m.get("index"), int)
    }
    block_refs = _block_temporal_text_and_refs(blocks or [])[1]
    refs: List[Dict[str, Any]] = []
    for c in _citation_indices(list(citations or []) + block_refs, answer):
        m = by_index.get(c)
        if not m:
            refs.append(
                {
                    "index": c,
                    "resolutionStatus": "unresolved",
                    "support": UNCHECKED,
                    "groundingStatus": "unchecked",
                    "grounded": None,
                    "usage": _reference_usages(
                        answer or "", blocks or [], c, citations, answer_usage_location
                    ),
                }
            )
            continue
        ref = {
            "index": c,
            "sourceId": m.get("sourceId"),
            "source": m.get("source"),
            "resourceType": m.get("resourceType"),
            "resourceUuid": m.get("resourceUuid"),
            "date": m.get("date"),
            "title": m.get("title") or "",
            "sourceText": m.get("text") or "",
            "provenance": dict(m.get("provenance") or {}),
            "resolutionStatus": "resolved",
            "usage": _reference_usages(
                answer or "", blocks or [], c, citations, answer_usage_location
            ),
        }
        if m.get("group"):
            ref["group"] = m.get("group")
        if grounding_status:
            ref["groundingStatus"] = grounding_status
            if grounding_status == "checking":
                ref["grounded"] = None
        refs.append(ref)
    return refs


def _reference_usages(
    answer: str,
    blocks: List[Any],
    index: int,
    structured_citations: List[int],
    answer_location: str = "answer",
) -> List[Dict[str, Any]]:
    usages: List[Dict[str, Any]] = [
        {"location": answer_location, "text": fragment}
        for fragment in _claim_fragments_for_index(answer, index)
    ]
    block_refs = _block_temporal_text_and_refs(blocks or [])[1]
    if index in (structured_citations or []) and index not in block_refs and not usages:
        usages.append({"location": answer_location, "text": answer})

    def walk(value: Any, path: str) -> None:
        if isinstance(value, dict):
            refs = value.get("refs")
            if isinstance(refs, list) and index in refs:
                text = value.get("text")
                usages.append(
                    {
                        "location": "block",
                        "path": path,
                        "text": str(text) if text is not None else "",
                    }
                )
            for key, child in value.items():
                if key != "refs":
                    walk(child, f"{path}.{key}" if path else str(key))
        elif isinstance(value, list):
            for position, child in enumerate(value):
                walk(child, f"{path}[{position}]")

    walk(blocks or [], "blocks")
    return usages


def _claim_fragments_for_index(answer: str, index: int) -> List[str]:
    """Return answer fragments whose text explicitly cites ``[index]``."""
    if not answer:
        return []
    marker = f"[{index}]"
    # Sentence-ish split first; if the model writes dense clauses, the whole cited sentence is still
    # a conservative claim scope for the lightweight hub grounding pass.
    pieces = re.split(r"(?<=[.!?])\s+|\n+", answer)
    fragments = [p for p in pieces if marker in p]
    if not fragments and marker in answer:
        fragments = [answer]
    return fragments


_RANGE_OPENER_RE = re.compile(
    r"\b(?:from|between|increas\w*|decreas\w*|rose|rising|fell|falling|dropp\w*|trend\w*|chang\w*)\b",
    re.I,
)
# The joiner must lead straight to the second endpoint's number ("to 67 cm", "and 6.4 kg"); an "and"
# that starts another item ("and pulse was 80 bpm") is not a range.
_RANGE_JOINER_RE = re.compile(
    r"\s*,?\s*(?:to|and|through|versus|vs\.?)\s+(?:about\s+|approximately\s+|~\s*)?[-+\u2212]?\d",
    re.I,
)


def _citation_clusters(text: str) -> List[Dict[str, Any]]:
    """Partition ``text`` into citation clusters for per-item grounding.

    Adjacent markers with no word-bearing text between them (a collective claim like a
    ``74 kg ... to 71 kg [1][2]`` change, whose sources are checked TOGETHER) stay in ONE
    cluster; markers each preceded by their own item text (an enumeration like
    ``cotrimoxazole [2], lamivudine [3]``) each form their OWN cluster so each is grounded
    against only its own source — the fix for compound-citation verdict coupling. Each cluster's
    claim is its text span with citation markers stripped; a cluster owns the span from the end of
    the previous cluster's last marker to the start of the next cluster (the final cluster runs to
    end-of-text, so trailing punctuation is preserved). Returns ``[{"indices": [int, ...],
    "claim": str}, ...]`` in order; empty when ``text`` cites nothing."""
    markers = list(_INLINE_CITATION_RE.finditer(text or ""))
    if not markers:
        return []
    spans: List[Dict[str, Any]] = []
    prev_end = 0
    for marker in markers:
        idx = int(marker.group(1))
        between = text[prev_end : marker.start()]
        if not spans or re.search(r"\w", between):
            spans.append(
                {"indices": [idx], "text_start": prev_end, "last_end": marker.end()}
            )
        else:
            spans[-1]["indices"].append(idx)
            spans[-1]["last_end"] = marker.end()
        prev_end = marker.end()
    # A range or change cited at both ends ("from 65.5 cm [1] to 67 cm [2]", "between 6.1 kg [3]
    # and 6.4 kg [4]") is one claim its endpoints support together; split, neither end's source
    # can support the trend or range on its own.
    merged: List[Dict[str, Any]] = []
    for span in spans:
        if merged:
            previous = merged[-1]
            opener = text[previous["text_start"] : previous["last_end"]]
            lead = text[previous["last_end"] :]
            if _RANGE_OPENER_RE.search(
                _INLINE_CITATION_RE.sub("", opener)
            ) and _RANGE_JOINER_RE.match(lead):
                previous["indices"].extend(span["indices"])
                previous["last_end"] = span["last_end"]
                continue
        merged.append(dict(span, indices=list(span["indices"])))
    spans = merged
    clusters: List[Dict[str, Any]] = []
    for position, span in enumerate(spans):
        span_end = (
            spans[position + 1]["text_start"]
            if position + 1 < len(spans)
            else len(text)
        )
        claim = _INLINE_CITATION_RE.sub("", text[span["text_start"] : span_end]).strip()
        clusters.append({"indices": span["indices"], "claim": claim})
    return clusters


# Every citation check lists the patient facts a statement gives and looks each up in the
# cited records. Asking for the facts first keeps a checker from rejecting a sentence for its
# interpretation (told only to ignore interpretation, the Qwen checkers answered NO to every
# pair), and "differs" separates a contradiction from a fact the record simply does not hold.
_ATTRIBUTION_SYSTEM_PROMPT = (
    "You check what clinical statements attribute to patient records. For each PAIR, first copy "
    "the patient facts the STATEMENT gives that could come from a record: values with units, dates, "
    "drug names, results, diagnoses, statuses, stages. Leave out interpretation, advice, risks and "
    "general medical knowledge. Then mark each fact: found (the SOURCE states it, allowing "
    "different wording or date format), differs (the SOURCE states another value, date or status "
    "for the same thing; copy what it states into source_value) or not_found (the SOURCE says "
    "nothing about it). When the statement gives no patient fact, give one fact for the guidance "
    "or knowledge it states and mark it found only if the SOURCE states that guidance. Use only "
    "the SOURCE text. Return one entry per pair, in the same order, as JSON: "
    '{"pairs": [{"facts": [{"fact": "...", "status": "found"|"differs"|"not_found", '
    '"source_value": "..."}]}, ...]}.'
)

_ATTRIBUTION_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "attribution_verdicts",
        "schema": {
            "type": "object",
            "properties": {
                "pairs": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "facts": {
                                "type": "array",
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "fact": {"type": "string"},
                                        "status": {
                                            "type": "string",
                                            "enum": ["found", "differs", "not_found"],
                                        },
                                        "source_value": {"type": "string"},
                                    },
                                    "required": ["fact", "status"],
                                },
                            },
                        },
                        "required": ["facts"],
                    },
                },
            },
            "required": ["pairs"],
        },
    },
}

SUPPORTED, CONTRADICTED, NOT_ADDRESSED, UNCHECKED = (
    "supported",
    "contradicted",
    "not_addressed",
    "unchecked",
)


def _as_verdict(value: Any) -> Dict[str, Any]:
    """A citation verdict as ``_support_from_facts`` shapes it; a bare boolean (an older
    checker or a stub) reads as supported, contradicted or, for None, unchecked."""
    if isinstance(value, dict) and value.get("support"):
        return {"facts": [], "not_found": None, "chart_value": None, **value}
    support = (
        SUPPORTED if value is True else CONTRADICTED if value is False else UNCHECKED
    )
    return {"support": support, "facts": [], "not_found": None, "chart_value": None}


def _support_of(reference: Mapping[str, Any]) -> str:
    """A reference's support verdict, derived from ``groundingStatus`` when it carries none."""
    support = reference.get("support")
    if support in {SUPPORTED, CONTRADICTED, NOT_ADDRESSED, UNCHECKED}:
        return str(support)
    return {
        "verified": SUPPORTED,
        "unsupported": CONTRADICTED,
        "mixed": CONTRADICTED,
    }.get(str(reference.get("groundingStatus") or ""), UNCHECKED)


def _check_support(check: Mapping[str, Any]) -> str:
    """A grounding check's support verdict, derived from its status when it carries none."""
    support = check.get("support")
    if support in {SUPPORTED, CONTRADICTED, NOT_ADDRESSED, UNCHECKED}:
        return str(support)
    return {"verified": SUPPORTED, "unsupported": CONTRADICTED}.get(
        str(check.get("status") or ""), UNCHECKED
    )


def _support_from_facts(facts: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Derive one citation verdict from the checker's fact list.

    A fact the record states differently contradicts the statement; a fact the record does not
    hold leaves the statement not addressed; every fact found is supported. The checker's own
    one-word verdict is never used: in run 5ac27952 it said "not supported" after finding every
    fact in 18 of 28 cases.
    """
    clean = [
        {
            "fact": str(fact.get("fact") or "").strip(),
            "status": str(fact.get("status") or "").strip(),
            **(
                {"source_value": str(fact.get("source_value") or "").strip()}
                if str(fact.get("source_value") or "").strip()
                else {}
            ),
        }
        for fact in facts
        if isinstance(fact, dict) and str(fact.get("fact") or "").strip()
    ]
    statuses = {fact["status"] for fact in clean}
    valid_differs = [
        f for f in clean if f["status"] == "differs" and f.get("source_value")
    ]
    malformed_differs = any(
        f["status"] == "differs" and not f.get("source_value") for f in clean
    )
    if valid_differs:
        support = CONTRADICTED
    elif malformed_differs:
        support = UNCHECKED
    elif "not_found" in statuses:
        support = NOT_ADDRESSED
    elif clean and statuses <= {"found"}:
        support = SUPPORTED
    else:
        support = UNCHECKED
    return {
        "support": support,
        "facts": clean,
        "not_found": "; ".join(f["fact"] for f in clean if f["status"] == "not_found")
        or None,
        "chart_value": "; ".join(
            f"{f['fact']}: the record states {f['source_value']}" for f in valid_differs
        )
        or None,
    }


def _default_grounding_temperature(model: str) -> Optional[float]:
    """Default entailment-grounding temperature when no explicit profile knob is passed."""
    return 0.7 if "qwen3" in (model or "").lower() else None


async def _entailment_verdicts(
    client: httpx.AsyncClient,
    model: str,
    pairs: List[Tuple[str, str]],
    *,
    temperature: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Batched citation check: one call for the whole batch (the single-slot router makes per-pair
    fan-out no faster), a fresh one-shot message list, a json_schema response_format. ``pairs``
    are ``(source_text, statement)``. Returns one verdict per pair as ``_support_from_facts``
    builds it. FAIL-OPEN to ``unchecked`` for every pair on any call or parse failure, or if
    the model returns fewer entries than pairs: a flaky check must never fabricate a verdict.
    Runs with the repetition penalty off; DRY garbles the dates a checker copies."""
    if not pairs:
        return []
    body = "\n\n".join(
        f"PAIR {i + 1}:\nSOURCE: {source or '(none)'}\nSTATEMENT: {statement or '(none)'}"
        for i, (source, statement) in enumerate(pairs)
    )
    user = _ATTRIBUTION_SYSTEM_PROMPT + "\n\n" + body
    unchecked = {
        "support": UNCHECKED,
        "facts": [],
        "not_found": None,
        "chart_value": None,
    }
    effective_temperature = (
        _default_grounding_temperature(model)
        if temperature is None
        else float(temperature)
    )
    chat_kwargs: Dict[str, Any] = {
        "response_format": _ATTRIBUTION_RF,
        "dry_multiplier": 0.0,
    }
    if effective_temperature is not None:
        chat_kwargs["temperature"] = effective_temperature
    try:
        msg = await _chat(
            client,
            model,
            [{"role": "user", "content": user}],
            **chat_kwargs,
        )
        obj = json.loads(_message_text(msg))
        entries = obj.get("pairs") if isinstance(obj, dict) else None
        if not isinstance(entries, list) or len(entries) < len(pairs):
            raise ValueError("attribution response missing or truncated 'pairs' array")
    except InsufficientContextError:
        raise
    except Exception:
        logger.warning(
            "citation check[%s] call failed/unparseable -> all %d pair(s) unchecked",
            model,
            len(pairs),
        )
        return [dict(unchecked) for _ in pairs]
    out: List[Dict[str, Any]] = []
    for i in range(len(pairs)):
        entry = entries[i] if i < len(entries) else None
        facts = entry.get("facts") if isinstance(entry, dict) else None
        out.append(
            _support_from_facts(facts) if isinstance(facts, list) else dict(unchecked)
        )
    return out


_CITATION_BATCH = 4


async def _bounded_entailment_verdicts(
    client: httpx.AsyncClient,
    model: str,
    pairs: List[Tuple[str, str]],
    *,
    temperature: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Check pairs in batches of ``_CITATION_BATCH`` (small models lose track of long batches),
    splitting a batch further only when exact token measurement overflows."""
    options: Dict[str, Any] = {}
    if temperature is not None:
        options["temperature"] = temperature

    async def check(items: List[Tuple[str, str]]) -> List[Dict[str, Any]]:
        try:
            return await _entailment_verdicts(client, model, items, **options)
        except InsufficientContextError:
            if len(items) == 1:
                logger.warning(
                    "citation check[%s] single pair exceeds context -> unchecked",
                    model,
                )
                return [
                    {
                        "support": UNCHECKED,
                        "facts": [],
                        "not_found": None,
                        "chart_value": None,
                    }
                ]
            midpoint = len(items) // 2
            return await check(items[:midpoint]) + await check(items[midpoint:])

    out: List[Dict[str, Any]] = []
    for start in range(0, len(pairs), _CITATION_BATCH):
        out.extend(await check(pairs[start : start + _CITATION_BATCH]))
    return out


# The older status field each client reads, derived from ``support``: a fact the record does
# not hold is neither verified nor unsupported, so it reads as unchecked there.
_GROUNDING_STATUS_FOR_SUPPORT = {
    SUPPORTED: "verified",
    CONTRADICTED: "unsupported",
    NOT_ADDRESSED: "unchecked",
    UNCHECKED: "unchecked",
}

_FOLDED_OVERLAP_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "that",
        "this",
        "was",
        "were",
        "has",
        "had",
        "have",
        "are",
        "is",
        "not",
        "patient",
        "takes",
        "taking",
        "documented",
        "recorded",
        "noted",
        "reported",
        "measured",
        "showed",
        "shows",
        "current",
        "last",
        "visit",
        "date",
        "status",
        "result",
        "value",
        "level",
        "count",
    }
)


def _folded_negative_support(
    group: Mapping[str, Any],
    references: Sequence[Mapping[str, Any]],
    mapping_by_index: Mapping[Any, Mapping[str, Any]],
    normalize_fact: Callable[[str], str],
) -> str:
    """Distinguish a missing fact (not_addressed) from a contradiction when a folded check
    supplies a boolean False without an explicit status."""
    claim = str(group.get("claim") or "")
    norm_claim = normalize_fact(claim)
    if not norm_claim:
        return NOT_ADDRESSED
    source_texts: List[str] = []
    source_dates: set[str] = set()
    for ref_position in group.get("references") or []:
        if not (0 <= ref_position < len(references)):
            continue
        idx = references[ref_position].get("index")
        mapping = mapping_by_index.get(idx) or {}
        text = str(mapping.get("text") or "").strip()
        if text:
            source_texts.append(text)
        date = str(mapping.get("date") or "").strip()
        if date:
            source_dates.add(date)
    claim_dates = set(re.findall(r"\b\d{4}-\d{2}-\d{2}\b", claim))
    if claim_dates and source_dates and not (claim_dates <= source_dates):
        return CONTRADICTED
    has_negation = bool(
        re.search(
            r"\b(?:no|not|never|without|denies|denied|negative|absent)\b",
            claim,
            re.I,
        )
    )
    value_parts = [
        normalize_fact(text.split(":", 1)[1] if ":" in text else text)
        for text in source_texts
        if text
    ]
    value_parts = [vp for vp in value_parts if vp]
    if value_parts and not has_negation and all(vp in norm_claim for vp in value_parts):
        return NOT_ADDRESSED
    claim_tokens = {
        tok
        for tok in re.findall(r"[a-z][a-z0-9]{1,}", norm_claim)
        if tok not in _FOLDED_OVERLAP_STOPWORDS
    }
    source_tokens = {
        tok
        for text in source_texts
        for tok in re.findall(r"[a-z][a-z0-9]{1,}", normalize_fact(text))
        if tok not in _FOLDED_OVERLAP_STOPWORDS
    }
    if not (claim_tokens & source_tokens):
        return NOT_ADDRESSED
    return CONTRADICTED


async def _ground_references(
    client: httpx.AsyncClient,
    model: str,
    answer: str,
    references: List[Dict[str, Any]],
    mappings: List[Dict[str, Any]],
    *,
    deterministic_checks: Optional[List[Dict[str, Any]]] = None,
    index_verdicts: Optional[Mapping[Any, Any]] = None,
    temperature: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Ground final claims against their cited source sets in context-bounded sequential batches.

    A sentence may rely on multiple citations collectively (for example, two dated weights support
    a change claim). Grouping identical usage text prevents each source from being incorrectly asked
    to support the entire multi-source sentence by itself.

    With ``index_verdicts`` (grounding folded into the review), no entailment call is made: a claim
    is supported when the reviewer supported every record it cites, unsupported when it rejected
    any, and unchecked when it judged none or only some of them.

    Every reference gets ``support`` (supported, contradicted, not_addressed, unchecked) beside
    the older ``groundingStatus``; only a contradiction is a failure, a fact the record does not
    hold is neutral.
    """
    mapping_by_index = {
        mapping.get("index"): mapping
        for mapping in (mappings or [])
        if isinstance(mapping.get("index"), int)
    }
    text_by_index = {
        index: " ".join(
            str(part) for part in (mapping.get("date"), mapping.get("text")) if part
        )
        for index, mapping in mapping_by_index.items()
    }

    groups: List[Dict[str, Any]] = []
    group_by_key: Dict[Tuple[str, str, str], int] = {}
    groups_by_reference: List[List[int]] = [[] for _ in (references or [])]
    for ref_position, ref in enumerate(references or []):
        idx = ref.get("index")
        idx = idx if isinstance(idx, int) else -1
        mapping = mapping_by_index.get(idx) or {}
        source = str(text_by_index.get(idx) or "").strip()
        source_facts = [str(mapping.get("date") or "").strip()]
        source_text = str(mapping.get("text") or "").strip()
        if ":" in source_text:
            source_facts.append(source_text.rsplit(":", 1)[-1].strip())
        source_facts = [fact for fact in source_facts if fact]
        usages = [
            usage for usage in (ref.get("usage") or []) if isinstance(usage, dict)
        ]
        if not usages:
            usages = [
                {"location": "answer", "text": fragment}
                for fragment in _claim_fragments_for_index(answer or "", idx)
            ]
        for usage in usages:
            usage_text = str(usage.get("text") or "")
            # Enumeration split: when this citation sits in exactly ONE of several clusters (its own
            # item, e.g. one drug in a comma-separated list), scope its claim to that item so it is
            # grounded against only its own source instead of a combined multi-item verdict. Collective
            # claims (adjacent markers -> a single cluster) and citations reused across clusters fall
            # back to the whole-usage claim, preserving combined-source and deterministic-temporal
            # behavior. Single-index parsing is deliberate (see _INLINE_CITATION_RE): a value bracket
            # like [120, 80] is never a marker, so it is never split into phantom references.
            clusters = _citation_clusters(usage_text)
            idx_clusters = [
                cluster for cluster in clusters if idx in cluster["indices"]
            ]
            if len(clusters) > 1 and len(idx_clusters) == 1:
                claim = idx_clusters[0]["claim"]
            else:
                claim = _INLINE_CITATION_RE.sub("", usage_text).strip()
            if not claim or not source:
                continue
            key = (
                str(usage.get("location") or "answer"),
                str(usage.get("path") or ""),
                claim,
            )
            group_position = group_by_key.get(key)
            if group_position is None:
                group_position = len(groups)
                group_by_key[key] = group_position
                groups.append(
                    {
                        "claim": claim,
                        "location": key[0],
                        "path": key[1],
                        "sources": [],
                        "source_facts": [],
                        "references": [],
                    }
                )
            group = groups[group_position]
            if ref_position not in group["references"]:
                group["references"].append(ref_position)
                for fact in source_facts:
                    if fact not in group["source_facts"]:
                        group["source_facts"].append(fact)
                source_item = f"[{idx}] {source}"
                group["sources"].append(source_item)
                group.setdefault("facts_by_reference", {})[ref_position] = source_facts
            if (
                ref_position in group["references"]
                and group_position not in groups_by_reference[ref_position]
            ):
                groups_by_reference[ref_position].append(group_position)

    def normalize_fact(value: str) -> str:
        text = unicodedata.normalize("NFKC", value or "").casefold()
        text = re.sub(r"[\u2010-\u2015\u2212]", "-", text)
        text = re.sub(r"(?<![\w.])(-?\d+)\.0+(?=\D|$)", r"\1", text)
        return " ".join(text.split())

    # A table cell that copies a record's date or value exactly is checked without a model,
    # whether it cites one record or several that share the fact (two weights on one date).
    deterministic_methods = {
        position: "deterministic_exact"
        for position, group in enumerate(groups)
        if group["location"] == "block"
        and group["references"]
        and normalize_fact(group["claim"])
        and all(
            any(
                normalize_fact(group["claim"]) == normalize_fact(fact)
                for fact in (group.get("facts_by_reference") or {}).get(position, [])
            )
            for position in group["references"]
        )
    }
    for position, group in enumerate(groups):
        if position in deterministic_methods:
            continue
        source_indices = sorted(
            {
                references[reference_position].get("index")
                for reference_position in group["references"]
                if isinstance(references[reference_position].get("index"), int)
            }
        )
        normalized_claim = normalize_fact(_INLINE_CITATION_RE.sub("", group["claim"]))
        if not normalized_claim or not source_indices:
            continue
        for check in deterministic_checks or []:
            check_indices = sorted(
                {
                    index
                    for index in (check.get("source_indices") or [])
                    if isinstance(index, int)
                }
            )
            check_claim = normalize_fact(
                _INLINE_CITATION_RE.sub("", str(check.get("claim") or ""))
            )
            if (
                check.get("status") == "pass"
                and check_claim == normalized_claim
                and check_indices == source_indices
            ):
                deterministic_methods[position] = "deterministic_temporal"
                break
    deterministic_positions = set(deterministic_methods)
    checkable_positions = [
        position
        for position, group in enumerate(groups)
        if group["sources"] and position not in deterministic_positions
    ]
    pairs = [
        ("\n".join(groups[i]["sources"]), groups[i]["claim"])
        for i in checkable_positions
    ]
    blank = {"facts": [], "not_found": None, "chart_value": None}
    if index_verdicts is not None:
        usage_offsets: Dict[int, int] = {}
        verdicts = []
        for position in checkable_positions:
            group = groups[position]
            judged = []
            for reference_position in group["references"]:
                idx = references[reference_position].get("index")
                specific = None
                if isinstance(idx, int):
                    for key, val in index_verdicts.items():
                        if (
                            isinstance(key, tuple)
                            and len(key) == 3
                            and key[0] == idx
                            and (
                                (key[1] and key[1] == group["path"])
                                or (
                                    key[2]
                                    and normalize_fact(key[2])
                                    == normalize_fact(group["claim"])
                                )
                            )
                        ):
                            specific = val
                            break
                if specific is not None:
                    judged.append(specific)
                    continue
                raw_val = index_verdicts.get(idx)
                if isinstance(raw_val, list):
                    offset = usage_offsets.get(idx, 0)
                    judged.append(raw_val[offset] if offset < len(raw_val) else None)
                    usage_offsets[idx] = offset + 1
                else:
                    judged.append(raw_val)
            if not judged or any(
                value is None or value == UNCHECKED for value in judged
            ):
                verdicts.append({**blank, "support": UNCHECKED})
            elif any(value == CONTRADICTED for value in judged):
                verdicts.append({**blank, "support": CONTRADICTED})
            elif any(value == NOT_ADDRESSED for value in judged):
                verdicts.append({**blank, "support": NOT_ADDRESSED})
            elif any(value is False for value in judged):
                verdicts.append(
                    {
                        **blank,
                        "support": _folded_negative_support(
                            group, references, mapping_by_index, normalize_fact
                        ),
                    }
                )
            elif all(value is True or value == SUPPORTED for value in judged):
                verdicts.append({**blank, "support": SUPPORTED})
            else:
                verdicts.append({**blank, "support": UNCHECKED})
    else:
        entailment_options: Dict[str, Any] = {}
        if temperature is not None:
            try:
                params = inspect.signature(_bounded_entailment_verdicts).parameters
                if "temperature" in params or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
                ):
                    entailment_options["temperature"] = temperature
            except (TypeError, ValueError):
                entailment_options["temperature"] = temperature
        verdicts = [
            _as_verdict(value)
            for value in (
                await _bounded_entailment_verdicts(
                    client, model, pairs, **entailment_options
                )
                if pairs
                else []
            )
        ]
    verdict_by_position = {
        **{
            position: {**blank, "support": SUPPORTED}
            for position in deterministic_positions
        },
        **dict(zip(checkable_positions, verdicts)),
    }

    grounded_refs: List[Dict[str, Any]] = []
    for i, ref in enumerate(references or []):
        out = dict(ref)
        if out.get("resolutionStatus") == "unresolved":
            out["support"] = UNCHECKED
            out["groundingStatus"] = _GROUNDING_STATUS_FOR_SUPPORT[UNCHECKED]
            out["grounded"] = None
            grounded_refs.append(out)
            continue
        grounding_checks = []
        for group_position in groups_by_reference[i]:
            group = groups[group_position]
            group_verdict = verdict_by_position.get(group_position) or {
                **blank,
                "support": UNCHECKED,
            }
            support = group_verdict["support"]
            grounding_check = {
                "status": _GROUNDING_STATUS_FOR_SUPPORT[support],
                "support": support,
                "claim": group["claim"],
                "location": group["location"],
                "path": group["path"],
                "source_indices": sorted(
                    {
                        references[position].get("index")
                        for position in group["references"]
                        if isinstance(references[position].get("index"), int)
                    }
                ),
            }
            if group_position in deterministic_positions:
                grounding_check["method"] = deterministic_methods[group_position]
            if group_verdict.get("facts"):
                grounding_check["facts"] = group_verdict["facts"]
            if group_verdict.get("not_found"):
                grounding_check["not_found"] = group_verdict["not_found"]
            if group_verdict.get("chart_value"):
                grounding_check["chart_value"] = group_verdict["chart_value"]
            grounding_checks.append(grounding_check)
        supports = {check["support"] for check in grounding_checks}
        if not grounding_checks or UNCHECKED in supports:
            aggregate_support = UNCHECKED
        elif CONTRADICTED in supports:
            aggregate_support = CONTRADICTED
        elif NOT_ADDRESSED in supports:
            aggregate_support = NOT_ADDRESSED
        else:
            aggregate_support = SUPPORTED
        out["grounded"] = {SUPPORTED: True, CONTRADICTED: False}.get(aggregate_support)
        out["support"] = aggregate_support
        out["groundingStatus"] = _GROUNDING_STATUS_FOR_SUPPORT[aggregate_support]
        out["groundingChecks"] = grounding_checks
        source_set = sorted(
            {
                references[position].get("index")
                for group_position in groups_by_reference[i]
                for position in groups[group_position]["references"]
                if isinstance(references[position].get("index"), int)
            }
        )
        if len(source_set) > 1:
            out["groundingScope"] = "source_set"
            out["groundingGroup"] = source_set
        elif source_set:
            out["groundingScope"] = "record"
        grounded_refs.append(out)
    return grounded_refs


_ANSWER_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+|\n+")


def _answer_claims(answer_text: str, blocks: Optional[List[Any]] = None) -> List[str]:
    """The sentences of an answer, citations removed, plus each structured table row."""
    claims = [
        _INLINE_CITATION_RE.sub("", part).strip()
        for part in _ANSWER_SENTENCE_RE.split(answer_text or "")
    ]
    for block in blocks or []:
        if not isinstance(block, dict):
            continue
        columns = block.get("columns") if isinstance(block.get("columns"), list) else []
        labels = {
            str(col.get("key") or ""): str(
                col.get("label") or col.get("key") or ""
            ).strip()
            for col in columns
            if isinstance(col, dict) and col.get("key")
        }
        rows = block.get("rows")
        if isinstance(rows, list):
            for row in rows:
                cells = row.get("cells") if isinstance(row, dict) else None
                if isinstance(cells, dict):
                    parts = []
                    ordered_keys = [
                        str(col.get("key"))
                        for col in columns
                        if isinstance(col, dict) and str(col.get("key")) in cells
                    ]
                    for key in ordered_keys + [
                        k for k in cells if k not in ordered_keys
                    ]:
                        cell = cells.get(key)
                        text = (
                            str(cell.get("text") or "")
                            if isinstance(cell, dict)
                            else str(cell or "")
                        )
                        text = _INLINE_CITATION_RE.sub("", text).strip()
                        if not text:
                            continue
                        label = labels.get(key, "")
                        parts.append(f"{label}: {text}" if label else text)
                    if parts:
                        claims.append(" | ".join(parts))
                else:
                    row_text, _ = _block_temporal_text_and_refs([row])
                    for line in (row_text or "").splitlines():
                        claims.append(_INLINE_CITATION_RE.sub("", line).strip())
        else:
            block_text, _ = _block_temporal_text_and_refs([block])
            for line in (block_text or "").splitlines():
                claims.append(_INLINE_CITATION_RE.sub("", line).strip())
    return [claim for claim in claims if any(c.isalnum() for c in claim)]


def _agreement_record(
    model: str,
    second_text: str,
    claims: List[str],
    verdicts: List[Dict[str, Any]],
    *,
    second_blocks: Optional[List[Any]] = None,
) -> Dict[str, Any]:
    """What the second writer agreed with, claim by claim: ``agreed`` (every fact stated),
    ``differs`` (a fact stated differently, with the other reading), ``unverified`` (not stated).
    """
    status_for = {
        SUPPORTED: "agreed",
        CONTRADICTED: "differs",
        NOT_ADDRESSED: "unverified",
    }
    rows = []
    for claim, verdict in zip(claims, verdicts):
        verdict = _as_verdict(verdict)
        row = {
            "claim": claim,
            "status": status_for.get(verdict["support"], "unchecked"),
        }
        if verdict.get("chart_value"):
            row["other"] = verdict["chart_value"]
        if verdict.get("not_found"):
            row["not_stated"] = verdict["not_found"]
        rows.append(row)
    for claim in claims[len(verdicts) :]:
        rows.append({"claim": claim, "status": "unchecked"})
    statuses = {row["status"] for row in rows}
    status = (
        "differs"
        if "differs" in statuses
        else "unchecked"
        if "unchecked" in statuses or not rows
        else "agreed"
        if statuses <= {"agreed"}
        else "partly"
    )
    record: Dict[str, Any] = {
        "model": model,
        "answer": second_text,
        "status": status,
        "claims": rows,
    }
    if second_blocks:
        record["blocks"] = list(second_blocks)
    return record


def _agreement_issues(agreement: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """``fail`` for a claim the second writer states differently, ``info`` for one it does not state,
    and ``warn`` when the agreement check could not be completed."""
    issues = []
    for row in agreement.get("claims") or []:
        if row.get("status") == "differs":
            issues.append(
                {
                    "id": "agreement",
                    "status": "fail",
                    "severity": "block",
                    "claim": row["claim"],
                    "reason": f"The second writer states something different: {row.get('other') or 'see its answer'}.",
                }
            )
        elif row.get("status") == "unverified":
            issues.append(
                {
                    "id": "agreement_unverified",
                    "status": "info",
                    "severity": "info",
                    "claim": row["claim"],
                    "reason": f"The second writer did not state: {row.get('not_stated') or 'this'}.",
                }
            )
    if agreement.get("status") == "unchecked":
        issues.append(
            {
                "id": "agreement_unavailable",
                "status": "warn",
                "severity": "warn",
                "reason": "The second-writer agreement check could not be completed.",
            }
        )
    return issues


def _grounding_failure_issues(
    references: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """One issue per claim and source set: ``fail`` for a contradiction (the record states
    something else, quoted), ``info`` for a fact the record does not hold."""
    issues: List[Dict[str, Any]] = []
    seen: set[Tuple[str, str, str, Tuple[int, ...]]] = set()
    for reference in references or []:
        if _support_of(reference) not in {CONTRADICTED, NOT_ADDRESSED}:
            continue
        checks = [
            {**check, "support": _check_support(check)}
            for check in (reference.get("groundingChecks") or [])
            if isinstance(check, dict)
            and _check_support(check) in {CONTRADICTED, NOT_ADDRESSED}
        ] or [
            {
                "support": _support_of(reference),
                "claim": "",
                "location": "answer",
                "path": "",
                "source_indices": reference.get("groundingGroup")
                or [reference.get("index")],
            }
        ]
        for check in checks:
            source_indices = tuple(
                sorted(
                    {
                        index
                        for index in (check.get("source_indices") or [])
                        if isinstance(index, int)
                    }
                )
            )
            key = (
                str(check.get("claim") or ""),
                str(check.get("location") or ""),
                str(check.get("path") or ""),
                source_indices,
            )
            if key in seen:
                continue
            seen.add(key)
            cited = (
                ", ".join(f"[{index}]" for index in source_indices)
                or "the cited record"
            )
            if check.get("support") == CONTRADICTED:
                issue = {
                    "id": "citation_grounding",
                    "status": "fail",
                    "severity": "block",
                    "reason": f"{cited} states something different: {check.get('chart_value') or 'see the record'}.",
                }
            else:
                issue = {
                    "id": "citation_not_addressed",
                    "status": "info",
                    "severity": "info",
                    "reason": f"{cited} does not hold: {check.get('not_found') or 'part of this claim'}.",
                }
            issue["source_indices"] = list(source_indices)
            if check.get("claim"):
                issue["claim"] = check["claim"]
            issues.append(issue)
    return issues


def _contradiction_note(references: List[Dict[str, Any]]) -> str:
    """The clinician-facing note for contradicted citations: what the records state."""
    parts = []
    for reference in references:
        for check in reference.get("groundingChecks") or []:
            if _check_support(check) == CONTRADICTED and check.get("chart_value"):
                parts.append(f"[{reference.get('index')}]: {check['chart_value']}")
    return (
        "A cited record states something different from the answer. " + "; ".join(parts)
        if parts
        else "A cited record states something different from the answer."
    )


def _latest_user_text(messages: List[Dict[str, Any]]) -> str:
    """The current turn's question is chartsearchai's LAST user message."""
    for m in reversed(messages):
        if m.get("role") == "user":
            content = m.get("content")
            return content if isinstance(content, str) else json.dumps(content)
    return ""


def _latest_assistant_text(messages: List[Dict[str, Any]]) -> str:
    """The prior answer to elaborate (two-call in-depth-only mode) is the LAST assistant message."""
    for m in reversed(messages):
        if m.get("role") == "assistant":
            content = m.get("content")
            return content if isinstance(content, str) else json.dumps(content)
    return ""


# Serialize or bound calls to the LLM backend hub-wide. The llama.cpp router (build 9430) has an
# unfixed TOCTOU race in models-max eviction (ggml-org/llama.cpp#20137, closed "not planned"):
# concurrent requests bypass the load gate, so a request can land on a model the router is
# evicting -> it force-kills that child after DEFAULT_STOP_TIMEOUT (hardcoded 10s) -> the call
# fails with "Failed to read connection" (also #18063 on stream:false). On a single-slot local
# router, default MED_AGENT_ROUTER_CONCURRENCY=1 serializes client-side with an asyncio.Lock().
# On multi-slot GPU serving (e.g. llama-server --parallel N, vLLM, or LiteLLM), setting
# MED_AGENT_ROUTER_CONCURRENCY=N uses an asyncio.BoundedSemaphore(N) so N clinical turns can
# execute concurrently while bounding in-flight requests to the configured slot budget.
def _make_router_lock(
    concurrency: Optional[int] = None,
) -> asyncio.Lock | asyncio.BoundedSemaphore:
    if concurrency is None:
        raw = os.getenv("MED_AGENT_ROUTER_CONCURRENCY", "1").strip()
        try:
            concurrency = int(raw)
        except ValueError:
            concurrency = 1
    if concurrency <= 1:
        return asyncio.Lock()
    return asyncio.BoundedSemaphore(concurrency)


_ROUTER_LOCK: asyncio.Lock | asyncio.BoundedSemaphore = _make_router_lock()


def configure_router_concurrency(
    concurrency: Optional[int] = None,
) -> asyncio.Lock | asyncio.BoundedSemaphore:
    """Reconfigure hub-wide LLM router concurrency (1 -> Lock, >1 -> BoundedSemaphore)."""
    global _ROUTER_LOCK
    _ROUTER_LOCK = _make_router_lock(concurrency)
    return _ROUTER_LOCK


@dataclass
class RouterSlotEvidence:
    """Request-local ownership evidence for calls serialized by the shared router lock."""

    acquisitions: int = 0
    releases: int = 0
    active: int = 0

    def acquired(self) -> None:
        self.acquisitions += 1
        self.active += 1

    def released(self) -> None:
        self.releases += 1
        self.active -= 1

    @property
    def fully_released(self) -> bool:
        return self.active == 0 and self.acquisitions == self.releases

    def snapshot(self) -> Dict[str, int]:
        return {
            "acquisitions": self.acquisitions,
            "releases": self.releases,
            "active": self.active,
        }


_ROUTER_SLOT_EVIDENCE: ContextVar[Optional[RouterSlotEvidence]] = ContextVar(
    "med_agent_hub_router_slot_evidence", default=None
)
_ROUTER_LOCK_HELD: ContextVar[bool] = ContextVar(
    "med_agent_hub_router_lock_held", default=False
)


@asynccontextmanager
async def hold_router_lock(*, record_slot_evidence: bool = True) -> AsyncIterator[None]:
    """Acquire ``_ROUTER_LOCK`` re-entrantly within a task and record slot evidence."""
    if _ROUTER_LOCK_HELD.get():
        yield
        return
    slot_evidence = _ROUTER_SLOT_EVIDENCE.get() if record_slot_evidence else None
    await _ROUTER_LOCK.acquire()
    held_token = _ROUTER_LOCK_HELD.set(True)
    if slot_evidence is not None:
        slot_evidence.acquired()
    try:
        yield
    finally:
        _ROUTER_LOCK_HELD.reset(held_token)
        _ROUTER_LOCK.release()
        if slot_evidence is not None:
            slot_evidence.released()


@asynccontextmanager
async def prepared_router_call(
    upstream_model: str,
    *,
    base_url: str,
    api_key: str = "",
    is_remote: bool = False,
    record_slot_evidence: bool = True,
    acquire_for_remote: bool = False,
    provision_local: bool = False,
) -> AsyncIterator[None]:
    """Serialize router access under ``_ROUTER_LOCK`` and enforce local GPU capacity."""
    if is_remote and not acquire_for_remote:
        yield
        return
    async with hold_router_lock(record_slot_evidence=record_slot_evidence):
        if not is_remote:
            if provision_local:
                await model_provisioner.ensure_local_model_provisioned(upstream_model)
            await router_memory.ensure_router_capacity(
                upstream_model,
                base_url=base_url,
                api_key=api_key,
                is_remote=False,
            )
        yield
        if not is_remote:
            router_memory.touch_model(base_url, upstream_model)


def activate_router_slot_evidence(evidence: RouterSlotEvidence) -> Token:
    return _ROUTER_SLOT_EVIDENCE.set(evidence)


def reset_router_slot_evidence(token: Token) -> None:
    _ROUTER_SLOT_EVIDENCE.reset(token)


@dataclass
class ChatBudgetPolicy:
    counter: ChatTokenCounter
    context_window: int
    reserved_output_tokens: int
    measurements: List[Dict[str, int | str]] = field(default_factory=list)


_CHAT_BUDGET: ContextVar[Optional[ChatBudgetPolicy]] = ContextVar(
    "med_agent_hub_chat_budget", default=None
)
_REQUEST_TIMEOUT_UNSET = object()


def activate_chat_budget(policy: ChatBudgetPolicy) -> Token:
    return _CHAT_BUDGET.set(policy)


def reset_chat_budget(token: Token) -> None:
    _CHAT_BUDGET.reset(token)


def _resolve_chat_target(model: str) -> Tuple[str, str, Dict[str, str], bool]:
    """Resolve URL, mapped model id, HTTP headers, and whether backend is remote OpenAI."""
    base = llm_config.effective_base_url.rstrip("/")
    url = (
        f"{base}/chat/completions"
        if base.endswith("/v1")
        else f"{base}/v1/chat/completions"
    )
    upstream_model = resolve_backend_model(
        model,
        provider=llm_config.provider,
        model_map_raw=llm_config.model_map_raw,
    )
    headers: Dict[str, str] = {"Content-Type": "application/json"}
    api_key = llm_config.effective_api_key
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if llm_config.is_openrouter:
        headers["X-Title"] = "OpenClinAI Med-Agent Hub"
    return url, upstream_model, headers, llm_config.is_remote_openai


def _without_json_schema_payload(
    payload: Mapping[str, Any]
) -> Optional[Dict[str, Any]]:
    """Build a fallback payload when OpenRouter rejects ``response_format: json_schema``."""
    fmt = payload.get("response_format")
    if not isinstance(fmt, Mapping) or fmt.get("type") != "json_schema":
        return None
    schema_obj = (fmt.get("json_schema") or {}).get("schema")
    retry_payload = dict(payload)
    retry_payload.pop("response_format", None)
    schema_note = (
        "\n\nReturn ONLY a single raw JSON object (no markdown fences) matching this JSON schema:\n"
        + json.dumps(schema_obj, ensure_ascii=False)
        if schema_obj is not None
        else "\n\nReturn ONLY a single raw JSON object (no markdown fences)."
    )
    messages = [dict(m) for m in (payload.get("messages") or [])]
    if messages and str(messages[0].get("role") or "") == "system":
        messages[0]["content"] = str(messages[0].get("content") or "") + schema_note
    else:
        messages.insert(0, {"role": "system", "content": schema_note.strip()})
    retry_payload["messages"] = messages
    return retry_payload


_OPENROUTER_MANDATORY_REASONING_PREFIXES: Tuple[str, ...] = (
    "anthropic/claude-",
    "google/gemini-4-",
    "google/gemini-3",
    "openai/o",
    "openai/gpt-5",
    "openai/gpt-6",
)


async def _prepare_chat_payload(
    model: str,
    upstream_model: str,
    messages: List[Dict[str, Any]],
    *,
    is_remote: bool,
    tools: Optional[List[Dict[str, Any]]] = None,
    response_format: Optional[Dict[str, Any]] = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    repeat_penalty: Optional[float] = None,
    dry_multiplier: Optional[float] = None,
) -> Dict[str, Any]:
    payload: Dict[str, Any] = {
        "model": upstream_model,
        "messages": messages,
        "temperature": temperature
        if temperature is not None
        else llm_config.temperature,
    }
    if max_tokens is not None:
        payload["max_tokens"] = max_tokens
    if tools is not None:
        payload["tools"] = tools
        payload["tool_choice"] = "auto"
    if response_format is not None:
        payload["response_format"] = response_format
    is_ollama_target = str(upstream_model or "").startswith("ollama/") or (
        (llm_config.provider or "").strip().lower() == "ollama"
    )
    is_litellm_or_ollama = is_ollama_target or (
        (llm_config.provider or "").strip().lower() in {"ollama", "litellm"}
    )
    if not is_remote and not is_ollama_target:
        if repeat_penalty is not None:
            payload["repeat_penalty"] = repeat_penalty
        if dry_multiplier is not None:
            payload["dry_multiplier"] = dry_multiplier
    elif is_litellm_or_ollama and repeat_penalty is not None:
        # Ollama and LiteLLM ollama_chat natively support repeat_penalty (preventing
        # structured-output repetition loops inside table blocks), while dry_multiplier
        # remains llama.cpp-only.
        payload["repeat_penalty"] = repeat_penalty
    ollama_num_ctx = int(getattr(llm_config, "ollama_num_ctx", 0) or 0)
    if ollama_num_ctx > 0 and is_litellm_or_ollama:
        payload["num_ctx"] = ollama_num_ctx
    reasoning_effort = str(getattr(llm_config, "reasoning_effort", "none") or "").strip().lower()
    if (
        (is_litellm_or_ollama or llm_config.is_openrouter)
        and reasoning_effort
        and reasoning_effort not in {"auto", "default"}
    ):
        effective_effort = reasoning_effort
        if (
            llm_config.is_openrouter
            and effective_effort == "none"
            and str(upstream_model or "")
            .strip()
            .lower()
            .startswith(_OPENROUTER_MANDATORY_REASONING_PREFIXES)
        ):
            effective_effort = "minimal"
        payload["reasoning_effort"] = effective_effort

    budget = _CHAT_BUDGET.get()
    if budget is not None:
        requested_output = (
            max_tokens
            if isinstance(max_tokens, int) and max_tokens > 0
            else budget.reserved_output_tokens
        )
        output_tokens = min(requested_output, budget.reserved_output_tokens)
        payload["max_tokens"] = output_tokens
        count_chat = getattr(budget.counter, "count_chat", None)
        if not callable(count_chat):
            raise ContextSourceError(
                "tokenization_unavailable",
                "The product profile requires an exact chat-template token counter.",
                source="llama-router",
            )
        input_tokens = await count_chat(model, payload)
        budget.measurements.append(
            {
                "model": model,
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "context_window": budget.context_window,
            }
        )
        if input_tokens + output_tokens > budget.context_window:
            raise InsufficientContextError(
                f"The exact {model!r} request requires {input_tokens} input plus "
                f"{output_tokens} output tokens, exceeding its "
                f"{budget.context_window}-token context window.",
                required_ids=(),
            )
    return payload


async def _chat(
    client: httpx.AsyncClient,
    model: str,
    messages: List[Dict[str, Any]],
    *,
    tools: Optional[List[Dict[str, Any]]] = None,
    response_format: Optional[Dict[str, Any]] = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    repeat_penalty: Optional[float] = None,
    dry_multiplier: Optional[float] = None,
    request_timeout: float | None | object = _REQUEST_TIMEOUT_UNSET,
) -> Dict[str, Any]:
    """One OpenAI-compatible backend call. Returns the first choice's message."""
    url, upstream_model, headers, is_remote = _resolve_chat_target(model)
    payload = await _prepare_chat_payload(
        model,
        upstream_model,
        messages,
        is_remote=is_remote,
        tools=tools,
        response_format=response_format,
        temperature=temperature,
        max_tokens=max_tokens,
        repeat_penalty=repeat_penalty,
        dry_multiplier=dry_multiplier,
    )
    logger.info(
        "team _chat: model=%s upstream=%s tools=%s response_format=%s",
        model,
        upstream_model,
        bool(tools),
        bool(response_format),
    )
    # Hold the lock for the WHOLE request (evict + load + generate) so the router never sees a
    # second request while it is loading or evicting a model. The lock makes loads strictly
    # sequential — no eviction-versus-serve race.
    async with prepared_router_call(
        upstream_model,
        base_url=llm_config.effective_base_url,
        api_key=llm_config.effective_api_key,
        is_remote=is_remote,
        record_slot_evidence=True,
        acquire_for_remote=True,
        provision_local=True,
    ):
        router_timeout = (
            llm_config.request_timeout_seconds
            if request_timeout is _REQUEST_TIMEOUT_UNSET
            else request_timeout
        )
        resp = await client.post(
            url,
            json=payload,
            headers=headers,
            timeout=router_timeout,
        )
        if resp.status_code == 400 and (
            llm_config.is_openrouter or getattr(llm_config, "is_grata", False)
        ):
            err_lower = resp.text[:400].lower()
            if "reasoning" in err_lower and "reasoning_effort" in payload:
                retry_payload: Optional[Dict[str, Any]] = {
                    k: v for k, v in payload.items() if k != "reasoning_effort"
                }
            else:
                retry_payload = _without_json_schema_payload(payload)
                if retry_payload is None and "reasoning_effort" in payload:
                    retry_payload = {
                        k: v for k, v in payload.items() if k != "reasoning_effort"
                    }
            if retry_payload is not None:
                logger.warning(
                    "remote provider rejected payload for %s (%s); retrying compatible fallback",
                    upstream_model,
                    resp.text[:200],
                )
                resp = await client.post(
                    url,
                    json=retry_payload,
                    headers=headers,
                    timeout=router_timeout,
                )
    if resp.status_code >= 400:
        # Surface the backend's reason (context overflow, bad schema, model-load failure) — bare
        # status codes are not actionable.
        logger.error(
            "router %s for model=%s tools=%s response_format=%s: %s",
            resp.status_code,
            upstream_model,
            bool(tools),
            bool(response_format),
            resp.text[:800],
        )
        resp.raise_for_status()
    return resp.json()["choices"][0]["message"]


_DEFAULT_CHAT = _chat


_INLINE_THOUGHT_BLOCK_RE = re.compile(
    r"(?:<unused94>.*?<unused95>|<think>.*?</think>)\s*",
    re.DOTALL | re.IGNORECASE,
)


def _strip_inline_thought_blocks(text: str) -> str:
    """Strip Gemma 3 / MedGemma 1.5 ``<unused94>...<unused95>`` and ``<think>...</think>`` blocks."""
    if not text:
        return ""
    lower = text.lower()
    if "<unused94>" not in lower and "<think>" not in lower:
        return text
    cleaned = _INLINE_THOUGHT_BLOCK_RE.sub("", text)
    for open_tag in ("<unused94>", "<think>"):
        idx = cleaned.lower().find(open_tag)
        if idx >= 0:
            brace = cleaned.find("{", idx)
            if brace > idx:
                cleaned = cleaned[:idx] + cleaned[brace:]
    return cleaned


class _AnswerJsonDeltaExtractor:
    """Incrementally extract decoded characters of the top-level JSON ``"answer"`` string field."""

    def __init__(self) -> None:
        self._state = (
            "seek_key"  # seek_key -> after_key -> seek_value -> in_answer -> done
        )
        self._depth = 0
        self._expect_key = False
        self._in_string = False
        self._escape = False
        self._unicode_remaining = 0
        self._unicode_buf = ""
        self._current_string = ""
        self._last_key: Optional[str] = None
        self._pre_json_buf = ""

    def _decode_char(self, ch: str) -> Optional[str]:
        if self._unicode_remaining > 0:
            self._unicode_buf += ch
            self._unicode_remaining -= 1
            if self._unicode_remaining == 0:
                try:
                    code = int(self._unicode_buf, 16)
                    self._unicode_buf = ""
                    return chr(code)
                except ValueError:
                    self._unicode_buf = ""
                    return ""
            return None
        if self._escape:
            self._escape = False
            if ch == "u":
                self._unicode_remaining = 4
                self._unicode_buf = ""
                return None
            return {
                '"': '"',
                "\\": "\\",
                "/": "/",
                "b": "\b",
                "f": "\f",
                "n": "\n",
                "r": "\r",
                "t": "\t",
            }.get(ch, ch)
        if ch == "\\":
            self._escape = True
            return None
        return ch

    def feed(self, chunk: str) -> str:
        if not chunk or self._state == "done":
            return ""
        if self._depth == 0 and not self._in_string:
            combined = self._pre_json_buf + chunk
            stripped_lead = combined.lstrip()
            if not stripped_lead:
                self._pre_json_buf = ""
                return ""
            if stripped_lead.startswith("<"):
                cleaned = _INLINE_THOUGHT_BLOCK_RE.sub("", combined)
                lead = cleaned.lstrip()
                low_lead = lead.lower()
                if any(
                    tag.startswith(low_lead) or low_lead.startswith(tag)
                    for tag in ("<unused94>", "<think>")
                ):
                    self._pre_json_buf = cleaned
                    return ""
                brace_idx = cleaned.find("{")
                if brace_idx < 0:
                    self._pre_json_buf = cleaned
                    return ""
                chunk = cleaned[brace_idx:]
                self._pre_json_buf = ""
            else:
                self._pre_json_buf = ""
                chunk = combined
        out: List[str] = []
        for ch in chunk:
            if self._state == "in_answer":
                if not self._escape and self._unicode_remaining == 0 and ch == '"':
                    self._state = "done"
                    break
                decoded = self._decode_char(ch)
                if decoded:
                    out.append(decoded)
                continue

            if self._in_string:
                if not self._escape and self._unicode_remaining == 0 and ch == '"':
                    self._in_string = False
                    if (
                        self._depth == 1
                        and self._expect_key
                        and self._state == "seek_key"
                    ):
                        self._last_key = self._current_string
                        self._state = "after_key"
                    self._current_string = ""
                    continue
                decoded = self._decode_char(ch)
                if (
                    decoded is not None
                    and self._depth == 1
                    and self._expect_key
                    and self._state == "seek_key"
                ):
                    self._current_string += decoded
                continue

            if ch in " \t\r\n":
                continue
            if self._state == "after_key":
                if ch == ":":
                    self._expect_key = False
                    if self._last_key == "answer":
                        self._state = "seek_value"
                    else:
                        self._state = "seek_key"
                    self._last_key = None
                else:
                    self._state = "seek_key"
                    self._last_key = None
                continue
            if self._state == "seek_value":
                if ch == '"':
                    self._state = "in_answer"
                    self._escape = False
                    self._unicode_remaining = 0
                    self._unicode_buf = ""
                else:
                    self._state = "done"
                continue

            if ch == '"':
                self._in_string = True
                self._current_string = ""
            elif ch == "{":
                self._depth += 1
                if self._depth == 1:
                    self._expect_key = True
            elif ch == "[":
                self._depth += 1
            elif ch in "}]":
                self._depth = max(0, self._depth - 1)
            elif ch == "," and self._depth == 1:
                self._expect_key = True
                self._state = "seek_key"
        return "".join(out)


async def _stream_chat_chunks(
    client: httpx.AsyncClient,
    model: str,
    messages: List[Dict[str, Any]],
    *,
    response_format: Optional[Dict[str, Any]] = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    repeat_penalty: Optional[float] = None,
    dry_multiplier: Optional[float] = None,
    request_timeout: float | None | object = _REQUEST_TIMEOUT_UNSET,
) -> AsyncIterator[str]:
    """Stream content chunks from an OpenAI-compatible chat completion endpoint."""
    url, upstream_model, headers, is_remote = _resolve_chat_target(model)
    payload = await _prepare_chat_payload(
        model,
        upstream_model,
        messages,
        is_remote=is_remote,
        response_format=response_format,
        temperature=temperature,
        max_tokens=max_tokens,
        repeat_penalty=repeat_penalty,
        dry_multiplier=dry_multiplier,
    )
    payload["stream"] = True

    logger.info(
        "team _stream_chat_chunks: model=%s upstream=%s response_format=%s",
        model,
        upstream_model,
        bool(response_format),
    )
    async with prepared_router_call(
        upstream_model,
        base_url=llm_config.effective_base_url,
        api_key=llm_config.effective_api_key,
        is_remote=is_remote,
        record_slot_evidence=True,
        acquire_for_remote=True,
        provision_local=True,
    ):
        router_timeout = (
            llm_config.request_timeout_seconds
            if request_timeout is _REQUEST_TIMEOUT_UNSET
            else request_timeout
        )
        active_payload: Dict[str, Any] = payload
        fallback_attempted = False
        while True:
            async with client.stream(
                "POST",
                url,
                json=active_payload,
                headers=headers,
                timeout=router_timeout,
            ) as resp:
                if resp.status_code >= 400:
                    body_bytes = await resp.aread()
                    if (
                        resp.status_code == 400
                        and (
                            llm_config.is_openrouter
                            or getattr(llm_config, "is_grata", False)
                        )
                        and not fallback_attempted
                    ):
                        body_str = body_bytes.decode("utf-8", errors="replace")
                        if (
                            "reasoning" in body_str[:400].lower()
                            and "reasoning_effort" in active_payload
                        ):
                            retry_payload: Optional[Dict[str, Any]] = {
                                k: v
                                for k, v in active_payload.items()
                                if k != "reasoning_effort"
                            }
                        else:
                            retry_payload = _without_json_schema_payload(active_payload)
                            if retry_payload is None and "reasoning_effort" in active_payload:
                                retry_payload = {
                                    k: v
                                    for k, v in active_payload.items()
                                    if k != "reasoning_effort"
                                }
                        if retry_payload is not None:
                            fallback_attempted = True
                            retry_payload["stream"] = True
                            active_payload = retry_payload
                            logger.warning(
                                "remote provider rejected stream payload for %s (%s); retrying fallback",
                                upstream_model,
                                body_str[:200],
                            )
                            continue
                    logger.error(
                        "router %s for model=%s stream=True response_format=%s: %s",
                        resp.status_code,
                        upstream_model,
                        bool(response_format),
                        body_bytes.decode("utf-8", errors="replace")[:800],
                    )
                    resp.raise_for_status()
                saw_nonempty_content = False
                reasoning_pieces: List[str] = []
                async for line in resp.aiter_lines():
                    stripped = line.strip()
                    if not stripped or not stripped.startswith("data:"):
                        continue
                    data = stripped[5:].strip()
                    if not data or data == "[DONE]":
                        continue
                    try:
                        chunk_obj = json.loads(data)
                    except ValueError:
                        continue
                    if not isinstance(chunk_obj, Mapping):
                        continue
                    choices = chunk_obj.get("choices") or []
                    if not choices or not isinstance(choices[0], Mapping):
                        continue
                    delta = choices[0].get("delta") or {}
                    msg = choices[0].get("message") or {}
                    piece = (
                        (delta.get("content") if isinstance(delta, Mapping) else None)
                        or (msg.get("content") if isinstance(msg, Mapping) else None)
                        or ""
                    )
                    reasoning_piece = (
                        (
                            delta.get("reasoning_content")
                            if isinstance(delta, Mapping)
                            else None
                        )
                        or (
                            msg.get("reasoning_content")
                            if isinstance(msg, Mapping)
                            else None
                        )
                        or ""
                    )
                    if piece:
                        piece_str = str(piece)
                        if piece_str.strip():
                            saw_nonempty_content = True
                        yield piece_str
                    if reasoning_piece:
                        reasoning_pieces.append(str(reasoning_piece))
                if not saw_nonempty_content and reasoning_pieces:
                    for r_piece in reasoning_pieces:
                        if r_piece:
                            yield r_piece
                break


def _message_text(msg: Dict[str, Any]) -> str:
    """Read assistant text from standard or reasoning-content backend responses."""
    content = _strip_inline_thought_blocks(str(msg.get("content") or "")).strip()
    if content:
        return content
    return _strip_inline_thought_blocks(
        str(msg.get("reasoning_content") or "")
    ).strip()


async def _run_medical_expert(
    client: httpx.AsyncClient,
    query: str,
    chart_context: str,
    expert_system: str,
    model: str,
    temperature: float = 0.1,
    repeat_penalty: Optional[float] = None,
    dry_multiplier: float = EXPERT_DRY_MULTIPLIER,
) -> str:
    """Typed clinical-expert tool over the numbered evidence ledger, free text (no schema)."""
    user = f"Patient chart and numbered evidence:\n{chart_context}\n\nQuestion: {query}"
    messages = [
        {"role": "system", "content": expert_system},
        {"role": "user", "content": user},
    ]
    try:
        msg = await _chat(
            client,
            model,
            messages,
            temperature=temperature,
            max_tokens=800,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry_multiplier,
        )
        return _message_text(msg) or "(no expert response)"
    except Exception as e:  # tool failure must not abort the turn
        logger.warning("medical_expert tool failed: %s", e)
        return "(medical expert unavailable for this turn)"


def _gathered_evidence(expert_notes: List[str]) -> str:
    """Collapse clinical-expert notes into synthesis context; sources stay in the ledger."""
    parts: List[str] = []
    notes = [
        n for n in expert_notes if n and not n.startswith("(medical expert unavailable")
    ]
    if notes:
        parts.append("Clinical expert notes:\n" + "\n\n".join(notes))
    if not parts:
        return ""
    return "Gathered evidence:\n\n" + "\n\n".join(parts)


# The single fallback-answer string. Defined ONCE so the hub and harness/validate/runner.py::_row_is_good
# reference the same sentinel — the hub must never SHIP what the runner would re-run on --resume.
FALLBACK_ANSWER = (
    "I could not produce a complete answer for this turn. Please try again."
)


def _fallback_envelope(answer: str = FALLBACK_ANSWER) -> str:
    """A minimal, always-schema-valid chart_answer envelope."""
    return json.dumps({"answer": answer, "citations": [], "blocks": []})


def _is_substantive_answer(text: Optional[str]) -> bool:
    """Deterministic 'is this a real answer?' check — mirrors harness runner._row_is_good's text predicate
    (non-empty after strip · has an alphanumeric char · not the fallback message). The LLM validator fails
    open on a "." answer (no concrete error to name), so this cheap check, not the validator, is what
    guarantees an empty/punctuation-only/fallback answer never ships green."""
    ans = (text or "").strip()
    if not ans:
        return False
    if not any(ch.isalnum() for ch in ans):
        return False
    return "could not produce a complete answer" not in ans


_COMPACT_CITATIONS_RE = re.compile(r"\[(\d+(?:\s*[,/]\s*\d+)+)\]")
_CITATIONS_ARRAY_PREFIX_RE = re.compile(r'"citations"\s*:\s*\[([^\]]*)\]')


def _salvage_truncated_answer_envelope(cleaned_raw: str) -> Optional[Dict[str, Any]]:
    """Salvage a completed top-level ``"answer"`` string when trailing ``blocks`` truncate at max_tokens."""
    if not cleaned_raw:
        return None
    extractor = _AnswerJsonDeltaExtractor()
    answer = extractor.feed(cleaned_raw)
    if extractor._state != "done" or not _is_substantive_answer(answer):
        return None
    citations: List[int] = []
    cit_match = _CITATIONS_ARRAY_PREFIX_RE.search(cleaned_raw)
    if cit_match:
        for num in re.findall(r"\b\d+\b", cit_match.group(1)):
            val = int(num)
            if val not in citations:
                citations.append(val)
    return {"answer": answer, "citations": citations, "blocks": []}


def _normalize_envelope(raw: str) -> str:
    """Post-process the synthesizer envelope JSON: (1) repair the section line breaks small
    models mangle — a literal backslash-n OR runs of backslashes ("**Answer**\\\\\\:") — into
    real newlines, (2) expand compact multi-citation brackets (e.g. ``[2, 34, 37]`` or ``[2/34]``)
    corroborated by ``citations`` into adjacent single markers ``[2][34][37]``, and (3) reconcile
    inline [N] chart-record markers into ``citations`` so the count is not lost when the model
    cites in prose but leaves the array empty. Returns `raw` unchanged if it is not parseable JSON.
    """
    cleaned_raw = _strip_inline_thought_blocks(str(raw or "")).strip()
    if cleaned_raw.startswith("```"):
        fence_match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned_raw, re.S)
        if fence_match:
            cleaned_raw = fence_match.group(1).strip()
    if not cleaned_raw.startswith("{"):
        first_brace = cleaned_raw.find("{")
        last_brace = cleaned_raw.rfind("}")
        if 0 <= first_brace < last_brace:
            cleaned_raw = cleaned_raw[first_brace : last_brace + 1]
    try:
        env = json.loads(cleaned_raw)
    except (json.JSONDecodeError, TypeError):
        salvaged = _salvage_truncated_answer_envelope(cleaned_raw)
        if salvaged is None:
            return raw
        logger.warning(
            "salvaged completed answer (%d chars) from envelope with truncated trailing fields",
            len(salvaged["answer"]),
        )
        env = salvaged
    if not isinstance(env, dict):
        return raw
    ans = env.get("answer")
    if isinstance(ans, str):
        ans = _strip_inline_thought_blocks(ans)
        # Small synths mis-escape the section line breaks as RUNS of backslashes
        # ("**Answer**\\\\\\: text" / "**Answer**\\\\<newline>This"); collapse a run (+ an
        # optional trailing colon) to one newline, then the single literal \n, then tidy.
        ans = re.sub(r"\\{2,}\s*:?\s*", "\n", ans)
        ans = ans.replace("\\n", "\n")
        ans = re.sub(r"\n{3,}", "\n\n", ans).strip()
        existing = [c for c in (env.get("citations") or []) if isinstance(c, int)]
        existing_set = set(existing)
        if existing_set:

            def _expand_group(match: re.Match) -> str:
                nums = [int(part.strip()) for part in re.split(r"[,/]", match.group(1))]
                if all(n in existing_set for n in nums):
                    return "".join(f"[{n}]" for n in nums)
                return match.group(0)

            ans = _COMPACT_CITATIONS_RE.sub(_expand_group, ans)
        env["answer"] = ans
        inline = sorted({int(m) for m in re.findall(r"\[(\d+)\]", ans)})
        if inline:
            env["citations"] = sorted(existing_set | set(inline))
    return json.dumps(env)


# Synthesis anti-degeneration: a small synthesizer can fall into token-level
# repetition loops ("AIDS AIDS AIDS...") on a long evidence prompt. A modest
# temperature floor + repeat_penalty on the synthesis call breaks the loop; the
# orchestrator's tool loop keeps the request temperature so tool-calling stays
# deterministic. The configured llama.cpp backend honors repeat_penalty and DRY.
_SYNTH_MIN_TEMPERATURE = 0.5

# The Answer and the In Depth are DISTINCT from generation onward: two synthesis calls,
# two validators. The In-Depth synthesis returns a list of claim strings; the In-Depth
# validator returns the 1-based claim numbers to drop; the Answer validator returns a
# strict pass/fail verdict with the reason. The Answer and In-Depth bodies are combined
# into one markdown body only at the chartsearchai handoff.
_INDEPTH_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "in_depth",
        "schema": {
            "type": "object",
            "properties": {
                "claims": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["claims"],
        },
    },
}


# Label-mode reviewer verdict: the reviewer localizes each chart contradiction (the wrong phrase
# and the record that contradicts it). The verdict labels the answer; it never replaces it, so the
# reviewer is not asked for a fix or a corrected answer.
_LABEL_VERDICT_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "label_verdict",
        "schema": {
            "type": "object",
            "properties": {
                "answer_ok": {"type": "boolean"},
                "errors": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "wrong": {"type": "string"},
                            "chart": {"type": "string"},
                        },
                    },
                },
                "checked": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "question": {"type": "string"},
                            "chart": {"type": "string"},
                        },
                    },
                },
            },
            "required": ["answer_ok"],
        },
    },
}

_CITATION_SUPPORT_PROMPT = "review-citation-support"
_LABEL_WITH_CITATIONS_VERDICT_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "label_verdict",
        "schema": {
            "type": "object",
            "properties": {
                **_LABEL_VERDICT_RF["json_schema"]["schema"]["properties"],
                "citations": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "index": {"type": "integer"},
                            "supported": {"type": "boolean"},
                            "status": {
                                "type": "string",
                                "enum": [SUPPORTED, CONTRADICTED, NOT_ADDRESSED],
                            },
                        },
                        "required": ["index", "supported"],
                    },
                },
            },
            "required": ["answer_ok", "citations"],
        },
    },
}

# The reviewer prompt stem: <stem>-answer.txt labels the Answer, <stem>-indepth.txt the In-Depth.
_LABEL_VALIDATOR_PROMPT = "validation-label"


_INDEPTH_VERDICT_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "indepth_verdict",
        "schema": {
            "type": "object",
            "properties": {
                "flag": {"type": "array", "items": {"type": "integer"}},
                "issues": {"type": "string"},
                "checked": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "question": {"type": "string"},
                            "chart": {"type": "string"},
                        },
                    },
                },
            },
            "required": ["flag"],
        },
    },
}

_INDEPTH_CITATION_SUPPORT_PROMPT = "review-indepth-citation-support"
_INDEPTH_WITH_CITATIONS_VERDICT_RF = {
    "type": "json_schema",
    "json_schema": {
        "name": "indepth_verdict",
        "schema": {
            "type": "object",
            "properties": {
                **_INDEPTH_VERDICT_RF["json_schema"]["schema"]["properties"],
                "unsupported": {"type": "array", "items": {"type": "integer"}},
                "not_addressed": {"type": "array", "items": {"type": "integer"}},
            },
            "required": ["flag", "unsupported"],
        },
    },
}


def _knob(knobs: Optional[Dict[str, Any]], role: str, key: str, default: Any) -> Any:
    """Resolve one per-role sampling knob from a profile's `knobs` block, falling back to
    the global default when the role or key is unset. knobs = {role: {key: value}}."""
    role_knobs = (knobs or {}).get(role)
    if isinstance(role_knobs, Mapping) and role_knobs.get(key) is not None:
        return role_knobs[key]
    return default


# Confidence level -> tag label (high=green, medium=yellow, low=red). The hub emits the structured
# {level, note}; clients (dashboard/report, and chat once its schema is updated) render the tag.
_CONF_LABEL = {
    "green": "High confidence",
    "yellow": "Medium confidence",
    "red": "Low confidence",
}


def _answer_body(answer_text: str, claims: List[str]) -> str:
    """Combine the direct Answer and the In-Depth claims into one CLEAN markdown body (no confidence
    text baked in — confidence is structured metadata a client renders as a tag). The Answer leads
    under a **Answer** header; non-empty claims follow as a **In Depth** bullet list."""
    body = "**Answer**\n" + (answer_text or "").strip()
    if claims:
        body += "\n\n**In Depth**\n" + "\n".join("- " + c for c in claims)
    return body


def _assemble_envelope(
    answer_text: str,
    citations: List[int],
    blocks: List[Any],
    claims: List[str],
    answer_conf: Optional[Dict[str, Any]] = None,
    indepth_conf: Optional[Dict[str, Any]] = None,
    safety_warnings: Optional[List[Dict[str, str]]] = None,
) -> str:
    """Serialize the chartsearchai {answer, citations, blocks} envelope, where `answer` is the CLEAN
    combined Answer + In-Depth markdown body. Carries a `confidence` block (per-section {level, note})
    as structured metadata a client renders as a TAG — chartsearchai drops it today; the harness
    reads confidence from the reasoning trace, the dashboard/report render the tag."""
    env: Dict[str, Any] = {
        "answer": _answer_body(answer_text, claims),
        "citations": citations or [],
        "blocks": blocks or [],
    }
    if answer_conf or indepth_conf:
        env["confidence"] = {
            "answer": answer_conf or {"level": "green", "note": ""},
            "in_depth": indepth_conf or {"level": "green", "note": ""},
        }
    if safety_warnings:
        env["safetyWarnings"] = safety_warnings
    return json.dumps(env)


_ANSWER_VALIDATION_LABELS = {
    "checking": "Checking answer",
    "checked": "Checked",
    "edited": "Updated after check",
    "needs_review": "Needs review",
    "unavailable": "Check unavailable",
}


def _answer_validation_wire(
    status: str,
    *,
    summary: str = "",
    issues: Optional[List[Any]] = None,
    original_answer: Optional[str] = None,
) -> Dict[str, Any]:
    deduplicated_issues: List[Any] = []
    seen_issues: set[str] = set()
    for issue in issues or []:
        key = json.dumps(issue, sort_keys=True, ensure_ascii=False, default=str)
        if key in seen_issues:
            continue
        seen_issues.add(key)
        deduplicated_issues.append(issue)
    wire: Dict[str, Any] = {
        "status": status,
        "label": _ANSWER_VALIDATION_LABELS.get(
            status, status.replace("_", " ").title()
        ),
        "summary": summary or "",
        "issues": deduplicated_issues,
        "completedAt": datetime.now(timezone.utc).isoformat(),
    }
    if original_answer is not None:
        wire["originalAnswer"] = original_answer
    return wire


def _assemble_answer_envelope(
    answer_text: str,
    citations: List[int],
    blocks: List[Any],
    answer_conf: Optional[Dict[str, Any]] = None,
    answer_validation: Optional[Dict[str, Any]] = None,
    safety_warnings: Optional[List[Dict[str, str]]] = None,
) -> str:
    """Serialize the staged UX Answer leg without an In-Depth placeholder in the markdown body.

    The caller attaches In-Depth as structured/pending UI state, so the answer body remains the
    direct clinical answer rather than pretending the background section already exists.
    """
    env: Dict[str, Any] = {
        "answer": answer_text or "",
        "citations": citations or [],
        "blocks": blocks or [],
    }
    if answer_conf:
        env["confidence"] = {"answer": answer_conf}
    if answer_validation:
        env["answerValidation"] = answer_validation
    if safety_warnings:
        env["safetyWarnings"] = safety_warnings
    return json.dumps(env)


def _answer_fields(normalized_json_str: str) -> Tuple[str, List[int], List[Any]]:
    """Pull (answer_text, citations, blocks) out of a normalized envelope JSON string. Tolerant:
    returns ("", [], []) on any junk / non-object / missing fields."""
    try:
        env = json.loads(normalized_json_str)
    except (json.JSONDecodeError, TypeError):
        return "", [], []
    if not isinstance(env, dict):
        return "", [], []
    ans = env.get("answer")
    answer_text = ans.strip() if isinstance(ans, str) else ""
    citations = [c for c in (env.get("citations") or []) if isinstance(c, int)]
    blocks = env.get("blocks") if isinstance(env.get("blocks"), list) else []
    return answer_text, citations, blocks


def _review_payload_from_messages(messages: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Extract the answer_to_review.v1 JSON payload from the latest user message.

    ChartSearchAI sends this as prose plus a fenced JSON object. Be deliberately tolerant so a
    caller can also send the raw JSON object/string in tests or future integrations.
    """
    raw = _latest_user_text(messages)
    if not raw:
        return {}
    candidates: List[str] = []
    stripped = raw.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        candidates.append(stripped)
    fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", raw, re.S)
    if fence:
        candidates.append(fence.group(1))
    first, last = raw.find("{"), raw.rfind("}")
    if first >= 0 and last > first:
        candidates.append(raw[first : last + 1])
    for candidate in candidates:
        try:
            obj = json.loads(candidate)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(obj, dict):
            payload = (
                obj.get("answer_to_review")
                if isinstance(obj.get("answer_to_review"), dict)
                else obj
            )
            if (
                payload.get("schema_version") == "answer_to_review.v1"
                or "answer" in payload
            ):
                return payload
    return {}


def _block_temporal_text_and_refs(
    blocks: List[Any], *, include_refs: bool = False
) -> Tuple[str, List[int]]:
    """Render structured rows as lines so dates stay bound to their row values."""
    texts: List[str] = []
    refs: List[int] = []

    def collect_strings(value: Any) -> List[str]:
        found: List[str] = []
        if isinstance(value, dict):
            local_refs: List[int] = []
            for key, child in value.items():
                if key == "refs" and isinstance(child, list):
                    local_refs = [i for i in child if isinstance(i, int)]
                    refs.extend(local_refs)
                else:
                    found.extend(collect_strings(child))
            if include_refs and local_refs:
                markers = "".join(f"[{i}]" for i in local_refs)
                if found:
                    found[-1] = f"{found[-1]} {markers}".strip()
                else:
                    found.append(markers)
        elif isinstance(value, list):
            for child in value:
                found.extend(collect_strings(child))
        elif isinstance(value, str):
            found.append(value)
        return found

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            rows = value.get("rows")
            if isinstance(rows, list):
                for row in rows:
                    cells = row.get("cells") if isinstance(row, dict) else None
                    row_text = collect_strings(
                        cells if isinstance(cells, dict) else row
                    )
                    if row_text:
                        texts.append(" | ".join(row_text))
                for key, child in value.items():
                    if key not in {"rows", "refs"}:
                        walk(child)
                if isinstance(value.get("refs"), list):
                    block_refs = [i for i in value["refs"] if isinstance(i, int)]
                    refs.extend(block_refs)
                    if include_refs and block_refs:
                        texts.append("".join(f"[{i}]" for i in block_refs))
                return
            texts.extend(collect_strings(value))
        elif isinstance(value, list):
            for child in value:
                walk(child)
        elif isinstance(value, str):
            texts.append(value)

    walk(blocks or [])
    return "\n".join(texts), sorted(set(refs))


def _gate_failure_note(gate: Optional[Dict[str, Any]]) -> str:
    checks = (gate or {}).get("checks") or []
    for c in checks:
        if c.get("status") == "fail":
            return c.get("reason") or "a deterministic temporal check failed."
    for c in checks:
        if c.get("status") == "warn":
            return c.get("reason") or "a deterministic temporal check warned."
    return ""


def _merge_temporal_gate_conf(
    conf: Optional[Dict[str, Any]], gate: Optional[Dict[str, Any]]
) -> Dict[str, Any]:
    """Preserve structured Answer confidence when deterministic temporal checks are non-blocking."""
    del gate
    return dict(conf or {"level": "green", "note": ""})


def _nonblocking_temporal_gate(gate: Dict[str, Any]) -> Dict[str, Any]:
    """Downgrade deterministic temporal-gate checks to non-blocking warnings."""
    checks: List[Dict[str, Any]] = []
    for raw_check in gate.get("checks") or []:
        if not isinstance(raw_check, dict):
            continue
        check = dict(raw_check)
        if check.get("status") == "fail":
            check["status"] = "warn"
        if check.get("severity") == "block":
            check["severity"] = "warn"
        checks.append(check)
    normalized = dict(gate)
    normalized["checks"] = checks
    normalized["status"] = temporal._final_gate_status(checks)
    normalized["applied"] = "none"
    return normalized


def _apply_temporal_gate(
    *,
    question: str,
    answer_text: str,
    citations: List[int],
    blocks: List[Any],
    temporal_facts: Optional[Dict[str, Any]],
    temporal_gate_mode: str,
    steps: List[Dict[str, Any]],
) -> Tuple[str, List[int], List[Any], Dict[str, Any], Optional[str]]:
    """Run deterministic temporal checks in non-destructive, non-blocking observation mode."""
    block_text, block_refs = _block_temporal_text_and_refs(blocks)
    gate_answer_text = answer_text + (("\n" + block_text) if block_text else "")
    gate_citations = sorted(set(citations or []) | set(block_refs))
    gate = _nonblocking_temporal_gate(
        temporal.run_temporal_gate(
            question, gate_answer_text, gate_citations, temporal_facts, temporal_gate_mode
        )
    )
    steps.append(
        {
            "role": "temporal_gate",
            "mode": gate.get("mode"),
            "status": gate.get("status"),
            "applied": gate.get("applied"),
            "n_checks": len(gate.get("checks") or []),
        }
    )
    return answer_text, citations, blocks, gate, None


def _regate_after_rewrite(
    *,
    question: str,
    answer_text: str,
    citations: List[int],
    blocks: List[Any],
    temporal_facts: Optional[Dict[str, Any]],
    temporal_gate_mode: str,
    steps: List[Dict[str, Any]],
    answer_conf: Dict[str, Any],
    prior_original_answer: Optional[str],
) -> Tuple[str, List[int], List[Any], Dict[str, Any], Dict[str, Any], Optional[str]]:
    """Re-run the deterministic temporal gate on text a validator or LLM reviewer just rewrote.

    The initial gate only sees the first draft; a validator/reviewer rewrite that runs AFTER it
    (rewrite-mode answer validation, or the async answer-review leg's corrected_answer) can
    reintroduce a date/temporal contradiction the first check never had a chance to catch. Call
    this on every answer-mutating step's output before it ships, so the same enforcement the draft
    got also applies to whatever text actually goes out.

    Returns (answer_text, citations, blocks, answer_conf, temporal_gate, original_answer_text).
    """
    answer_text, citations, blocks, gate, patched_from = _apply_temporal_gate(
        question=question,
        answer_text=answer_text,
        citations=citations,
        blocks=blocks,
        temporal_facts=temporal_facts,
        temporal_gate_mode=temporal_gate_mode,
        steps=steps,
    )
    answer_conf = _merge_temporal_gate_conf(answer_conf, gate)
    return (
        answer_text,
        citations,
        blocks,
        answer_conf,
        gate,
        (patched_from or prior_original_answer),
    )


def _coalesce_consecutive_user_messages(
    msgs: Sequence[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    """Ensure no two ``role: 'user'`` messages appear back-to-back in chat turns."""
    out: List[Dict[str, Any]] = []
    for raw in msgs:
        msg = dict(raw)
        if (
            out
            and msg.get("role") == "user"
            and out[-1].get("role") == "user"
            and isinstance(out[-1].get("content"), str)
            and isinstance(msg.get("content"), str)
        ):
            prev = out[-1]["content"].rstrip()
            curr = msg["content"].lstrip()
            out[-1] = {
                **out[-1],
                "content": f"{prev}\n\n{curr}" if prev and curr else (prev or curr),
            }
        else:
            out.append(msg)
    return out


def _turn_supplement_suffix(
    base_messages: Sequence[Mapping[str, Any]], existing_text: str = ""
) -> str:
    """Render turn-specific supplemental snippets deferred from the patient-invariant prefix."""
    parts: List[str] = []
    turn_gathered = _extract_turn_gathered(base_messages)
    if turn_gathered and turn_gathered not in existing_text:
        parts.append(turn_gathered.strip())
    turn_chart = _extract_turn_chart(base_messages)
    if turn_chart and turn_chart.strip() not in existing_text:
        parts.append(_TURN_RECORDS_HEADER + turn_chart.rstrip("\n"))
    return "\n\n".join(part for part in parts if part)


def _answer_messages(
    base_messages: Sequence[Mapping[str, Any]],
    answer_instruction: str,
    gathered: str,
    *,
    extra_msgs: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Build ``[system(invariant_prefix + answer_instruction), user(Q1), assistant(A1), ..., user(Q_t + turn_extras)]``.

    Keeping ``messages[0]`` a single ``role: 'system'`` message with all patient-invariant
    evidence plus the static synthesis instructions makes the entire prefix identical across
    every single-turn and multi-turn question on the same patient, while folding turn-specific
    supplemental snippets into the final ``user`` message avoids consecutive ``user`` turns.
    """
    has_gathered = not gathered or any(
        isinstance(m.get("content"), str) and gathered in m["content"]
        for m in base_messages
    )
    system_parts: List[str] = []
    turn_inputs: List[Mapping[str, Any]] = []
    for message in base_messages:
        if message.get("role") == "system":
            text = str(message.get("content") or "").strip()
            if text:
                system_parts.append(text)
        else:
            turn_inputs.append(message)
    if not has_gathered and gathered:
        system_parts.append(gathered.strip())
    if answer_instruction and answer_instruction.strip() not in system_parts:
        system_parts.append(answer_instruction.strip())

    turns = _coalesce_consecutive_user_messages(turn_inputs)
    if turns and turns[-1].get("role") == "user" and isinstance(turns[-1].get("content"), str):
        base_q = turns[-1]["content"]
        suffix = _turn_supplement_suffix(base_messages, base_q)
        if suffix:
            turns[-1] = {
                **turns[-1],
                "content": f"{base_q.rstrip()}\n\n{suffix}" if base_q.strip() else suffix,
            }
    else:
        suffix = _turn_supplement_suffix(base_messages, "")
        turns.append({"role": "user", "content": suffix or "Please answer from the chart."})

    if extra_msgs:
        turns = _coalesce_consecutive_user_messages([*turns, *extra_msgs])

    out: List[Dict[str, Any]] = []
    if system_parts:
        out.append({"role": "system", "content": "\n\n".join(system_parts)})
    out.extend(turns)
    return out


async def _synthesize_answer(
    client: httpx.AsyncClient,
    synth_model: str,
    base_messages: List[Dict[str, Any]],
    answer_instruction: str,
    gathered: str,
    *,
    response_format: Optional[Dict[str, Any]],
    temperature: float,
    max_tokens: Optional[int],
    repeat_penalty: Optional[float],
    dry: Optional[float],
    extra_msgs: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[str, List[int], List[Any]]:
    """Answer synthesis bound to chartsearchai's response_format. Returns the (answer_text,
    citations, blocks) parsed from the envelope. FAIL-OPEN: returns ("", [], []) on any error.
    """
    messages = _answer_messages(
        base_messages,
        answer_instruction,
        gathered,
        extra_msgs=extra_msgs,
    )
    try:
        msg = await _chat(
            client,
            synth_model,
            messages,
            response_format=response_format,
            temperature=temperature,
            max_tokens=max_tokens,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry,
        )
        return _answer_fields(_normalize_envelope(_message_text(msg)))
    except ContextSourceError:
        raise
    except Exception as e:
        logger.warning("answer synthesis failed: %s", e)
        return "", [], []


_DEFAULT_SYNTHESIZE_ANSWER = _synthesize_answer


async def _synthesize_answer_stream(
    client: httpx.AsyncClient,
    synth_model: str,
    base_messages: List[Dict[str, Any]],
    answer_instruction: str,
    gathered: str,
    *,
    response_format: Optional[Dict[str, Any]],
    temperature: float,
    max_tokens: Optional[int],
    repeat_penalty: Optional[float],
    dry: Optional[float],
    extra_msgs: Optional[List[Dict[str, Any]]] = None,
) -> AsyncIterator[Tuple[str, Any]]:
    """Stream ``("delta", text)`` events while synthesizing the Answer, then ``("result", tuple)``.

    Falls back to ``_synthesize_answer`` when a test monkeypatches ``_synthesize_answer`` or
    ``_chat`` with a non-streaming stub.
    """
    if (
        _synthesize_answer is not _DEFAULT_SYNTHESIZE_ANSWER
        or _chat is not _DEFAULT_CHAT
        or not hasattr(client, "stream")
    ):
        result = await _synthesize_answer(
            client,
            synth_model,
            base_messages,
            answer_instruction,
            gathered,
            response_format=response_format,
            temperature=temperature,
            max_tokens=max_tokens,
            repeat_penalty=repeat_penalty,
            dry=dry,
            extra_msgs=extra_msgs,
        )
        yield ("result", result)
        return

    messages = _answer_messages(
        base_messages,
        answer_instruction,
        gathered,
        extra_msgs=extra_msgs,
    )
    extractor = _AnswerJsonDeltaExtractor()
    raw_pieces: List[str] = []
    try:
        async for piece in _stream_chat_chunks(
            client,
            synth_model,
            messages,
            response_format=response_format,
            temperature=temperature,
            max_tokens=max_tokens,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry,
        ):
            raw_pieces.append(piece)
            delta_text = extractor.feed(piece)
            if delta_text:
                yield ("delta", delta_text)
        raw = "".join(raw_pieces).strip()
        yield ("result", _answer_fields(_normalize_envelope(raw)))
    except ContextSourceError:
        raise
    except Exception as e:
        logger.warning("streaming answer synthesis failed: %s", e)
        yield ("result", ("", [], []))


async def _synthesize_indepth(
    client: httpx.AsyncClient,
    synth_model: str,
    base_messages: List[Dict[str, Any]],
    indepth_instruction: str,
    gathered: str,
    answer_text: str,
    *,
    temperature: float,
    max_tokens: Optional[int],
    repeat_penalty: Optional[float],
    dry: Optional[float],
    extra_msgs: Optional[List[Dict[str, Any]]] = None,
) -> List[str]:
    """In-Depth synthesis: elaborate the already-produced direct answer into a list of claim
    strings (one addressable claim each). `extra_msgs` carries the prior draft + validator
    feedback on a re-synthesis pass. FAIL-OPEN: returns [] on any error."""
    messages = _indepth_messages(
        base_messages,
        indepth_instruction,
        gathered,
        answer_text,
        extra_msgs=extra_msgs,
    )
    try:
        msg = await _chat(
            client,
            synth_model,
            messages,
            response_format=_INDEPTH_RF,
            temperature=temperature,
            max_tokens=max_tokens,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry,
        )
        obj = json.loads(_message_text(msg))
    except ContextSourceError:
        raise
    except (Exception,):  # parse OR call failure -> no elaboration
        logger.warning("in-depth synthesis failed -> no elaboration")
        return []
    if not isinstance(obj, dict):
        return []
    return [
        c.strip() for c in (obj.get("claims") or []) if isinstance(c, str) and c.strip()
    ]


def _indepth_messages(
    base_messages: List[Dict[str, Any]],
    indepth_instruction: str,
    gathered: str,
    answer_text: str,
    *,
    extra_msgs: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    has_gathered = not gathered or any(
        isinstance(m.get("content"), str) and gathered in m["content"]
        for m in base_messages
    )
    system_parts: List[str] = []
    turn_inputs: List[Mapping[str, Any]] = []
    for message in base_messages:
        if message.get("role") == "system":
            text = str(message.get("content") or "").strip()
            if text:
                system_parts.append(text)
        else:
            turn_inputs.append(message)
    if not has_gathered and gathered:
        system_parts.append("=== GATHERED KB / EVIDENCE ===\n" + gathered.strip())
    if indepth_instruction and indepth_instruction.strip() not in system_parts:
        system_parts.append(indepth_instruction.strip())

    turns = _coalesce_consecutive_user_messages(turn_inputs)
    direct_answer_section = (
        "=== DIRECT ANSWER (elaborate THIS; do not restate it) ===\n" + answer_text
    )
    if turns and turns[-1].get("role") == "user" and isinstance(turns[-1].get("content"), str):
        base_q = turns[-1]["content"]
        supp = _turn_supplement_suffix(base_messages, base_q)
        tail = "\n\n".join(part for part in (supp, direct_answer_section) if part)
        turns[-1] = {
            **turns[-1],
            "content": f"{base_q.rstrip()}\n\n{tail}" if base_q.strip() else tail,
        }
    else:
        supp = _turn_supplement_suffix(base_messages, "")
        tail = "\n\n".join(part for part in (supp, direct_answer_section) if part)
        turns.append({"role": "user", "content": tail})

    if extra_msgs:
        turns = _coalesce_consecutive_user_messages([*turns, *extra_msgs])

    out: List[Dict[str, Any]] = []
    if system_parts:
        out.append({"role": "system", "content": "\n\n".join(system_parts)})
    out.extend(turns)
    return out


async def _validate_answer_label(
    client: httpx.AsyncClient,
    validator_model: str,
    *,
    chart: str,
    gathered: str,
    answer_text: str,
    max_tokens: Optional[int],
    temperature: float,
    repeat_penalty: Optional[float],
    dry: Optional[float],
    validation_prompt: str = _LABEL_VALIDATOR_PROMPT,
    verified: Sequence[Dict[str, Any]] = (),
    citation_support: bool = False,
) -> Dict[str, Any]:
    """Label-mode audit: localize each chart contradiction the answer contains.

    With ``citation_support`` (grounding folded into the review) the reviewer also says, per
    cited record, whether it supports its sentence; ``citations`` maps each judged index the
    answer cites to that verdict.

    A malformed reviewer response is an unavailable check, never evidence that the
    answer passed review.
    """
    messages = _answer_validation_messages(
        chart=chart,
        gathered=gathered,
        answer_text=answer_text,
        validation_prompt=validation_prompt,
        verified=verified,
        citation_support=citation_support,
    )
    msg = await _chat(
        client,
        validator_model,
        messages,
        response_format=(
            _LABEL_WITH_CITATIONS_VERDICT_RF if citation_support else _LABEL_VERDICT_RF
        ),
        temperature=temperature,
        max_tokens=max_tokens,
        repeat_penalty=repeat_penalty,
        dry_multiplier=dry,
    )
    raw = _message_text(msg)
    try:
        verdict = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        logger.warning(
            "answer-reviewer[%s] verdict UNPARSEABLE -> unavailable; raw=%r",
            validator_model,
            raw[:240],
        )
        return {
            "answer_ok": False,
            "errors": [],
            "unavailable": True,
            "reason": "The answer reviewer returned malformed output.",
        }
    if not isinstance(verdict, dict):
        logger.warning(
            "answer-reviewer[%s] verdict not an object -> unavailable; raw=%r",
            validator_model,
            raw[:240],
        )
        return {
            "answer_ok": False,
            "errors": [],
            "unavailable": True,
            "reason": "The answer reviewer returned an invalid result.",
        }
    raw_errors = [e for e in (verdict.get("errors") or []) if isinstance(e, dict)]

    def normalize_fragment(value: Any) -> str:
        return " ".join(
            unicodedata.normalize("NFKC", str(value or "")).casefold().split()
        )

    reviewed_text = normalize_fragment(answer_text)
    errors = [
        error
        for error in raw_errors
        if normalize_fragment(error.get("wrong"))
        and normalize_fragment(error.get("wrong")) in reviewed_text
    ]
    discarded_errors = len(raw_errors) - len(errors)
    if discarded_errors:
        logger.warning(
            "answer-reviewer[%s] discarded %d unlocalized error(s)",
            validator_model,
            discarded_errors,
        )
    answer_ok = not errors
    logger.info(
        "answer-reviewer[%s] answer_ok=%s n_errors=%d",
        validator_model,
        answer_ok,
        len(errors),
    )
    result: Dict[str, Any] = {"answer_ok": answer_ok, "errors": errors}
    if isinstance(verdict.get("checked"), list):
        checked = [
            {
                "question": str(item.get("question") or "").strip(),
                "chart": str(item.get("chart") or "").strip(),
            }
            for item in verdict["checked"]
            if isinstance(item, dict)
            and (
                str(item.get("question") or "").strip()
                or str(item.get("chart") or "").strip()
            )
        ]
        result["checked"] = checked
    if citation_support:
        cited = set(_extract_citations(answer_text))
        grouped_citations: Dict[Any, List[Any]] = {}
        for item in verdict.get("citations") or []:
            if (
                isinstance(item, dict)
                and isinstance(item.get("index"), int)
                and item["index"] in cited
            ):
                raw_status = item.get("status") or item.get("support")
                raw_supported = item.get("supported")
                if raw_status in {SUPPORTED, CONTRADICTED, NOT_ADDRESSED}:
                    verdict_val: Any = (
                        True if raw_status == SUPPORTED else str(raw_status)
                    )
                elif isinstance(raw_supported, bool):
                    verdict_val = raw_supported
                else:
                    continue
                idx = item["index"]
                claim_key = str(item.get("claim") or "").strip()
                path_key = str(item.get("path") or "").strip()
                if path_key or claim_key:
                    grouped_citations[(idx, path_key, claim_key)] = [verdict_val]
                grouped_citations.setdefault(idx, []).append(verdict_val)
        result["citations"] = {
            key: values[0] if len(set(values)) == 1 else values
            for key, values in grouped_citations.items()
        }
    return result


_LEDGER_NOTE = (
    "The first message above holds any gathered KB / evidence and the numbered "
    "evidence ledger (patient records and KnowledgeReference records)."
)

_PREFIX_CHART_LINE_RE = re.compile(r"^\[(\d+)\]\s*(.*)$")
_PREFIX_DATE_RE = re.compile(r"^\((\d{4}-\d{2}-\d{2})\)\s*")
_NON_PATIENT_RECORD_RE = re.compile(
    r"^(?:KnowledgeReference\b|Drug reference\b|Safety finding\b|Active drug order:)",
    re.I,
)
_INVARIANT_PATIENT_RECORD_RE = re.compile(
    r"^(?:Allergy|AllergyIntolerance)\s*:",
    re.I,
)
_TURN_RECORDS_HEADER = "Question-specific records for this turn (same [N] numbering as the patient chart above):\n"


class _PrefixContent(str):
    """String carrying deferred turn-specific records so msg[0] stays patient-invariant."""

    turn_chart: str = ""
    turn_gathered: str = ""
    caller_system: str = ""
    is_records_prefix: bool = True


def _with_turn_chart_attr(
    content: str,
    turn_chart: str,
    turn_gathered: str = "",
    *,
    caller_system: str = "",
    is_records_prefix: bool = False,
) -> str:
    if (
        not turn_chart
        and not turn_gathered
        and not caller_system
        and not is_records_prefix
    ):
        return str(content)
    wrapped = _PrefixContent(content)
    wrapped.turn_chart = turn_chart
    wrapped.turn_gathered = turn_gathered
    wrapped.caller_system = caller_system
    wrapped.is_records_prefix = is_records_prefix
    return wrapped


def _extract_turn_chart(messages: Sequence[Mapping[str, Any]]) -> str:
    for message in messages:
        content = message.get("content")
        turn_chart = getattr(content, "turn_chart", "")
        if turn_chart:
            return turn_chart
    return ""


def _extract_turn_gathered(messages: Sequence[Mapping[str, Any]]) -> str:
    for message in messages:
        content = message.get("content")
        turn_gathered = getattr(content, "turn_gathered", "")
        if turn_gathered:
            return turn_gathered
    return ""


def with_turn_records(instruction: str, turn_chart: str) -> str:
    """Prepend question-specific records to the trailing stage instruction so msg[0] stays invariant."""
    if not turn_chart or turn_chart in instruction:
        return instruction
    return _TURN_RECORDS_HEADER + turn_chart.rstrip("\n") + "\n\n" + instruction


def split_chart_for_prefix(chart: str, gathered: str = "") -> Tuple[str, str]:
    """Partition rendered chart lines into (patient_invariant_prefix_chart, turn_specific_chart).

    When the patient chart is complete (all patient records fit within the context budget),
    every patient record ``[1]..[P]`` stays in ``messages[0]`` (``role: 'system'``) so the
    prefix is 100% question-invariant across single-turn and multi-turn queries on that
    patient, while question-triggered supplemental records (``KnowledgeReference``,
    ``DrugReference``) are deferred to the trailing user turn. When an oversized chart had
    to be query-sliced, mandatory safety records remain in ``messages[0]`` and query-selected
    records move to the trailing user turn with their canonical ``[N]`` indices preserved.
    """
    if not gathered or not chart:
        return chart, ""
    preamble_lines: List[str] = []
    entries: List[Tuple[int, str, bool, bool]] = []
    current_index: Optional[int] = None
    current_lines: List[str] = []
    current_supp = False
    current_inv = False

    def flush() -> None:
        if current_index is not None and current_lines:
            entries.append(
                (current_index, "\n".join(current_lines), current_supp, current_inv)
            )

    for raw_line in chart.splitlines():
        match = _PREFIX_CHART_LINE_RE.match(raw_line.strip())
        if match:
            flush()
            current_index = int(match.group(1))
            current_lines = [raw_line]
            body = _PREFIX_DATE_RE.sub("", match.group(2)).lstrip()
            current_supp = bool(_NON_PATIENT_RECORD_RE.match(body))
            current_inv = (not current_supp) and bool(
                _INVARIANT_PATIENT_RECORD_RE.match(body)
            )
        elif current_index is None:
            if raw_line.strip() != CHART_MARKER:
                preamble_lines.append(raw_line)
        else:
            current_lines.append(raw_line)
    flush()

    if not entries:
        return chart, ""

    patient_entries = [e for e in entries if not e[2]]
    supp_entries = [e for e in entries if e[2]]
    patient_indices = [e[0] for e in patient_entries]
    is_contiguous_from_one = patient_indices == list(range(1, len(patient_entries) + 1))
    has_invariant_patient = any(e[3] for e in patient_entries)
    if len(patient_entries) < 2 and not has_invariant_patient:
        return chart, ""
    explicit_complete = getattr(chart, "patient_complete", None)
    patient_complete = (
        bool(explicit_complete)
        if explicit_complete is not None
        else is_contiguous_from_one
    )
    needs_patient_split = (not patient_complete) and (
        has_invariant_patient or len(patient_entries) > 8
    )

    if not needs_patient_split:
        if not supp_entries:
            return chart, ""
        prefix_entries = patient_entries
        turn_entries = supp_entries
    else:
        prefix_entries = [e for e in patient_entries if e[3]]
        prefix_indices = {e[0] for e in prefix_entries}
        turn_entries = [e for e in entries if e[0] not in prefix_indices]

    if not turn_entries:
        return chart, ""

    preamble = "\n".join(preamble_lines)
    if preamble:
        preamble += "\n"
    prefix_body = "\n".join(e[1] for e in prefix_entries)
    if prefix_body:
        prefix_body += "\n"
    prefix_chart = preamble + prefix_body
    turn_chart = "\n".join(e[1] for e in turn_entries) + "\n"
    return prefix_chart, turn_chart


def records_message(chart: str, gathered: str = "") -> Dict[str, Any]:
    """The system context message every stage sends first, so the inference engine caches it once.

    Gathered evidence (the chart-wide temporal facts, terminology glossary, and any team notes)
    leads the ``system`` prefix alongside patient-invariant records ``[1]..[P]``, while
    question-triggered supplemental or query-sliced overflow records are deferred to the
    trailing ``user`` turn so subsequent single-turn and multi-turn requests reuse the KV cache.
    """
    prefix_chart, turn_chart = split_chart_for_prefix(chart, gathered)
    content = (
        (gathered + "\n\n" if gathered else "")
        + CHART_MARKER
        + "\n"
        + (prefix_chart or "(none)")
    )
    return {
        "role": "system",
        "content": _with_turn_chart_attr(
            content, turn_chart, is_records_prefix=True
        ),
    }


def with_gathered(
    instruction: str,
    gathered: str,
    base_messages: List[Dict[str, Any]],
    header: str = "",
) -> str:
    """Append gathered evidence only when the context message does not already carry it,
    and prepend any question-specific records deferred from the shared prefix message.
    """
    turn_chart = _extract_turn_chart(base_messages)
    out = with_turn_records(instruction, turn_chart)
    turn_gathered = _extract_turn_gathered(base_messages)
    if turn_gathered and turn_gathered not in out:
        out = turn_gathered + "\n\n" + out
    if not gathered or any(
        isinstance(message.get("content"), str) and gathered in message["content"]
        for message in base_messages
    ):
        return out
    return out + "\n\n" + header + gathered


def _answer_validation_messages(
    *,
    chart: str,
    gathered: str,
    answer_text: str,
    validation_prompt: str = _LABEL_VALIDATOR_PROMPT,
    verified: Sequence[Dict[str, Any]] = (),
    citation_support: bool = False,
) -> List[Dict[str, Any]]:
    instruction = load_prompt(validation_prompt + "-answer")
    if citation_support:
        instruction += "\n\n" + load_prompt(_CITATION_SUPPORT_PROMPT)
    audit_user = (
        instruction + "\n\n" + _LEDGER_NOTE + "\n\n=== DRAFT ANSWER ===\n" + answer_text
    )
    if verified:
        audit_user += (
            "\n\n=== CONFIRMED BY DATE CHECKS ===\n"
            "Code checked these statements against the chart's dated records. They are correct; "
            "do not report them as errors.\n"
            + "\n".join(f"- {check['claim']} ({check['reason']})" for check in verified)
        )
    rec_msg = records_message(chart, gathered)
    turn_chart = getattr(rec_msg["content"], "turn_chart", "")
    return [
        rec_msg,
        {"role": "user", "content": with_turn_records(audit_user, turn_chart)},
    ]


async def _validate_indepth_verdict(
    client: httpx.AsyncClient,
    validator_model: str,
    *,
    chart: str,
    gathered: str,
    answer_text: str,
    claims: List[str],
    max_tokens: Optional[int],
    temperature: float,
    repeat_penalty: Optional[float],
    dry: Optional[float],
    validation_prompt: str = "validation",
    citation_support: bool = False,
) -> Dict[str, Any]:
    """Audit the In-Depth claims claim-by-claim.

    With ``citation_support`` (grounding folded into the review) the verdict also lists, under
    ``unsupported``, the claims whose cited records do not state what the claim attributes to them.

    Returns ``{flag: [1-based claim numbers], issues: str}``, with flags clamped
    to the claim list. A malformed result marks review unavailable, so the claims
    are labelled unreviewed rather than checked.
    """
    messages = _indepth_validation_messages(
        chart=chart,
        gathered=gathered,
        answer_text=answer_text,
        claims=claims,
        validation_prompt=validation_prompt,
        citation_support=citation_support,
    )
    msg = await _chat(
        client,
        validator_model,
        messages,
        response_format=(
            _INDEPTH_WITH_CITATIONS_VERDICT_RF
            if citation_support
            else _INDEPTH_VERDICT_RF
        ),
        temperature=temperature,
        max_tokens=max_tokens,
        repeat_penalty=repeat_penalty,
        dry_multiplier=dry,
    )
    raw = _message_text(msg)
    try:
        verdict = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        logger.warning(
            "indepth-validator[%s] verdict UNPARSEABLE -> unavailable; raw=%r",
            validator_model,
            raw[:240],
        )
        return {
            "flag": [],
            "issues": "In-Depth review returned malformed output.",
            "unavailable": True,
        }
    if not isinstance(verdict, dict):
        logger.warning(
            "indepth-validator[%s] verdict not an object -> unavailable; raw=%r",
            validator_model,
            raw[:240],
        )
        return {
            "flag": [],
            "issues": "In-Depth review returned an invalid result.",
            "unavailable": True,
        }
    flag = sorted(
        {
            d
            for d in (verdict.get("flag") or [])
            if isinstance(d, int) and 1 <= d <= len(claims)
        }
    )
    logger.info(
        "indepth-validator[%s] flag=%s/%d claims issues=%r",
        validator_model,
        flag,
        len(claims),
        (verdict.get("issues") or "")[:120],
    )
    result: Dict[str, Any] = {"flag": flag, "issues": verdict.get("issues", "")}
    if isinstance(verdict.get("checked"), list):
        checked = [
            {
                "question": str(item.get("question") or "").strip(),
                "chart": str(item.get("chart") or "").strip(),
            }
            for item in verdict["checked"]
            if isinstance(item, dict)
            and (
                str(item.get("question") or "").strip()
                or str(item.get("chart") or "").strip()
            )
        ]
        result["checked"] = checked
    if citation_support:
        raw_unsupported = verdict.get("unsupported")
        valid_unsupported = isinstance(raw_unsupported, list) and all(
            isinstance(d, int) and not isinstance(d, bool) and 1 <= d <= len(claims)
            for d in raw_unsupported
        )
        has_not_addressed = "not_addressed" in verdict
        raw_not_addressed = verdict.get("not_addressed")
        valid_not_addressed = not has_not_addressed or (
            isinstance(raw_not_addressed, list)
            and all(
                isinstance(d, int) and not isinstance(d, bool) and 1 <= d <= len(claims)
                for d in raw_not_addressed
            )
        )
        if valid_unsupported and valid_not_addressed:
            result["unsupported"] = sorted(set(raw_unsupported))
            if isinstance(raw_not_addressed, list):
                result["not_addressed"] = sorted(set(raw_not_addressed))
    return result


def _indepth_validation_messages(
    *,
    chart: str,
    gathered: str,
    answer_text: str,
    claims: List[str],
    validation_prompt: str = "validation",
    citation_support: bool = False,
) -> List[Dict[str, Any]]:
    instruction = load_prompt(validation_prompt + "-indepth")
    if citation_support:
        instruction += "\n\n" + load_prompt(_INDEPTH_CITATION_SUPPORT_PROMPT)
    numbered = "\n".join(f"{i}. {c}" for i, c in enumerate(claims, start=1))
    audit_user = (
        instruction
        + "\n\n"
        + _LEDGER_NOTE
        + "\n\n=== DIRECT ANSWER (context) ===\n"
        + answer_text
        + "\n\n=== IN-DEPTH CLAIMS (numbered; return the numbers to FLAG) ===\n"
        + numbered
    )
    rec_msg = records_message(chart, gathered)
    turn_chart = getattr(rec_msg["content"], "turn_chart", "")
    return [
        rec_msg,
        {"role": "user", "content": with_turn_records(audit_user, turn_chart)},
    ]


def _comparable(text: str) -> str:
    text = re.sub(r"\[\d+(?:\s*,\s*\d+)*\]", " ", str(text or "")).lower()
    text = re.sub(r"^\s*(?:the|a|an)\s+", "", " ".join(text.split()))
    return text.strip(" .,;:")


def _overruled_by(
    error: Mapping[str, Any], verified: Sequence[Mapping[str, Any]]
) -> bool:
    """Whether a reviewer error targets only a statement the deterministic date checks confirmed.

    The error's wrong text must lie within the confirmed fact, or be that fact with nothing but
    punctuation around it: an error that also quotes another assertion is not overruled.
    """
    wrong = _comparable(error.get("wrong") or "")
    if not wrong:
        return False
    for check in verified:
        claim = _comparable(check.get("claim") or "")
        if not claim:
            continue
        if wrong in claim or (
            claim in wrong and not re.search(r"\w", wrong.replace(claim, " "))
        ):
            return True
    return False


def _normalized_text(value: Any) -> str:
    return " ".join(unicodedata.normalize("NFKC", str(value or "")).casefold().split())


def _quoted_in_chart(error: Mapping[str, Any], chart: str) -> bool:
    """Whether the reviewer's ``chart`` quote points at the chart it reviewed.

    A flag that quotes a record (by its ``[N]`` index or its text) is a finding; one that
    quotes nothing the chart holds is the reviewer's doubt and is shown as such, never as a mark.
    """
    raw = str(error.get("chart") or "")
    chart_text = _normalized_text(chart)
    if not chart_text:
        return False
    if any(f"[{index}]" in chart for index in _INLINE_CITATION_RE.findall(raw)):
        return True
    quote = _normalized_text(_INLINE_CITATION_RE.sub("", raw))
    if len(quote) >= 4 and quote in chart_text:
        return True
    runs = [run.strip() for run in re.split(r"[;,.()]", quote)]
    longest = max(runs, key=len) if runs else ""
    return len(longest) >= 12 and longest in chart_text


def _review_flag_note(errors: Sequence[Mapping[str, Any]]) -> str:
    """Clinician-facing note for an answer the reviewer flagged and the Hub left as written."""
    first = errors[0] if errors else {}
    wrong = str(first.get("wrong") or "").strip()
    chart = str(first.get("chart") or "").strip()
    detail = ""
    if wrong and chart:
        detail = f': it questioned "{wrong}" against {chart}'
    elif wrong or chart:
        detail = f": {wrong or chart}"
    more = f" ({len(errors) - 1} more)" if len(errors) > 1 else ""
    return (
        "A second model review flagged a possible error"
        + detail
        + more
        + ". The answer is shown as written; verify against the chart."
    )


async def _review_existing_answer(
    client: httpx.AsyncClient,
    *,
    messages: List[Dict[str, Any]],
    gathered: str,
    chart: str,
    temporal_facts: Optional[Dict[str, Any]],
    temporal_gate_mode: str,
    reviewer_model: str,
    reviewer_prompt: str,
    validator_temperature: float,
    validator_repeat_penalty: Optional[float],
    validator_dry: Optional[float],
    max_tokens: Optional[int],
    steps: List[Dict[str, Any]],
    payload_override: Optional[Dict[str, Any]] = None,
    review_chart_selector: Optional[
        Callable[[str, List[Any], str], Awaitable[str]]
    ] = None,
    citation_verdicts: Optional[Dict[int, bool]] = None,
) -> Tuple[
    str, Dict[str, Any], str, Dict[str, Any], Optional[Dict[str, Any]], Optional[str]
]:
    """Review an already-visible Answer and return an updated chartsearchai envelope.

    This is the async staged validation leg. Deterministic gates can patch high-confidence
    temporal/date failures from the chart's dated records. The LLM reviewer only labels: an error it
    reports leaves the answer as written, marked needs_review with a yellow note, and an error that
    targets a statement the date checks confirmed is set aside.

    When ``citation_verdicts`` is given (grounding folded into the review), the reviewer also
    judges each cited record and the dict is filled with its per-index verdicts.
    """
    payload = payload_override or _review_payload_from_messages(messages)
    original_answer = str(
        payload.get("answer") or _latest_assistant_text(messages) or ""
    )
    answer_text = original_answer
    citations = [
        c
        for c in (payload.get("citations") or _extract_citations(answer_text))
        if isinstance(c, int)
    ]
    blocks = payload.get("blocks") if isinstance(payload.get("blocks"), list) else []
    question = str(
        payload.get("original_question")
        or payload.get("question")
        or _latest_user_text(messages)
        or ""
    )
    issues: List[Any] = []
    status = "checked"
    summary = "Answer checked against chart and deterministic temporal/date rules."
    answer_conf = {"level": "green", "note": ""}
    temporal_gate_result: Optional[Dict[str, Any]] = None

    if not payload:
        validation = _answer_validation_wire(
            "unavailable",
            summary="Answer check could not run because the review payload was missing.",
            issues=[{"reason": "missing answer_to_review.v1 payload"}],
        )
        answer_conf = {
            "level": "yellow",
            "note": "Answer check unavailable: missing review payload.",
        }
        content = _assemble_answer_envelope(
            answer_text, citations, blocks, answer_conf, validation
        )
        return content, answer_conf, answer_text, validation, None, None

    if not _is_substantive_answer(answer_text):
        status = "needs_review"
        summary = "The answer check found a non-substantive answer and could not safely repair it."
        issues.append(
            {
                "id": "substance_gate",
                "reason": "The answer is empty, punctuation-only, or fallback text.",
            }
        )
        answer_conf = {
            "level": "red",
            "note": "Answer check found no usable answer. Verify against the chart.",
        }
    else:
        block_text, block_refs = _block_temporal_text_and_refs(blocks)
        gate_answer_text = answer_text + (("\n" + block_text) if block_text else "")
        gate_citations = sorted(set(citations or []) | set(block_refs))
        temporal_gate_result = _nonblocking_temporal_gate(
            temporal.run_temporal_gate(
                question,
                gate_answer_text,
                gate_citations,
                temporal_facts,
                temporal_gate_mode,
            )
        )
        if temporal_gate_result.get("status") == "warn":
            issues.extend(
                [
                    c
                    for c in (temporal_gate_result.get("checks") or [])
                    if c.get("status") == "warn"
                ]
            )

    if status in {"checked", "edited"} and _is_substantive_answer(answer_text):
        review_text = answer_text
        block_text, _block_refs = _block_temporal_text_and_refs(
            blocks, include_refs=True
        )
        if block_text:
            review_text += "\n\n=== STRUCTURED BLOCK TEXT ===\n" + block_text
        review_chart = (
            await review_chart_selector(answer_text, blocks, "answer_review")
            if review_chart_selector is not None
            else chart
        )
        verified = temporal.verified_series_endpoints(
            question, answer_text, temporal_facts
        )
        try:
            verdict = await _validate_answer_label(
                client,
                reviewer_model,
                chart=review_chart,
                gathered=gathered,
                answer_text=review_text,
                max_tokens=max_tokens,
                temperature=validator_temperature,
                repeat_penalty=validator_repeat_penalty,
                dry=validator_dry,
                validation_prompt=reviewer_prompt or _LABEL_VALIDATOR_PROMPT,
                verified=verified,
                citation_support=citation_verdicts is not None,
            )
        except Exception as e:
            logger.warning("answer-review validator call failed: %s", e)
            verdict = {
                "answer_ok": False,
                "errors": [],
                "unavailable": True,
                "reason": str(e),
            }

        if verdict.get("unavailable"):
            reason = str(verdict.get("reason") or "Answer review was unavailable.")
            validation = _answer_validation_wire(
                "unavailable",
                summary=(
                    "Answer check unavailable; the review model did not return a "
                    "usable result."
                ),
                issues=[{"id": "answer_review_unavailable", "reason": reason}],
                original_answer=(
                    original_answer if original_answer != answer_text else None
                ),
            )
            answer_conf = {
                "level": "yellow",
                "note": "Answer check unavailable; verify against the chart.",
            }
            content = _assemble_answer_envelope(
                answer_text, citations, blocks, answer_conf, validation
            )
            steps.append(
                {
                    "role": "answer_review",
                    "model": reviewer_model,
                    "status": "unavailable",
                    "reason": reason,
                }
            )
            return (
                content,
                answer_conf,
                answer_text,
                validation,
                temporal_gate_result,
                original_answer if original_answer != answer_text else None,
            )

        if citation_verdicts is not None:
            citation_verdicts.update(verdict.get("citations") or {})
        errs = (verdict or {}).get("errors") or []
        overruled = [err for err in errs if _overruled_by(err, verified)]
        errs = [err for err in errs if err not in overruled]
        if overruled and not errs:
            verdict = {**verdict, "answer_ok": True, "errors": []}
        review_step = {
            "role": "answer_review",
            "mode": "label",
            "model": reviewer_model,
            "answer_ok": (verdict or {}).get("answer_ok", True),
            "n_errors": len(errs),
            "errors": errs,
        }
        if overruled:
            review_step["overruled_by_date_checks"] = overruled
        if isinstance((verdict or {}).get("checked"), list):
            review_step["checked"] = list(verdict["checked"])
        if citation_verdicts is not None:
            review_step["citation_support"] = {
                str(index): supported
                for index, supported in citation_verdicts.items()
                if not isinstance(index, tuple)
            }
        quoted = [err for err in errs if _quoted_in_chart(err, review_chart)]
        unquoted = [err for err in errs if err not in quoted]
        if unquoted:
            review_step["unverified"] = unquoted
        review_step["review_status"] = "flagged" if quoted else "clean"
        steps.append(review_step)
        if verdict and not verdict.get("answer_ok", True) and quoted:
            # The reviewer is another pass of a model like the one that wrote the answer, so its
            # verdict labels the answer; it never replaces or hides it.
            issues.extend(quoted)
            status = "needs_review"
            summary = "Review flagged a possible error; the answer is shown as written."
            answer_conf = {"level": "yellow", "note": _review_flag_note(quoted)}
        if unquoted:
            # The reviewer doubted a statement but quoted nothing the chart holds.
            issues.extend(
                {
                    "id": "review_doubt",
                    "status": "info",
                    "severity": "info",
                    "wrong": str(err.get("wrong") or ""),
                    "chart": str(err.get("chart") or ""),
                    "reason": "The reviewer questioned this but quoted no chart record for it.",
                }
                for err in unquoted
            )

    original_for_wire = (
        original_answer
        if status == "edited" and original_answer != answer_text
        else None
    )
    validation = _answer_validation_wire(
        status,
        summary=summary,
        issues=issues,
        original_answer=original_for_wire,
    )
    content = _assemble_answer_envelope(
        answer_text, citations, blocks, answer_conf, validation
    )
    steps.append(
        {
            "role": "answer_review_result",
            "model": reviewer_model,
            "status": status,
            "n_issues": len(issues),
        }
    )
    return (
        content,
        answer_conf,
        answer_text,
        validation,
        temporal_gate_result,
        original_for_wire,
    )


async def _gen_indepth(
    client: httpx.AsyncClient,
    synth_model: str,
    base_messages: List[Dict[str, Any]],
    indepth_instruction: str,
    gathered: str,
    answer_text: str,
    *,
    validator_model: Optional[str],
    validator_prompt: Optional[str],
    chart: str,
    synth_temperature: float,
    synth_repeat_penalty: Optional[float],
    synth_dry: Optional[float],
    validator_temperature: float,
    validator_repeat_penalty: Optional[float],
    validator_dry: Optional[float],
    max_tokens: Optional[int],
    steps: List[Dict[str, Any]],
    canonicalize_citations: bool = False,
    review_context_fitter: Optional[Callable[[List[str]], Awaitable[str]]] = None,
    citation_support: bool = False,
) -> Tuple[List[str], Dict[str, Any]]:
    """Synthesize the In-Depth claims once and label them with one review.

    The reviewer is another pass of a model like the writer, so it never removes a claim or asks
    for a new draft. Every claim is returned; the conf lists the 1-based claims the reviewer
    flagged (``flagged``) for the In-Depth gate to mark, or says the review was unavailable.
    Every model call is recorded in `steps`.
    """
    green = {"level": "green", "note": ""}
    claims = await _synthesize_indepth(
        client,
        synth_model,
        base_messages,
        indepth_instruction,
        gathered,
        answer_text,
        temperature=synth_temperature,
        max_tokens=max_tokens,
        repeat_penalty=synth_repeat_penalty,
        dry=synth_dry,
    )
    original_claims = list(claims)
    if canonicalize_citations:
        claims = [temporal.canonicalize_indepth_citations(claim)[0] for claim in claims]
    synth_step = {"role": "indepth_synth", "model": synth_model, "claims": list(claims)}
    if claims != original_claims:
        synth_step["original_claims"] = original_claims
        synth_step["citation_canonicalized"] = True
    steps.append(synth_step)
    if not (validator_model and claims):
        return claims, green

    try:
        audit_chart = (
            await review_context_fitter(claims)
            if review_context_fitter is not None
            else chart
        )
        verdict = await _validate_indepth_verdict(
            client,
            validator_model,
            chart=audit_chart,
            gathered=gathered,
            answer_text=answer_text,
            claims=claims,
            max_tokens=max_tokens,
            temperature=validator_temperature,
            repeat_penalty=validator_repeat_penalty,
            dry=validator_dry,
            validation_prompt=validator_prompt or "validation",
            **({"citation_support": True} if citation_support else {}),
        )
    except InsufficientContextError:
        raise
    except Exception as e:
        logger.warning("indepth-validator call failed: %s", e)
        verdict = {
            "flag": [],
            "issues": "In-Depth review unavailable.",
            "unavailable": True,
        }
    validator_step: Dict[str, Any] = {
        "role": "indepth_validator",
        "model": validator_model,
        "status": "unavailable" if verdict.get("unavailable") else "checked",
        "flag": verdict.get("flag") or [],
        "issues": verdict.get("issues", ""),
        "claims_in": len(claims),
    }
    if isinstance(verdict.get("checked"), list):
        validator_step["checked"] = list(verdict["checked"])
    steps.append(validator_step)
    if verdict.get("unavailable"):
        return claims, {
            "level": "yellow",
            "status": "unreviewed",
            "note": "In-Depth review was unavailable; these points were not reviewed.",
        }
    flagged = list(verdict.get("flag") or [])
    # Folded grounding: the review's citation verdicts travel with its labels to the In-Depth gate.
    support: Dict[str, Any] = {}
    if isinstance(verdict.get("checked"), list):
        support["checked"] = list(verdict["checked"])
    if citation_support and isinstance(verdict.get("unsupported"), list):
        support["citation_unsupported"] = list(verdict["unsupported"])
        if isinstance(verdict.get("not_addressed"), list):
            support["citation_not_addressed"] = list(verdict["not_addressed"])
    if not flagged:
        return claims, {**green, **support}
    issues = " ".join(str(verdict.get("issues") or "").split())
    return claims, {
        "level": "yellow",
        "status": "flagged",
        "flagged": flagged,
        "issues": issues,
        "note": f"Review flagged {len(flagged)} of {len(claims)} points"
        + (f": {issues.rstrip('.')}" if issues else "")
        + ". Verify them against the chart.",
        **support,
    }


def _extract_citations(text: str) -> List[int]:
    """The 1-based [N] citation indices a corrected answer cites, in order, deduped — so an adopted
    rewrite carries its own citations rather than the superseded draft's."""
    citations: List[int] = []
    for match in re.finditer(r"\[(\d+)\]", text or ""):
        index = int(match.group(1))
        if index not in citations:
            citations.append(index)
    return citations


async def _ensure_substantive_answer(
    client: httpx.AsyncClient,
    *,
    synth_model: str,
    base_messages: List[Dict[str, Any]],
    answer_instruction: str,
    gathered: str,
    response_format: Optional[Dict[str, Any]],
    answer_text: str,
    citations: List[int],
    blocks: List[Dict[str, Any]],
    synth_temperature: float,
    synth_repeat_penalty: Optional[float],
    synth_dry: Optional[float],
    max_tokens: Optional[int],
    max_loops: int,
    steps: List[Dict[str, Any]],
) -> Tuple[str, List[int], List[Dict[str, Any]], Dict[str, Any]]:
    """Re-synthesize a non-substantive draft once, otherwise fail closed."""
    answer_conf = {"level": "green", "note": ""}

    # --- Deterministic substance gate (always; NO model). A non-substantive draft (empty /
    # punctuation-only / the fallback string) must NEVER ship green — the LLM validator fails open on a
    # "." answer. Re-synthesize up to max_loops; if it stays non-substantive, ship the fallback envelope
    # with RED confidence. Mirrors harness runner._row_is_good so the hub never ships what resume re-runs.
    if not _is_substantive_answer(answer_text):
        for i in range(max(1, max_loops)):
            retry_temp = max(synth_temperature, 0.4 + 0.1 * i)
            attempt_text, attempt_cit, attempt_blk = await _synthesize_answer(
                client,
                synth_model,
                base_messages,
                answer_instruction,
                gathered,
                response_format=response_format,
                temperature=retry_temp,
                max_tokens=max_tokens,
                repeat_penalty=synth_repeat_penalty,
                dry=synth_dry,
            )
            steps.append(
                {
                    "role": "answer_resynth",
                    "model": synth_model,
                    "reason": "non-substantive",
                    "attempt": i + 1,
                    "output": attempt_text,
                }
            )
            if _is_substantive_answer(attempt_text):
                answer_text, citations, blocks = attempt_text, attempt_cit, attempt_blk
                answer_conf = {
                    "level": "yellow",
                    "note": "The first draft was not a usable answer and was written again.",
                }
                break
        else:
            steps.append(
                {"role": "substance_gate", "result": "fallback", "model": synth_model}
            )
            return (
                FALLBACK_ANSWER,
                [],
                [],
                {
                    "level": "red",
                    "note": "The team could not produce a usable answer this turn. Verify against the chart.",
                },
            )

    return answer_text, citations, blocks, answer_conf


# Per-turn reasoning trace: the hub appends one structured line per turn to a writable mount so the
# Reports can render the stage flow and per-section confidence from this trace. New requests carry
# a session correlation key; historical runs fall back to level, exact question, and nearest time.
_TRACE_DIR = os.environ.get("TEAM_TRACE_DIR", "/app/trace")


def _write_cancellation_trace(
    level_id: Optional[str],
    messages: List[Dict[str, Any]],
    *,
    router_lock_released: bool,
    router_slot_evidence: Optional[Mapping[str, int]] = None,
) -> None:
    """Record request-local preemption evidence after the active model slot unwinds."""
    try:
        question = _latest_user_text(messages)
        entry = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "event": "stream_cancelled",
            "level_id": level_id,
            "question": question[:2000],
            "router_lock_released": router_lock_released,
        }
        if router_slot_evidence is not None:
            entry["router_slot_evidence"] = dict(router_slot_evidence)
        os.makedirs(_TRACE_DIR, exist_ok=True)
        with open(
            os.path.join(_TRACE_DIR, "cancellations.jsonl"), "a", encoding="utf-8"
        ) as stream:
            stream.write(json.dumps(entry, default=str) + "\n")
    except Exception as error:  # pragma: no cover - defensive
        logger.warning("cancellation trace write failed (non-fatal): %s", error)


def _write_trace(
    level_id: Optional[str],
    messages: List[Dict[str, Any]],
    *,
    orchestrator: Optional[str],
    expert: Optional[str],
    synthesizer: Optional[str],
    validator: Optional[str],
    steps: List[Dict[str, Any]],
    answer_confidence: Dict[str, Any],
    indepth_confidence: Dict[str, Any],
    answer_text: str = "",
    in_depth_claims: Optional[List[str]] = None,
    reference_date: Optional[str] = None,
    temporal_facts: Optional[Dict[str, Any]] = None,
    temporal_gate: Optional[Dict[str, Any]] = None,
    original_answer_text: Optional[str] = None,
    answer_validation: Optional[Dict[str, Any]] = None,
    sampling: Optional[Dict[str, Any]] = None,
    context_summary: Optional[Dict[str, Any]] = None,
    request_context: Optional[Mapping[str, Any]] = None,
    indepth_temporal_gate: Optional[Dict[str, Any]] = None,
    final_references: Optional[List[Dict[str, Any]]] = None,
) -> None:
    """Append one per-turn reasoning-trace line — the structured package a client renders (the
    SHIPPED answer + in-depth claims + per-section confidence + the ordered call steps). Best-effort:
    never raises (a trace-write failure must never break a turn)."""
    try:
        question = ""
        for m in reversed(messages):
            if m.get("role") == "user":
                c = m.get("content")
                question = c if isinstance(c, str) else json.dumps(c)
                break
        request_context = request_context or {}
        correlation = {
            key: str(request_context.get(key))
            for key in ("session", "request_id", "message_id")
            if request_context.get(key) is not None
            and str(request_context.get(key)).strip()
        }
        entry = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level_id": level_id,
            "question": question[:2000],
            "correlation": correlation,
            "reference_date": reference_date,
            "models": {
                "orchestrator": orchestrator,
                "expert": expert,
                "synthesizer": synthesizer,
                "validator": validator,
            },
            "sampling": sampling or {},
            "hub_revision": resolve_hub_build_revision(),
            "answer_text": answer_text,
            "in_depth_claims": in_depth_claims or [],
            "answer_confidence": answer_confidence,
            "indepth_confidence": indepth_confidence,
            "temporal_facts_summary": temporal.compact_temporal_facts_summary(
                temporal_facts
            ),
            "temporal_gate": temporal_gate,
            "indepth_temporal_gate": indepth_temporal_gate,
            "original_answer_text": original_answer_text,
            "answer_validation": answer_validation,
            "context": context_summary,
            "final_references": final_references or [],
            "steps": steps,
        }
        os.makedirs(_TRACE_DIR, exist_ok=True)
        with open(os.path.join(_TRACE_DIR, "trace.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, default=str) + "\n")
    except Exception as e:  # pragma: no cover - defensive
        logger.warning("trace write failed (non-fatal): %s", e)


async def _gather_evidence(
    client: httpx.AsyncClient,
    *,
    has_expert: bool,
    orchestrator_model: str,
    orchestrator_system: str,
    expert_model: Optional[str],
    expert_system: str,
    messages: List[Dict[str, Any]],
    chart: str,
    max_tokens: Optional[int],
    orch_temp: Optional[float] = None,
    orch_rp: Optional[float] = None,
    orch_dry: Optional[float] = None,
    exp_temp: Optional[float] = None,
    exp_rp: Optional[float] = None,
    exp_dry: Optional[float] = None,
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Gather optional clinical-expert context for a compiled ``gather`` stage.

    Evidence retrieval is completed by ``ContextSource`` adapters before this stage. The
    orchestrator may consult the configured expert over that normalized, numbered ledger.
    """
    expert_notes: List[str] = []
    orch_steps: List[Dict[str, Any]] = []

    # The tool loop runs under the orchestrator's OWN system prompt — not chartsearchai's envelope
    # prompt, which biases a small model toward answering immediately. The caller's `messages` is
    # left untouched for the synthesis prefix.
    orch_system_content = (
        f"{orchestrator_system}\n\n{CHART_MARKER}\n{chart}"
        if chart
        else orchestrator_system
    )
    orch_turns = _coalesce_consecutive_user_messages(
        [m for m in messages if m.get("role") != "system" and not is_chart_message(m)]
    )
    loop_messages: List[Dict[str, Any]] = [
        {"role": "system", "content": orch_system_content},
        *orch_turns,
    ]
    tools = _tool_definitions(has_expert)

    try:
        for _ in range(MAX_TOOL_ITERATIONS if tools else 0):
            msg = await _chat(
                client,
                orchestrator_model,
                loop_messages,
                tools=tools,
                temperature=orch_temp,
                max_tokens=max_tokens,
                repeat_penalty=orch_rp,
                dry_multiplier=orch_dry,  # DRY default OFF for tool-calling
            )
            tool_calls = msg.get("tool_calls")
            orch_steps.append(
                {
                    "role": "orchestrator",
                    "model": orchestrator_model,
                    "tool_calls": [
                        tc.get("function", {}).get("name") for tc in (tool_calls or [])
                    ],
                }
            )
            if not tool_calls:
                break  # orchestrator has gathered enough; proceed to synthesis
            loop_messages.append(msg)
            seen: set = set()  # dedupe identical calls within this message
            for tc in tool_calls:
                name = tc.get("function", {}).get("name")
                try:
                    args = json.loads(tc["function"]["arguments"] or "{}")
                except (json.JSONDecodeError, KeyError, TypeError):
                    args = {}
                dedup_key = (name, json.dumps(args, sort_keys=True))
                if dedup_key in seen:
                    observation = "(duplicate tool call ignored)"
                else:
                    seen.add(dedup_key)
                    if name == "medical_expert":
                        observation = await _run_medical_expert(
                            client,
                            args.get("query", ""),
                            chart,
                            expert_system,
                            model=expert_model,
                            temperature=exp_temp,
                            repeat_penalty=exp_rp,
                            dry_multiplier=exp_dry,
                        )
                        expert_notes.append(observation)
                        orch_steps.append(
                            {
                                "role": "medical_expert",
                                "model": expert_model,
                                "query": args.get("query", ""),
                                "note": observation[:400],
                            }
                        )
                    else:
                        observation = f"(unknown tool: {name})"
                loop_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": tc.get("id"),
                        "content": observation,
                    }
                )
    except ContextSourceError:
        raise
    except Exception as e:
        logger.warning("orchestrator tool loop failed, proceeding to synthesis: %s", e)

    return expert_notes, orch_steps
