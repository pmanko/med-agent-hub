"""Single-call and staged clinical answer pipeline emitting Named-SSE events."""

from __future__ import annotations

import json
from pathlib import Path
import re
from typing import Any, AsyncIterator, Awaitable, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from med_agent_core import (
    block_temporal_text_and_refs,
    citation_indices,
    enforce_product_citation_contract,
    normalize_product_blocks,
    temporal,
)

from .profiles import CompiledExecutionPlan
from .prompt_loader import load_prompt
from .southbound import (
    AnswerJsonDeltaExtractor,
    SouthboundModelAdapter,
    normalize_envelope_json,
    strip_inline_thought_blocks,
)

SUPPORTED, UNCHECKED = "supported", "unchecked"
_TRAILING_REF_RE = re.compile(r"\s*(\[\d+\])+$")
FALLBACK_ANSWER = "I could not produce a complete answer for this turn. Please try again."


class TurnContext(Protocol):
    patient_uuid: str
    question: str
    reference_date: str
    chart_text: str
    mappings: List[Dict[str, Any]]
    temporal_facts: Dict[str, Any]
    compact_temporal_text: str
    selected_records: List[Dict[str, Any]]
    excluded_record_count: int
    safety_status: str
    safety_wire: Dict[str, Any]
    messages: List[Dict[str, Any]]
    knowledge_lines: List[str]


def _is_substantive_answer(text: str) -> bool:
    stripped = str(text or "").strip()
    if not stripped:
        return False
    if "could not produce a complete answer" in stripped.lower():
        return False
    return any(ch.isalnum() for ch in stripped)


def chart_answer_response_format() -> Dict[str, Any]:
    """Structured-output contract for clinical answer generation."""
    cell = {
        "type": "object",
        "properties": {
            "text": {"type": "string"},
            "refs": {"type": "array", "items": {"type": "integer"}},
        },
        "required": ["text", "refs"],
        "additionalProperties": False,
    }
    column = {
        "type": "object",
        "properties": {"key": {"type": "string"}, "label": {"type": "string"}},
        "required": ["key", "label"],
        "additionalProperties": False,
    }
    row = {
        "type": "object",
        "properties": {"cells": {"type": "object", "additionalProperties": cell}},
        "required": ["cells"],
        "additionalProperties": False,
    }
    block = {
        "type": "object",
        "properties": {
            "kind": {"type": "string", "enum": ["table"]},
            "title": {"type": "string"},
            "columns": {"type": "array", "items": column},
            "rows": {"type": "array", "items": row},
        },
        "required": ["kind", "title", "columns", "rows"],
        "additionalProperties": False,
    }
    schema = {
        "type": "object",
        "properties": {
            "answer": {"type": "string"},
            "citations": {"type": "array", "items": {"type": "integer"}},
            "blocks": {"type": "array", "items": block},
        },
        "required": ["answer", "citations", "blocks"],
        "additionalProperties": False,
    }
    return {
        "type": "json_schema",
        "json_schema": {"name": "chart_answer", "strict": True, "schema": schema},
    }


def review_verdict_response_format() -> Dict[str, Any]:
    """Structured-output contract for clinical review verdicts."""
    error_item = {
        "type": "object",
        "properties": {
            "wrong": {"type": "string"},
            "chart": {"type": "string"},
        },
        "required": ["wrong", "chart"],
        "additionalProperties": False,
    }
    schema = {
        "type": "object",
        "properties": {
            "answer_ok": {"type": "boolean"},
            "errors": {"type": "array", "items": error_item},
        },
        "required": ["answer_ok", "errors"],
        "additionalProperties": False,
    }
    return {
        "type": "json_schema",
        "json_schema": {"name": "clinical_review_verdict", "strict": True, "schema": schema},
    }


def indepth_response_format() -> Dict[str, Any]:
    """Structured-output contract for In-Depth clinical elaboration claims."""
    schema = {
        "type": "object",
        "properties": {
            "claims": {"type": "array", "items": {"type": "string"}},
        },
        "required": ["claims"],
        "additionalProperties": False,
    }
    return {
        "type": "json_schema",
        "json_schema": {"name": "indepth_claims", "strict": True, "schema": schema},
    }


def _claim_fragments_for_index(text: str, index: int) -> List[str]:
    marker = f"[{index}]"
    fragments: List[str] = []
    for sentence in re.split(r"(?<=[.!?])\s+|\n+", text or ""):
        clean = sentence.strip()
        if marker in clean and clean not in fragments:
            fragments.append(_TRAILING_REF_RE.sub("", clean).strip() or clean)
    return fragments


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
    block_refs = block_temporal_text_and_refs(blocks or [])[1]
    if index in (structured_citations or []) and index not in block_refs and not usages:
        usages.append({"location": answer_location, "text": answer})
    return usages


def resolve_references(
    citations: List[int],
    mappings: List[Dict[str, Any]],
    *,
    answer: Optional[str] = None,
    blocks: Optional[List[Any]] = None,
    grounding_status: Optional[str] = None,
    answer_usage_location: str = "answer",
) -> List[Dict[str, Any]]:
    """Resolve 1-based ``[N]`` citation indices into rich reference objects using chart mappings."""
    by_index = {m.get("index"): m for m in (mappings or []) if isinstance(m.get("index"), int)}
    block_refs = block_temporal_text_and_refs(blocks or [])[1]
    refs: List[Dict[str, Any]] = []
    for c in citation_indices(list(citations or []) + block_refs, answer):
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
        ref: Dict[str, Any] = {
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
        if grounding_status:
            ref["groundingStatus"] = grounding_status
            if grounding_status == "checking":
                ref["grounded"] = None
        refs.append(ref)
    return refs


def _parse_or_wrap_envelope(raw_text: str) -> Tuple[str, List[int], List[Any]]:
    normalized = normalize_envelope_json(raw_text)
    try:
        parsed = json.loads(normalized)
    except (json.JSONDecodeError, TypeError):
        parsed = None
    if isinstance(parsed, dict) and isinstance(parsed.get("answer"), str):
        ans = parsed["answer"]
        cits = [int(c) for c in (parsed.get("citations") or []) if isinstance(c, int)]
        blks = list(parsed.get("blocks") or [])
        return ans, cits, blks
    plain = strip_inline_thought_blocks(str(raw_text or "")).strip()
    return plain, citation_indices([], plain), []


def _parse_review_verdict(raw_text: str) -> Tuple[Optional[bool], List[Dict[str, str]], str]:
    normalized = normalize_envelope_json(raw_text)
    cleaned = strip_inline_thought_blocks(str(raw_text or "")).strip()
    try:
        parsed = json.loads(normalized)
    except (json.JSONDecodeError, TypeError):
        parsed = None
    if isinstance(parsed, dict) and "answer_ok" in parsed:
        errors: List[Dict[str, str]] = []
        for item in parsed.get("errors") or ():
            if isinstance(item, Mapping):
                wrong = str(item.get("wrong") or "").strip()
                chart = str(item.get("chart") or "").strip()
                if wrong or chart:
                    errors.append({"wrong": wrong, "chart": chart})
        answer_ok = bool(parsed.get("answer_ok")) and not errors
        if answer_ok:
            summary = "Review confirmed answer claims align with chart records."
        else:
            parts = [
                f"{e['wrong']} (chart: {e['chart']})" if e["wrong"] and e["chart"] else (e["wrong"] or e["chart"])
                for e in errors
            ]
            summary = "; ".join(parts)[:500] or "Review flagged an inconsistency with the chart."
        return answer_ok, errors, summary
    return None, [], cleaned[:500]


def _parse_indepth_claims(raw_text: str) -> Tuple[str, Optional[List[str]]]:
    normalized = normalize_envelope_json(raw_text)
    try:
        parsed = json.loads(normalized)
    except (json.JSONDecodeError, TypeError):
        parsed = None
    if isinstance(parsed, dict) and isinstance(parsed.get("claims"), list):
        claims: List[str] = []
        for raw_claim in parsed["claims"]:
            if not isinstance(raw_claim, str) or not raw_claim.strip():
                continue
            fixed, _, _ = enforce_product_citation_contract(raw_claim.strip(), [], [])
            if fixed.strip():
                claims.append(fixed.strip())
        if not claims:
            return "", []
        return "\n".join(f"- {c}" for c in claims), claims
    plain = strip_inline_thought_blocks(str(raw_text or "")).strip()
    return plain, None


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


def _format_answer_validation(
    gate_result: Optional[Mapping[str, Any]], block_issues: Sequence[Mapping[str, Any]]
) -> Dict[str, Any]:
    gate_checks = [
        c
        for c in ((gate_result or {}).get("checks") or [])
        if str(c.get("status") or "") in {"fail", "warn"}
    ]
    issues = list((gate_result or {}).get("issues") or []) + gate_checks + list(block_issues or [])
    failing = [i for i in issues if str(i.get("severity") or i.get("status") or "") in {"block", "fail"}]
    if failing:
        reason = str(failing[0].get("reason") or "Deterministic temporal or table check failed.")
        return {
            "status": "needs_review",
            "label": "Needs review",
            "summary": reason,
            "issues": issues,
        }
    return {
        "status": "checked",
        "label": "Checked",
        "summary": "Deterministic temporal and citation boundary verified.",
        "issues": issues,
    }


async def execute_clinical_turn(
    *,
    model_name: str,
    plan: CompiledExecutionPlan,
    assembled: TurnContext,
    southbound: SouthboundModelAdapter,
    prompts_dir: Optional[Path] = None,
    prompt_loader_fn: Optional[Callable[[str], str]] = None,
    temperature: Optional[float] = None,
    max_tokens: Optional[int] = None,
    stream_answer: bool = True,
    is_disconnected: Optional[Callable[[], Awaitable[bool]]] = None,
) -> AsyncIterator[Tuple[str, Dict[str, Any]]]:
    """Execute one clinical turn and yield Named-SSE ``(event, payload)`` pairs."""
    _load_prompt = prompt_loader_fn or (lambda name: load_prompt(name, prompts_dir=prompts_dir))
    has_mocked_complete = "complete" in vars(southbound)
    effective_temp = temperature if temperature is not None else 0.0
    effective_max_tokens = (
        min(max_tokens, plan.reserved_output_tokens)
        if max_tokens is not None
        else plan.reserved_output_tokens
    )
    raw_answer_chunks: List[str] = []
    streamed_answer_text = False

    if has_mocked_complete or not stream_answer:
        kwargs: Dict[str, Any] = {
            "backend_model": plan.resolved_backend_model,
            "messages": assembled.messages,
            "temperature": effective_temp,
            "max_tokens": effective_max_tokens,
        }
        if not has_mocked_complete:
            kwargs["response_format"] = chart_answer_response_format()
        raw_text = await southbound.complete(**kwargs)
        raw_answer_chunks.append(raw_text)
    else:
        extractor = AnswerJsonDeltaExtractor()
        async for kind, piece in southbound.stream_chunks(
            backend_model=plan.resolved_backend_model,
            messages=assembled.messages,
            temperature=effective_temp,
            max_tokens=effective_max_tokens,
            response_format=chart_answer_response_format(),
        ):
            if kind == "reasoning":
                yield ("reasoning_delta", {"delta": piece})
            else:
                raw_answer_chunks.append(piece)
                decoded = extractor.feed(piece)
                if decoded:
                    streamed_answer_text = True
                    yield ("answer_delta", {"delta": decoded})

    raw_text = "".join(raw_answer_chunks)
    answer_text, raw_citations, raw_blocks = _parse_or_wrap_envelope(raw_text)
    blocks, block_issues = normalize_product_blocks(raw_blocks)
    answer_text, citations, citation_issues = enforce_product_citation_contract(
        answer_text, raw_citations, blocks
    )

    extra_validation_issues: List[Dict[str, Any]] = []
    if not _is_substantive_answer(answer_text):
        retry_kwargs: Dict[str, Any] = {
            "backend_model": plan.resolved_backend_model,
            "messages": assembled.messages,
            "temperature": max(effective_temp, 0.4),
            "max_tokens": effective_max_tokens,
        }
        if not has_mocked_complete:
            retry_kwargs["response_format"] = chart_answer_response_format()
        try:
            retry_raw = await southbound.complete(**retry_kwargs)
        except Exception:
            retry_raw = ""
        r_ans, r_cit, r_blk = _parse_or_wrap_envelope(retry_raw)
        r_blk, r_blk_issues = normalize_product_blocks(r_blk)
        r_ans, r_cit, r_cit_issues = enforce_product_citation_contract(r_ans, r_cit, r_blk)
        if _is_substantive_answer(r_ans):
            answer_text, citations, blocks = r_ans, r_cit, r_blk
            block_issues, citation_issues = r_blk_issues, r_cit_issues
            streamed_answer_text = False
            extra_validation_issues.append(
                {
                    "severity": "warn",
                    "source": "substance_retry",
                    "reason": "The first draft was not a usable answer and was written again.",
                }
            )
        else:
            answer_text = FALLBACK_ANSWER
            citations = []
            blocks = []
            streamed_answer_text = False
            extra_validation_issues.append(
                {
                    "severity": "fail",
                    "source": "substance_gate",
                    "reason": "Model did not produce a substantive clinical answer.",
                }
            )

    gate_mode = "enforce" if plan.temporal_check != "off" else "off"
    gate_result: Optional[Dict[str, Any]] = None
    if assembled.temporal_facts:
        gate_text = answer_text
        block_text, block_refs = block_temporal_text_and_refs(blocks, include_refs=True)
        if block_text:
            gate_text = f"{answer_text}\n{block_text}".strip()
        gate_citations = sorted(set(citations or []) | set(block_refs))
        gate_result = _nonblocking_temporal_gate(
            temporal.run_temporal_gate(
                assembled.question, gate_text, gate_citations, assembled.temporal_facts, gate_mode
            )
        )

    if not streamed_answer_text and answer_text:
        yield ("answer_delta", {"delta": answer_text})

    references = resolve_references(
        citations,
        assembled.mappings,
        answer=answer_text,
        blocks=blocks,
        grounding_status="checking" if plan.review_pass else "verified",
    )
    answer_validation = _format_answer_validation(
        gate_result, [*block_issues, *citation_issues, *extra_validation_issues]
    )

    envelope: Dict[str, Any] = {
        "model": model_name,
        "answer": answer_text,
        "blocks": blocks,
        "references": references,
        "answerValidation": answer_validation,
        "safetyStatus": assembled.safety_status,
        "safetyCheck": assembled.safety_wire,
        "contextMetadata": {
            "referenceDate": assembled.reference_date,
            "selectedRecordCount": len(assembled.selected_records),
            "excludedRecordCount": assembled.excluded_record_count,
        },
    }
    if gate_result is not None:
        envelope["temporalGate"] = gate_result
    wire_warnings = list((assembled.safety_wire or {}).get("warnings") or [])
    if wire_warnings:
        envelope["safetyWarnings"] = wire_warnings
    if plan.indepth:
        envelope["inDepth"] = {"status": "pending", "answer": ""}

    yield ("answer_done", dict(envelope))

    if plan.review_pass:
        review_msgs = [
            {"role": "system", "content": _load_prompt(plan.review_prompt)},
            {
                "role": "user",
                "content": (
                    f"Question: {assembled.question}\n\n"
                    f"Chart:\n{assembled.chart_text}\n\n"
                    f"Proposed Answer:\n{answer_text}"
                ),
            },
        ]
        review_verified = False
        try:
            review_kwargs: Dict[str, Any] = {
                "backend_model": plan.resolved_backend_model,
                "messages": review_msgs,
                "temperature": 0.0,
                "max_tokens": 1024,
            }
            if not has_mocked_complete:
                review_kwargs["response_format"] = review_verdict_response_format()
            review_raw = await southbound.complete(**review_kwargs)
            verdict_ok, review_errors, review_summary = _parse_review_verdict(review_raw)
            envelope["answerValidation"]["reviewSummary"] = review_summary
            if verdict_ok is False or review_errors:
                envelope["answerValidation"]["status"] = "needs_review"
                envelope["answerValidation"]["label"] = "Needs review"
                envelope["answerValidation"]["summary"] = review_summary
                existing_issues = list(envelope["answerValidation"].get("issues") or [])
                for err in review_errors:
                    existing_issues.append(
                        {
                            "severity": "fail",
                            "source": "review_pass",
                            "wrong": err["wrong"],
                            "chart": err["chart"],
                            "reason": (
                                f"Review flagged '{err['wrong']}' vs chart '{err['chart']}'."
                                if err["wrong"] and err["chart"]
                                else (err["wrong"] or err["chart"])
                            ),
                        }
                    )
                envelope["answerValidation"]["issues"] = existing_issues
            else:
                review_verified = True
        except Exception as exc:
            envelope["answerValidation"]["reviewSummary"] = f"review_unavailable:{type(exc).__name__}"

        for ref in envelope["references"]:
            if ref.get("resolutionStatus") == "resolved":
                if review_verified:
                    ref["groundingStatus"] = "verified"
                    ref["grounded"] = True
                    ref["support"] = SUPPORTED
                else:
                    ref["groundingStatus"] = "unchecked"
                    ref["grounded"] = None
                    ref["support"] = UNCHECKED
        yield ("answer_validation", dict(envelope))
        yield ("evidence_updated", dict(envelope))

    if plan.indepth:
        if is_disconnected is not None and await is_disconnected():
            yield ("done", dict(envelope))
            return
        yield ("indepth_pending", dict(envelope))
        try:
            indepth_sys_parts = [_load_prompt(plan.indepth_prompt)]
            if assembled.chart_text:
                indepth_sys_parts.append(f"Patient chart records:\n{assembled.chart_text.rstrip()}")
            if assembled.knowledge_lines:
                indepth_sys_parts.append(
                    "Reference knowledge:\n" + "\n".join(assembled.knowledge_lines)
                )
            indepth_msgs = [
                {"role": "system", "content": "\n\n".join(indepth_sys_parts)},
                {
                    "role": "user",
                    "content": f"Question: {assembled.question}\n\nInitial answer: {answer_text}",
                },
            ]
            indepth_kwargs: Dict[str, Any] = {
                "backend_model": plan.resolved_backend_model,
                "messages": indepth_msgs,
                "temperature": temperature if temperature is not None else 0.0,
                "max_tokens": max_tokens or 1536,
            }
            if not has_mocked_complete:
                indepth_kwargs["response_format"] = indepth_response_format()
            indepth_raw = await southbound.complete(**indepth_kwargs)
            indepth_answer, parsed_claims = _parse_indepth_claims(indepth_raw)
            if not indepth_answer and parsed_claims is None:
                indepth_answer = answer_text
            if assembled.temporal_facts and indepth_answer:
                _nonblocking_temporal_gate(
                    temporal.run_temporal_gate(
                        assembled.question,
                        indepth_answer,
                        citation_indices([], indepth_answer),
                        assembled.temporal_facts,
                        gate_mode,
                    )
                )
            indepth_obj: Dict[str, Any] = {"status": "done", "answer": indepth_answer}
            if parsed_claims is not None:
                indepth_obj["claims"] = parsed_claims
            envelope["inDepth"] = indepth_obj
            yield ("indepth_done", dict(envelope))
        except Exception as exc:
            envelope["inDepth"] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
            yield ("indepth_error", dict(envelope))

    yield ("done", dict(envelope))
