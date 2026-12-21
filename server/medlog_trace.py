"""Canonical TurnTrace model and pluggable sinks (JSONL + async MedLog HTTP)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import socket
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

import httpx

logger = logging.getLogger(__name__)

MEDLOG_VERSION = "0.1"
DEFAULT_CONTENT_MODE = "full"
_VALID_CONTENT_MODES = frozenset({"full", "redacted"})
_SAFE_IDENT_RE = re.compile(r"^[a-zA-Z0-9._:/@-]{1,64}$")
_SAFE_STEP_SCALAR_KEYS = frozenset(
    {
        "model",
        "status",
        "applied",
        "selection_mode",
        "ledger_records",
        "tier",
        "budget_tokens",
        "cache_hit",
        "elapsed_ms",
        "tokens_in",
        "tokens_out",
        "verdict",
    }
)
_VALID_CALLER_TYPES = frozenset({"clinician", "patient", "admin", "service"})
_TRACEPARENT_RE = re.compile(
    r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$", re.IGNORECASE
)
_ROLE_NON_ALNUM_RE = re.compile(r"[^a-zA-Z0-9._-]+")
_BOOKKEEPING_ROLES = frozenset(
    {"stage_timing", "context_preparation_timing", "exact_request_budgets"}
)
_TOOL_ROLES = frozenset(
    {"kb", "ddi", "drug_safety", "terminology", "tool", "tool_call"}
)
_EXPLANATION_ROLES = frozenset(
    {
        "temporal_gate",
        "indepth_temporal_gate",
        "answer_validation",
        "answer_review",
        "answer_grounding",
        "indepth_grounding",
        "grounding",
        "citation_contract",
        "table_contract",
        "agreement",
        "laya_verify",
        "deterministic_triage",
        "substance_check",
    }
)
_TEXT_CHUNK_ROLES = frozenset(
    {
        "context",
        "context_reselection",
        "conversation_history",
        "orchestrator",
        "expert",
        "answer_synth",
        "pre_gate_draft",
        "indepth",
        "indepth_synth",
        "indepth_resynth",
    }
)

_PENDING_TASKS: set[asyncio.Task[Any]] = set()
_PENDING_THREADS: set[threading.Thread] = set()


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _normalize_iso(value: Any, fallback: str) -> str:
    if not isinstance(value, str) or not value.strip():
        return fallback
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except ValueError:
        return fallback


def parse_or_mint_traceparent(header_val: Optional[str]) -> Tuple[str, str, str]:
    """Return ``(traceparent, trace_id, span_id)`` validating W3C traceparent format."""
    if isinstance(header_val, str):
        match = _TRACEPARENT_RE.match(header_val.strip())
        if match:
            trace_id = match.group(1).lower()
            span_id = match.group(2).lower()
            flags = match.group(3).lower()
            if trace_id != "0" * 32 and span_id != "0" * 16:
                return f"00-{trace_id}-{span_id}-{flags}", trace_id, span_id
    trace_id = uuid.uuid4().hex
    span_id = uuid.uuid4().hex[:16]
    return f"00-{trace_id}-{span_id}-01", trace_id, span_id


def mint_turn_receipt(*, traceparent: Optional[str] = None) -> Dict[str, str]:
    """Mint one immutable per-turn MedLog correlation receipt."""
    tp, _, _ = parse_or_mint_traceparent(traceparent)
    return {
        "run_id": str(uuid.uuid4()),
        "start_event_id": str(uuid.uuid4()),
        "output_event_id": str(uuid.uuid4()),
        "medlog_version": MEDLOG_VERSION,
        "traceparent": tp,
    }


def _artifact_type_for_role(role: str) -> str:
    clean = (role or "").strip().lower()
    if clean in _TOOL_ROLES or "drug" in clean or "ddi" in clean:
        return "tool_call"
    if clean in _EXPLANATION_ROLES or "gate" in clean or "review" in clean or "grounding" in clean:
        return "explanation"
    if clean in _TEXT_CHUNK_ROLES:
        return "text_chunk"
    return "other"


def _message_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    return json.dumps(content, ensure_ascii=False, default=str)


def _otel_inputs(
    messages: Sequence[Mapping[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    input_messages: List[Dict[str, Any]] = []
    system_instructions: List[Dict[str, Any]] = []
    for msg in messages:
        if not isinstance(msg, Mapping):
            continue
        role = str(msg.get("role") or "user").strip() or "user"
        text = _message_text(msg.get("content") or "")
        if not text:
            continue
        part = {"type": "text", "content": text}
        if role == "system":
            system_instructions.append(part)
        elif role in {"user", "assistant", "tool"}:
            input_messages.append({"role": role, "parts": [part]})
        else:
            input_messages.append({"role": "user", "parts": [part]})
    return input_messages, system_instructions


def _fhir_references(
    patient_id: Optional[str],
    final_references: Sequence[Mapping[str, Any]],
    *,
    include_evidence: bool,
) -> List[Dict[str, str]]:
    refs: List[Dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    if patient_id:
        ref = f"Patient/{patient_id}"
        seen.add(("target", ref))
        refs.append({"role": "target", "reference": ref})
    if include_evidence:
        for item in final_references or ():
            if not isinstance(item, Mapping):
                continue
            res_uuid = str(item.get("resourceUuid") or item.get("uuid") or "").strip()
            if not res_uuid:
                continue
            res_type = str(item.get("resourceType") or "Observation").strip() or "Observation"
            ref = f"{res_type}/{res_uuid}"
            if ("input", ref) not in seen:
                seen.add(("input", ref))
                refs.append({"role": "input", "reference": ref})
    return refs


def normalize_content_mode(
    mode: Optional[str], *, default: str = DEFAULT_CONTENT_MODE
) -> str:
    """Normalize ``MEDLOG_CONTENT_MODE`` ('full' or 'redacted'); fail-safe to 'redacted' on unknown values."""
    if mode is None or not str(mode).strip():
        return default if default in _VALID_CONTENT_MODES else "redacted"
    cleaned = str(mode).strip().lower()
    if cleaned in _VALID_CONTENT_MODES:
        return cleaned
    logger.warning(
        "Unrecognized MEDLOG_CONTENT_MODE=%r; defaulting to 'redacted' for PHI safety.",
        mode,
    )
    return "redacted"


def _redact_text_digest(text: Optional[str], *, extra: str = "") -> str:
    raw = text or ""
    sha12 = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"[redacted:sha256:{sha12}:chars={len(raw)}{extra}]"


def _summarize_step(
    role: str, step: Mapping[str, Any], *, content_mode: str = DEFAULT_CONTENT_MODE
) -> str:
    compact = {k: v for k, v in step.items() if k != "role"}
    if not compact:
        return f"hub_step:{role}"
    if content_mode == "redacted":
        safe_meta: Dict[str, Any] = {}
        for key in sorted(compact.keys()):
            val = compact[key]
            if isinstance(val, bool) or isinstance(val, (int, float)):
                safe_meta[key] = val
            elif key in _SAFE_STEP_SCALAR_KEYS and isinstance(val, str):
                trimmed = val.strip()
                if _SAFE_IDENT_RE.match(trimmed):
                    safe_meta[key] = trimmed
            elif isinstance(val, (list, tuple)):
                safe_meta[f"{key}_count"] = len(val)
            elif isinstance(val, str):
                safe_meta[f"{key}_chars"] = len(val)
        raw_json = json.dumps(compact, sort_keys=True, ensure_ascii=False, default=str)
        safe_meta["sha256"] = hashlib.sha256(raw_json.encode("utf-8")).hexdigest()[:12]
        return f"hub_step:{role} {json.dumps(safe_meta, ensure_ascii=False)}"
    encoded = json.dumps(compact, ensure_ascii=False, default=str)
    if len(encoded) > 3500:
        encoded = encoded[:3500] + "..."
    return f"hub_step:{role} {encoded}"


@dataclass(frozen=True)
class TraceStep:
    """One pipeline stage recorded as part of a TurnTrace."""

    step_id: str
    index: int
    role: str
    artifact_type: str
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass
class TurnTrace:
    """Canonical per-turn trace representation shared across all trace sinks."""

    medlog_run_id: str
    start_event_id: str
    output_event_id: str
    traceparent: str
    started_at: str
    ended_at: str
    latency_ms: int
    level_id: Optional[str]
    question: str
    patient_id: Optional[str]
    caller_type: str
    caller_id: str
    user_id: Optional[str]
    session_id: Optional[str]
    lineage_run_id: Optional[str]
    correlation: Dict[str, str]
    models: Dict[str, Optional[str]]
    sampling: Dict[str, Any]
    hub_revision: str
    reference_date: Optional[str]
    input_messages: List[Dict[str, Any]]
    system_instructions: List[Dict[str, Any]]
    answer_text: str
    original_answer_text: Optional[str]
    in_depth_claims: List[str]
    answer_confidence: Dict[str, Any]
    indepth_confidence: Dict[str, Any]
    temporal_facts_summary: Optional[Dict[str, Any]]
    temporal_gate: Optional[Dict[str, Any]]
    indepth_temporal_gate: Optional[Dict[str, Any]]
    answer_validation: Optional[Dict[str, Any]]
    context_summary: Optional[Dict[str, Any]]
    final_references: List[Dict[str, Any]]
    raw_steps: List[Dict[str, Any]]
    artifact_steps: List[TraceStep]

    def to_legacy_jsonl_entry(self) -> Dict[str, Any]:
        """Serialize to the canonical ``trace.jsonl`` row format with ``medlog`` IDs."""
        return {
            "ts": self.ended_at,
            "level_id": self.level_id,
            "question": self.question[:2000],
            "correlation": dict(self.correlation),
            "medlog": {
                "run_id": self.medlog_run_id,
                "start_event_id": self.start_event_id,
                "output_event_id": self.output_event_id,
                "traceparent": self.traceparent,
            },
            "reference_date": self.reference_date,
            "models": dict(self.models),
            "sampling": dict(self.sampling),
            "hub_revision": self.hub_revision,
            "answer_text": self.answer_text,
            "in_depth_claims": list(self.in_depth_claims),
            "answer_confidence": dict(self.answer_confidence),
            "indepth_confidence": dict(self.indepth_confidence),
            "temporal_facts_summary": self.temporal_facts_summary,
            "temporal_gate": self.temporal_gate,
            "indepth_temporal_gate": self.indepth_temporal_gate,
            "original_answer_text": self.original_answer_text,
            "answer_validation": self.answer_validation,
            "context": self.context_summary,
            "final_references": list(self.final_references),
            "steps": list(self.raw_steps),
        }

    def _primary_model_id(self) -> str:
        for key in ("synthesizer", "orchestrator", "validator", "expert"):
            val = self.models.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        return str(self.level_id or "med-agent-hub")

    def _base_semantic_context(
        self,
        *,
        include_evidence_refs: bool = False,
    ) -> Dict[str, Any]:
        ctx: Dict[str, Any] = {}
        if self.user_id:
            ctx["user"] = {"id": self.user_id}
        if self.session_id:
            ctx["session"] = {"id": self.session_id}
        refs = _fhir_references(
            self.patient_id,
            self.final_references,
            include_evidence=include_evidence_refs,
        )
        fhir_obj: Dict[str, Any] = {
            "version": "4.0.1",
            "recorded": self.ended_at,
            "occurred_period": {"start": self.started_at, "end": self.ended_at},
        }
        if refs:
            fhir_obj["references"] = refs
        ctx["fhir"] = fhir_obj
        if self.lineage_run_id:
            ctx["lineage"] = {
                "run_id": self.lineage_run_id,
                "job": {
                    "namespace": "openclinai.med-agent-hub",
                    "name": str(self.level_id or "chat-profile"),
                },
            }
        return ctx

    def to_medlog_events(
        self, *, content_mode: str = DEFAULT_CONTENT_MODE
    ) -> List[Tuple[str, Dict[str, Any]]]:
        """Project this turn into ordered ``(endpoint_path, event_payload)`` pairs."""
        mode = normalize_content_mode(content_mode)
        redacted = mode == "redacted"
        sys_meta: Dict[str, Any] = {
            "hostname": socket.gethostname(),
            "app_name": "med-agent-hub",
            "proc_id": str(os.getpid()),
            "latency_ms": max(0, int(self.latency_ms)),
        }
        target_identity = (
            {"target_type": "patient", "target_id": str(self.patient_id)}
            if self.patient_id
            else {"target_type": "none"}
        )

        start_semantic = self._base_semantic_context(include_evidence_refs=False)
        if not redacted:
            if self.input_messages:
                start_semantic["input_messages"] = self.input_messages
            if self.system_instructions:
                start_semantic["system_instructions"] = self.system_instructions

        prompt_value = (
            _redact_text_digest(self.question)
            if redacted
            else (self.question[:2000] if self.question else "(empty)")
        )

        start_payload: Dict[str, Any] = {
            "event_id": self.start_event_id,
            "run_id": self.medlog_run_id,
            "timestamp": self.started_at,
            "medlog_version": MEDLOG_VERSION,
            "system_metadata": dict(sys_meta),
            "model_instance": {
                "model_id": self._primary_model_id(),
                "model_version": f"{self.level_id or 'custom'}@{self.hub_revision[:12]}",
            },
            "user_identity": {
                "caller_type": self.caller_type,
                "caller_id": self.caller_id,
            },
            "target_identity": target_identity,
            "inputs": {
                "prompt": prompt_value,
                "input_uri": f"urn:openclinai:hub-input:{self.medlog_run_id}",
            },
            "semantic_context": start_semantic,
        }
        events: List[Tuple[str, Dict[str, Any]]] = [
            ("/event/inference-start", start_payload)
        ]

        start_dt = datetime.fromisoformat(self.started_at.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(self.ended_at.replace("Z", "+00:00"))
        if end_dt < start_dt:
            end_dt = start_dt
        total_steps = max(1, len(self.artifact_steps))
        for pos, step in enumerate(self.artifact_steps, start=1):
            frac = pos / (total_steps + 1)
            step_ts = (
                (start_dt + timedelta(seconds=(end_dt - start_dt).total_seconds() * frac))
                .astimezone(timezone.utc)
                .isoformat()
                .replace("+00:00", "Z")
            )
            safe_role = _ROLE_NON_ALNUM_RE.sub("-", step.role).strip("-") or "step"
            art_semantic = self._base_semantic_context(include_evidence_refs=False)
            if step.role in {"context", "context_reselection"} and isinstance(
                self.context_summary, Mapping
            ):
                included = self.context_summary.get("included_ids") or []
                if isinstance(included, list) and included:
                    art_semantic["retrieval_documents"] = [
                        {"id": str(doc_id), "score": 1.0} for doc_id in included[:100]
                    ]
            if step.artifact_type == "tool_call":
                art_semantic["tool"] = {
                    "name": step.role,
                    "call_id": step.step_id,
                    "type": "clinical_tool",
                }
            art_payload: Dict[str, Any] = {
                "event_id": step.step_id,
                "run_id": self.medlog_run_id,
                "parent_event_id": self.start_event_id,
                "timestamp": step_ts,
                "medlog_version": MEDLOG_VERSION,
                "system_metadata": {
                    "hostname": sys_meta["hostname"],
                    "app_name": sys_meta["app_name"],
                    "proc_id": sys_meta["proc_id"],
                },
                "artifact": {
                    "artifact_type": step.artifact_type,
                    "artifact_uri": (
                        f"urn:openclinai:hub-artifact:{self.medlog_run_id}:{step.index}:{safe_role}"
                    ),
                    "mime_type": "application/json",
                    "description": _summarize_step(
                        step.role, step.raw, content_mode=mode
                    ),
                },
                "semantic_context": art_semantic,
            }
            events.append(("/event/internal-artifact", art_payload))

        out_semantic = self._base_semantic_context(include_evidence_refs=True)
        if not redacted:
            out_semantic["output_messages"] = [
                {
                    "role": "assistant",
                    "parts": [{"type": "text", "content": self.answer_text or "(empty)"}],
                    "finish_reason": "stop",
                }
            ]
        summary_value = (
            _redact_text_digest(
                self.answer_text, extra=f":refs={len(self.final_references)}"
            )
            if redacted
            else (self.answer_text or "")
        )
        out_payload: Dict[str, Any] = {
            "event_id": self.output_event_id,
            "run_id": self.medlog_run_id,
            "parent_event_id": self.start_event_id,
            "timestamp": self.ended_at,
            "medlog_version": MEDLOG_VERSION,
            "system_metadata": dict(sys_meta),
            "output": {
                "output_type": "text",
                "output_uri": f"urn:openclinai:hub-output:{self.medlog_run_id}",
                "summary": summary_value,
            },
            "semantic_context": out_semantic,
        }
        events.append(("/event/human-output", out_payload))
        return events


def build_turn_trace(
    *,
    level_id: Optional[str],
    messages: Sequence[Mapping[str, Any]],
    orchestrator: Optional[str],
    expert: Optional[str],
    synthesizer: Optional[str],
    validator: Optional[str],
    steps: Sequence[Mapping[str, Any]],
    answer_confidence: Mapping[str, Any],
    indepth_confidence: Mapping[str, Any],
    answer_text: str = "",
    in_depth_claims: Optional[Sequence[str]] = None,
    reference_date: Optional[str] = None,
    temporal_facts_summary: Optional[Dict[str, Any]] = None,
    temporal_gate: Optional[Dict[str, Any]] = None,
    original_answer_text: Optional[str] = None,
    answer_validation: Optional[Dict[str, Any]] = None,
    sampling: Optional[Mapping[str, Any]] = None,
    context_summary: Optional[Dict[str, Any]] = None,
    request_context: Optional[Mapping[str, Any]] = None,
    indepth_temporal_gate: Optional[Dict[str, Any]] = None,
    final_references: Optional[Sequence[Mapping[str, Any]]] = None,
    hub_revision: str = "unknown",
) -> TurnTrace:
    """Build a normalized ``TurnTrace`` from hub execution stage state."""
    ctx = request_context or {}
    ids_in = ctx.get("medlog_ids") if isinstance(ctx.get("medlog_ids"), Mapping) else {}
    tp, _, _ = parse_or_mint_traceparent(
        str(ids_in.get("traceparent") or ctx.get("traceparent") or "") or None
    )
    medlog_run_id = str(ids_in.get("run_id") or uuid.uuid4())
    start_event_id = str(ids_in.get("start_event_id") or uuid.uuid4())
    output_event_id = str(ids_in.get("output_event_id") or uuid.uuid4())

    now_iso = _utc_now_iso()
    ended_at = _normalize_iso(ctx.get("ended_at"), now_iso)
    started_at = _normalize_iso(ctx.get("started_at"), ended_at)
    if ended_at < started_at:
        ended_at = started_at

    raw_latency = ctx.get("latency_ms")
    if isinstance(raw_latency, (int, float)) and not isinstance(raw_latency, bool):
        latency_ms = max(0, int(round(raw_latency)))
    else:
        s_dt = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
        e_dt = datetime.fromisoformat(ended_at.replace("Z", "+00:00"))
        latency_ms = max(0, int(round((e_dt - s_dt).total_seconds() * 1000)))

    question = ""
    for msg in reversed(messages):
        if isinstance(msg, Mapping) and msg.get("role") == "user":
            question = _message_text(msg.get("content") or "")
            break

    correlation = {
        key: str(ctx.get(key))
        for key in ("session", "request_id", "message_id")
        if ctx.get(key) is not None and str(ctx.get(key)).strip()
    }
    raw_caller_type = str(ctx.get("caller_type") or "service").strip().lower()
    caller_type = raw_caller_type if raw_caller_type in _VALID_CALLER_TYPES else "service"
    caller_id = str(ctx.get("caller_id") or "med-agent-hub").strip() or "med-agent-hub"
    raw_user = ctx.get("user")
    user_id = str(raw_user).strip() if raw_user is not None and str(raw_user).strip() else None
    raw_session = ctx.get("session")
    session_id = (
        str(raw_session).strip()
        if raw_session is not None and str(raw_session).strip()
        else None
    )
    raw_lineage = ctx.get("lineage_run_id")
    lineage_run_id: Optional[str] = None
    if raw_lineage is not None and str(raw_lineage).strip():
        candidate = str(raw_lineage).strip()
        try:
            lineage_run_id = str(uuid.UUID(candidate))
        except ValueError:
            lineage_run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, candidate))
    raw_patient = ctx.get("patient")
    patient_id = (
        str(raw_patient).strip()
        if raw_patient is not None and str(raw_patient).strip()
        else None
    )

    input_messages, system_instructions = _otel_inputs(messages)
    raw_steps_list = [dict(s) for s in (steps or ()) if isinstance(s, Mapping)]

    clinical_steps = [
        s for s in raw_steps_list if str(s.get("role") or "") not in _BOOKKEEPING_ROLES
    ]
    if not clinical_steps and raw_steps_list:
        clinical_steps = list(raw_steps_list)

    if temporal_gate is not None and not any(
        str(s.get("role") or "") == "temporal_gate" for s in clinical_steps
    ):
        clinical_steps.append({"role": "temporal_gate", **dict(temporal_gate)})

    if (
        isinstance(original_answer_text, str)
        and original_answer_text.strip()
        and original_answer_text.strip() != (answer_text or "").strip()
        and not any(str(s.get("role") or "") == "pre_gate_draft" for s in clinical_steps)
    ):
        clinical_steps.append(
            {
                "role": "pre_gate_draft",
                "original_answer_text": original_answer_text,
                "shipped_answer_text": answer_text,
            }
        )

    artifact_steps = [
        TraceStep(
            step_id=str(uuid.uuid4()),
            index=idx,
            role=str(step.get("role") or "step"),
            artifact_type=_artifact_type_for_role(str(step.get("role") or "")),
            raw=dict(step),
        )
        for idx, step in enumerate(clinical_steps, start=1)
    ]

    return TurnTrace(
        medlog_run_id=medlog_run_id,
        start_event_id=start_event_id,
        output_event_id=output_event_id,
        traceparent=tp,
        started_at=started_at,
        ended_at=ended_at,
        latency_ms=latency_ms,
        level_id=level_id,
        question=question,
        patient_id=patient_id,
        caller_type=caller_type,
        caller_id=caller_id,
        user_id=user_id,
        session_id=session_id,
        lineage_run_id=lineage_run_id,
        correlation=correlation,
        models={
            "orchestrator": orchestrator,
            "expert": expert,
            "synthesizer": synthesizer,
            "validator": validator,
        },
        sampling=dict(sampling or {}),
        hub_revision=hub_revision,
        reference_date=reference_date,
        input_messages=input_messages,
        system_instructions=system_instructions,
        answer_text=answer_text,
        original_answer_text=original_answer_text,
        in_depth_claims=list(in_depth_claims or []),
        answer_confidence=dict(answer_confidence or {}),
        indepth_confidence=dict(indepth_confidence or {}),
        temporal_facts_summary=temporal_facts_summary,
        temporal_gate=temporal_gate,
        indepth_temporal_gate=indepth_temporal_gate,
        answer_validation=answer_validation,
        context_summary=context_summary,
        final_references=[dict(r) for r in (final_references or ()) if isinstance(r, Mapping)],
        raw_steps=raw_steps_list,
        artifact_steps=artifact_steps,
    )


class TraceSink(Protocol):
    """Protocol for pluggable TurnTrace persistence or telemetry sinks."""

    def emit(self, trace: TurnTrace) -> None: ...


class JsonlTraceSink:
    """Append canonical per-turn trace entries to ``<trace_dir>/trace.jsonl``."""

    def __init__(self, trace_dir: str) -> None:
        self.trace_dir = trace_dir

    def emit(self, trace: TurnTrace) -> None:
        os.makedirs(self.trace_dir, exist_ok=True)
        entry = trace.to_legacy_jsonl_entry()
        with open(os.path.join(self.trace_dir, "trace.jsonl"), "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, default=str) + "\n")


def build_clinician_feedback_events(
    *,
    medlog_run_id: str,
    output_event_id: str,
    rating: str,
    comment: Optional[str] = None,
    user_id: Optional[str] = None,
    caller_id: Optional[str] = None,
    session_id: Optional[str] = None,
    patient_id: Optional[str] = None,
    audit_log_id: Optional[str] = None,
    content_mode: str = DEFAULT_CONTENT_MODE,
    timestamp: Optional[str] = None,
) -> List[Tuple[str, Dict[str, Any]]]:
    """Build deterministic ``/event/user-feedback`` payloads for clinician thumbs and optional comment."""
    run_uuid = str(uuid.UUID(str(medlog_run_id).strip()))
    out_uuid = str(uuid.UUID(str(output_event_id).strip()))
    norm_rating = str(rating or "").strip().lower()
    if norm_rating in {"positive", "up"}:
        thumbs_val = "up"
    elif norm_rating in {"negative", "down"}:
        thumbs_val = "down"
    else:
        raise ValueError(f"Unsupported feedback rating {rating!r}; expected 'positive'|'negative' or 'up'|'down'.")

    mode = normalize_content_mode(content_mode)
    ts = _normalize_iso(timestamp, _utc_now_iso())
    sys_meta: Dict[str, Any] = {
        "hostname": socket.gethostname(),
        "app_name": str(caller_id or "med-agent-hub").strip() or "med-agent-hub",
        "proc_id": str(os.getpid()),
    }
    semantic_ctx: Dict[str, Any] = {
        "fhir": {
            "version": "4.0.1",
            "recorded": ts,
            **(
                {"references": [{"role": "target", "reference": f"Patient/{patient_id.strip()}"}]}
                if isinstance(patient_id, str) and patient_id.strip()
                else {}
            ),
        }
    }
    actor = (user_id or caller_id or "").strip()
    if actor:
        semantic_ctx["user"] = {"id": actor}
    if isinstance(session_id, str) and session_id.strip():
        semantic_ctx["session"] = {"id": session_id.strip()}

    audit_scope = (audit_log_id or "").strip()
    thumbs_event_id = str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"urn:openclinai:medlog-feedback:thumbs:{run_uuid}:{out_uuid}:{thumbs_val}:{audit_scope}",
        )
    )
    events: List[Tuple[str, Dict[str, Any]]] = [
        (
            "/event/user-feedback",
            {
                "event_id": thumbs_event_id,
                "run_id": run_uuid,
                "parent_event_id": out_uuid,
                "timestamp": ts,
                "medlog_version": MEDLOG_VERSION,
                "system_metadata": dict(sys_meta),
                "feedback": {"feedback_type": "thumbs", "value": thumbs_val},
                "semantic_context": dict(semantic_ctx),
            },
        )
    ]

    cleaned_comment = (comment or "").strip()
    if cleaned_comment:
        comment_sha = hashlib.sha256(cleaned_comment.encode("utf-8")).hexdigest()[:16]
        text_event_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"urn:openclinai:medlog-feedback:text:{run_uuid}:{out_uuid}:{comment_sha}:{audit_scope}",
            )
        )
        text_val = (
            _redact_text_digest(cleaned_comment)
            if mode == "redacted"
            else cleaned_comment[:2000]
        )
        events.append(
            (
                "/event/user-feedback",
                {
                    "event_id": text_event_id,
                    "run_id": run_uuid,
                    "parent_event_id": out_uuid,
                    "timestamp": ts,
                    "medlog_version": MEDLOG_VERSION,
                    "system_metadata": dict(sys_meta),
                    "feedback": {"feedback_type": "text", "text": text_val},
                    "semantic_context": dict(semantic_ctx),
                },
            )
        )
    return events


async def _post_medlog_events_async(
    endpoint: str,
    api_key: str,
    events: Sequence[Tuple[str, Dict[str, Any]]],
    *,
    timeout_s: float = 5.0,
    traceparent: Optional[str] = None,
) -> None:
    base = endpoint.rstrip("/")
    headers = {"X-API-Key": api_key, "Content-Type": "application/json"}
    if isinstance(traceparent, str) and traceparent.strip():
        headers["traceparent"] = traceparent.strip()
    async with httpx.AsyncClient(timeout=timeout_s) as client:
        for path, payload in events:
            url = f"{base}{path}"
            last_error: Optional[Exception] = None
            for attempt in range(2):
                try:
                    resp = await client.post(url, json=payload, headers=headers)
                    if resp.status_code in {200, 201}:
                        last_error = None
                        break
                    if resp.status_code == 400 and "duplicate_event" in resp.text:
                        last_error = None
                        break
                    if resp.status_code >= 500 and attempt == 0:
                        await asyncio.sleep(0.15)
                        continue
                    logger.warning(
                        "MedLog event rejected (%s -> HTTP %s): %s",
                        path,
                        resp.status_code,
                        resp.text[:300],
                    )
                    last_error = None
                    break
                except Exception as exc:  # pragma: no cover - defensive transport guard
                    last_error = exc
                    if attempt == 0:
                        await asyncio.sleep(0.15)
            if last_error is not None:
                logger.warning("MedLog event post failed (%s): %s", path, last_error)


def _post_medlog_events_sync(
    endpoint: str,
    api_key: str,
    events: Sequence[Tuple[str, Dict[str, Any]]],
    *,
    timeout_s: float = 5.0,
    traceparent: Optional[str] = None,
) -> None:
    try:
        asyncio.run(
            _post_medlog_events_async(
                endpoint,
                api_key,
                events,
                timeout_s=timeout_s,
                traceparent=traceparent,
            )
        )
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning("MedLog sync worker failed: %s", exc)


async def drain_pending_medlog_tasks(timeout: float = 10.0) -> None:
    """Wait for scheduled async MedLog HTTP tasks (used cleanly in tests and shutdown)."""
    tasks = list(_PENDING_TASKS)
    if tasks:
        await asyncio.wait(tasks, timeout=timeout)
    for thread in list(_PENDING_THREADS):
        thread.join(timeout=timeout)


class MedLogHttpSink:
    """Async HTTP emitter targeting ``MedLog-system`` ``/event/*`` endpoints.

    Strict no-op when ``MEDLOG_ENDPOINT`` or ``MEDLOG_API_KEY`` is unset.
    """

    def __init__(
        self,
        endpoint: Optional[str],
        api_key: Optional[str],
        *,
        content_mode: Optional[str] = None,
        timeout_s: float = 5.0,
    ) -> None:
        self.endpoint = (endpoint or "").strip().rstrip("/")
        self.api_key = (api_key or "").strip()
        self.content_mode = normalize_content_mode(
            content_mode, default=DEFAULT_CONTENT_MODE
        )
        self.timeout_s = timeout_s

    @classmethod
    def from_env(cls) -> "MedLogHttpSink":
        return cls(
            os.getenv("MEDLOG_ENDPOINT"),
            os.getenv("MEDLOG_API_KEY"),
            content_mode=os.getenv("MEDLOG_CONTENT_MODE"),
        )

    @property
    def enabled(self) -> bool:
        return bool(self.endpoint and self.api_key)

    def emit_events(
        self,
        events: Sequence[Tuple[str, Dict[str, Any]]],
        *,
        traceparent: Optional[str] = None,
    ) -> None:
        if not self.enabled or not events:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is not None and loop.is_running():
            task = loop.create_task(
                _post_medlog_events_async(
                    self.endpoint,
                    self.api_key,
                    events,
                    timeout_s=self.timeout_s,
                    traceparent=traceparent,
                )
            )
            _PENDING_TASKS.add(task)
            task.add_done_callback(_PENDING_TASKS.discard)
            return
        holder: Dict[str, threading.Thread] = {}

        def _cleanup_and_run() -> None:
            try:
                _post_medlog_events_sync(
                    self.endpoint,
                    self.api_key,
                    events,
                    timeout_s=self.timeout_s,
                    traceparent=traceparent,
                )
            finally:
                t = holder.get("t")
                if t is not None:
                    _PENDING_THREADS.discard(t)

        thread = threading.Thread(target=_cleanup_and_run, daemon=True)
        holder["t"] = thread
        _PENDING_THREADS.add(thread)
        thread.start()

    def emit(self, trace: TurnTrace) -> None:
        if not self.enabled:
            return
        events = trace.to_medlog_events(content_mode=self.content_mode)
        self.emit_events(events, traceparent=trace.traceparent)
