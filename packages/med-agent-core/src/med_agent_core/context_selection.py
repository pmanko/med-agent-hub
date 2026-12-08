"""Pure-stdlib context ranking, history fitting, and KV-prefix partitioning."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

CHART_MARKER = "Patient records (most recent first):"
TURN_RECORDS_HEADER = (
    "Question-specific records for this turn (same [N] numbering as the patient chart above):\n"
)
RECENT_CLINICAL_CORE_LIMIT = 32

_DATE_PREFIX = re.compile(r"^\((\d{4}-\d{2}-\d{2})\)\s*")
_PREFIX_CHART_LINE_RE = re.compile(r"^\[(\d+)\]\s*(.*)$")
_NON_PATIENT_RECORD_RE = re.compile(
    r"^(?:KnowledgeReference\b|Drug reference\b|Safety finding\b|Active drug order:)",
    re.IGNORECASE,
)
_INVARIANT_PATIENT_RECORD_RE = re.compile(
    r"^(?:Allergy|AllergyIntolerance)\s*:",
    re.IGNORECASE,
)
_SUPPLEMENTAL_RESOURCE_TYPES = frozenset(
    {
        "knowledgereference",
        "drugreference",
        "drug_reference",
        "safety_finding",
        "drug_class_note",
    }
)
_SUPPLEMENTAL_SOURCES = frozenset({"knowledge-base", "drug-safety", "ddi-service"})
_QUERY_TOKEN = re.compile(r"[A-Za-z0-9]+(?:[-_.:/][A-Za-z0-9]+)*")
_QUOTED = re.compile(r'["“]([^"”]+)["”]')
_CITATION_TOKEN = re.compile(r"(?<!\w)\[\d+\](?!\w)")
_ISO_DATE_TOKEN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TIME_WINDOW_TOKEN = re.compile(
    r"^\d+(?:\.\d+)?(?:[-_:/]?(?:d|day|days|w|wk|wks|week|weeks|"
    r"mo|mos|month|months|y|yr|yrs|year|years))$",
    re.IGNORECASE,
)
_EXPLICIT_ID = re.compile(
    r"\b(?:code|id|identifier|uuid|concept\s+id|record\s+id|"
    r"order\s+(?:id|number))\s*[:#]?\s*"
    r"([A-Za-z0-9]+(?:[-_.:/][A-Za-z0-9]+)*)\b",
    re.IGNORECASE,
)
_COMMON_QUERY_TERMS = frozenset(
    """
    a about all also am an and any are as at be been before by can chart code codes
    could current currently did do does find for from give has have how i in is it
    day days latest last list me mo month months mos most of on or over past patient please
    record records s show summarize summary that the their them this to was week weeks
    were what when where which who why with wk wks would year years yr yrs
    """.split()
)
_CLINICAL_TERM_ALIASES = {
    "allergies": "allergy",
    "allergic": "allergy",
    "appointment": "encounter",
    "appointments": "encounter",
    "art": "antiretroviral",
    "birth": "age",
    "born": "age",
    "diagnoses": "diagnosis",
    "conditions": "diagnosis",
    "condition": "diagnosis",
    "drug": "medication",
    "drugs": "medication",
    "drugorder": "medication",
    "dob": "age",
    "encounters": "encounter",
    "guideline": "guidance",
    "guidelines": "guidance",
    "immunizations": "immunization",
    "laboratory": "lab",
    "labs": "lab",
    "medications": "medication",
    "medicines": "medication",
    "medicine": "medication",
    "orders": "order",
    "ordered": "order",
    "old": "age",
    "prescription": "medication",
    "prescriptions": "medication",
    "problems": "diagnosis",
    "recommend": "guidance",
    "recommendation": "guidance",
    "recommendations": "guidance",
    "recommended": "guidance",
    "regimen": "medication",
    "regimens": "medication",
    "results": "result",
    "tests": "test",
    "therapies": "therapy",
    "tuberculosis": "tb",
    "vaccination": "immunization",
    "vaccinations": "immunization",
    "vaccine": "immunization",
    "vaccines": "immunization",
    "visits": "encounter",
    "visit": "encounter",
    "weights": "weight",
}


def strip_citation_tokens(text: str) -> str:
    """Remove inline numeric citation tokens such as ``[12]`` from prior assistant text."""
    cleaned = _CITATION_TOKEN.sub("", str(text or ""))
    return re.sub(r"[ \t]{2,}", " ", cleaned).strip()


def is_mandatory_record(rec: Mapping[str, Any]) -> bool:
    """Return True if the record is safety-mandatory (allergies, slice mandatory, explicit flag)."""
    meta = rec.get("metadata") if isinstance(rec.get("metadata"), Mapping) else {}
    if bool(rec.get("mandatory")) or bool(meta.get("mandatory_context")):
        return True
    if str(rec.get("slice_tier") or rec.get("tier") or "").strip().lower() == "mandatory":
        return True
    rtype = str(rec.get("resourceType") or "")
    normalized_type = re.sub(r"[^a-z]", "", rtype.lower())
    if normalized_type in {"allergyintolerance", "allergy"}:
        return True
    body = _DATE_PREFIX.sub("", str(rec.get("text") or "")).lstrip().lower()
    return body.startswith("allergy:")


def is_supplemental_record(rec: Mapping[str, Any]) -> bool:
    """Return True if the record is turn-specific reference knowledge rather than a patient record."""
    rtype = str(rec.get("resourceType") or "").strip().lower()
    if rtype in _SUPPLEMENTAL_RESOURCE_TYPES:
        return True
    source = str(rec.get("source") or "").strip().lower()
    if source in _SUPPLEMENTAL_SOURCES:
        return True
    meta = rec.get("metadata") if isinstance(rec.get("metadata"), Mapping) else {}
    if meta.get("group") == "reference" or rec.get("group") == "reference":
        return True
    body = _DATE_PREFIX.sub("", str(rec.get("text") or "")).lstrip()
    return bool(_NON_PATIENT_RECORD_RE.match(body))


def _msg_text(msg: Mapping[str, Any]) -> str:
    content = msg.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, Sequence) and not isinstance(content, (bytes, bytearray)):
        parts: List[str] = []
        for item in content:
            if isinstance(item, Mapping):
                parts.append(str(item.get("text") or ""))
        return "\n".join(parts)
    return str(content or "")


def selection_query_text(messages: Sequence[Mapping[str, Any]]) -> str:
    """Combine latest user question with stripped prior assistant text for anaphoric context matching."""
    latest = ""
    for msg in reversed(messages):
        if str(msg.get("role") or "").lower() == "user":
            text = _msg_text(msg).strip()
            if text:
                latest = text
                break
    prior_assistant = ""
    for msg in reversed(messages):
        if str(msg.get("role") or "").lower() == "assistant":
            text = strip_citation_tokens(_msg_text(msg))
            if text:
                prior_assistant = text
                break
    if not prior_assistant:
        return latest
    return f"{latest}\n{prior_assistant[:600]}".strip()


def _coalesce_consecutive_user_messages(messages: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for msg in messages:
        role = str(msg.get("role") or "").lower()
        content = _msg_text(msg)
        if out and role == "user" and out[-1].get("role") == "user":
            prev = str(out[-1].get("content") or "").rstrip()
            nxt = content.strip()
            out[-1] = {
                **out[-1],
                "content": f"{prev}\n\n{nxt}" if (prev and nxt) else (prev or nxt),
            }
        else:
            out.append({"role": role or "user", "content": content})
    return out


def strip_prior_assistant_citations_and_coalesce(
    messages: Sequence[Mapping[str, Any]],
) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Separate caller system messages, strip ``[N]`` from prior assistant turns, coalesce user turns."""
    caller_system_parts: List[str] = []
    turns: List[Dict[str, Any]] = []
    for msg in messages:
        role = str(msg.get("role") or "").lower()
        text = _msg_text(msg)
        if role == "system":
            stripped = text.strip()
            if stripped and stripped not in caller_system_parts:
                caller_system_parts.append(stripped)
            continue
        turns.append({"role": role or "user", "content": text})

    current_user_idx = next(
        (idx for idx in range(len(turns) - 1, -1, -1) if turns[idx]["role"] == "user"),
        None,
    )
    if current_user_idx is not None:
        for idx, msg in enumerate(turns):
            if idx >= current_user_idx or msg["role"] != "assistant":
                continue
            msg["content"] = strip_citation_tokens(str(msg.get("content") or ""))

    return caller_system_parts, _coalesce_consecutive_user_messages(turns)


def drop_oldest_completed_turns(
    turns: Sequence[Mapping[str, Any]], drop_count: int
) -> List[Dict[str, Any]]:
    """Drop up to ``drop_count`` oldest completed turns while protecting the latest completed turn."""
    if drop_count <= 0:
        return [dict(m) for m in turns]
    normalized = [dict(m) for m in turns]
    current_user = next(
        (idx for idx in range(len(normalized) - 1, -1, -1) if normalized[idx].get("role") == "user"),
        None,
    )
    completed: List[Tuple[int, ...]] = []
    active: List[int] = []
    for idx, msg in enumerate(normalized):
        if current_user is not None and idx >= current_user:
            break
        role = msg.get("role")
        if role == "user":
            if active and any(normalized[item].get("role") == "assistant" for item in active):
                completed.append(tuple(active))
            active = [idx]
        elif active:
            active.append(idx)
    if active and any(normalized[item].get("role") == "assistant" for item in active):
        completed.append(tuple(active))

    droppable = completed[:-1]
    removed: set[int] = set()
    for indices in droppable[:drop_count]:
        removed.update(indices)
    kept = [msg for idx, msg in enumerate(normalized) if idx not in removed]
    return _coalesce_consecutive_user_messages(kept)


def _is_numeric_like(token: str) -> bool:
    return bool(token) and re.sub(r"[-_.:/]", "", token).isdigit()


def _is_time_window_token(token: str) -> bool:
    return bool(_TIME_WINDOW_TOKEN.fullmatch(token))


def _normalized_terms(text: str) -> set[str]:
    return {
        _CLINICAL_TERM_ALIASES.get(token, token)
        for token in (item.lower() for item in _QUERY_TOKEN.findall(text or ""))
        if token not in _COMMON_QUERY_TERMS
        and not _is_numeric_like(token)
        and not _is_time_window_token(token)
    }


def _acronym_terms(text: str) -> set[str]:
    return {
        token.lower()
        for token in _QUERY_TOKEN.findall(text or "")
        if len(token) >= 2
        and not _is_time_window_token(token)
        and any(character.isalpha() for character in token)
        and token.upper() == token
    }


def _query_features(question: str) -> Tuple[set[str], set[str]]:
    tokens = _normalized_terms(question) | _acronym_terms(question)
    exact = {
        token.lower()
        for token in _QUERY_TOKEN.findall(question or "")
        if any(separator in token for separator in ("-", "_", ":", "/"))
        and not _is_time_window_token(token)
        and (any(character.isalpha() for character in token) or _ISO_DATE_TOKEN.fullmatch(token))
    }
    exact.update(match.group(0).lower().strip() for match in _EXPLICIT_ID.finditer(question or ""))
    exact.update(phrase.lower().strip() for phrase in _QUOTED.findall(question or ""))
    return tokens, {item for item in exact if item}


def _is_active_condition(rec: Mapping[str, Any]) -> bool:
    rtype = str(rec.get("resourceType") or "").lower()
    normalized_type = re.sub(r"[^a-z]", "", rtype)
    body = _DATE_PREFIX.sub("", str(rec.get("text") or "")).strip().lower()
    is_condition = normalized_type == "condition" or body.startswith("condition:")
    return is_condition and "status: active" in body


def _source_priority(rec: Mapping[str, Any]) -> int:
    if rec.get("source_priority") is not None:
        return int(rec["source_priority"])
    if is_supplemental_record(rec):
        source = str(rec.get("source") or "").strip().lower()
        return 100 if source in {"drug-safety", "ddi-service"} else 10
    return 50


def _stable_id(rec: Mapping[str, Any], idx: int) -> str:
    if rec.get("stable_id"):
        return str(rec["stable_id"])
    if rec.get("sourceId"):
        return str(rec["sourceId"])
    rtype = str(rec.get("resourceType") or "Record")
    ruuid = str(rec.get("resourceUuid") or idx)
    return f"{rtype}:{ruuid}"


def rank_records_for_question(
    records: Sequence[Mapping[str, Any]],
    question: str,
    *,
    recent_core_limit: int = RECENT_CLINICAL_CORE_LIMIT,
) -> List[Tuple[int, Dict[str, Any], str]]:
    """Rank records into deterministic relevance tiers matching the hub context selector."""
    if recent_core_limit < 0:
        raise ValueError("recent_core_limit cannot be negative")
    query_tokens, exact_terms = _query_features(question)

    items: List[Tuple[int, Dict[str, Any]]] = [
        (idx, dict(rec)) for idx, rec in enumerate(records, 1)
    ]

    def features(rec: Mapping[str, Any]) -> Tuple[int, int]:
        meta = rec.get("metadata") if isinstance(rec.get("metadata"), Mapping) else {}
        title = str(rec.get("title") or meta.get("title") or "")
        rtype = str(rec.get("resourceType") or "")
        text = f"{rtype} {title} {rec.get('text') or ''}"
        ordered_record_tokens = [token.lower() for token in _QUERY_TOKEN.findall(text)]
        record_tokens = _normalized_terms(text) | _acronym_terms(text)

        def exact_match(term: str) -> bool:
            term_tokens = [token.lower() for token in _QUERY_TOKEN.findall(term)]
            if not term_tokens:
                return False
            width = len(term_tokens)
            return any(
                ordered_record_tokens[pos : pos + width] == term_tokens
                for pos in range(len(ordered_record_tokens) - width + 1)
            )

        exact = int(any(exact_match(term) for term in exact_terms))
        overlap = len(query_tokens & record_tokens)
        return exact, overlap

    def recency(rec: Mapping[str, Any]) -> int:
        raw_date = str(rec.get("clinicalDate") or rec.get("date") or "").replace("-", "")
        try:
            return int(raw_date)
        except ValueError:
            return 0

    def rank_key(pair: Tuple[int, Dict[str, Any]]) -> Tuple[int, int, int, str]:
        idx, rec = pair
        return (-features(rec)[1], -recency(rec), -_source_priority(rec), _stable_id(rec, idx))

    mandatory_items = [(idx, rec, "mandatory") for idx, rec in items if is_mandatory_record(rec)]
    mandatory_pos = {idx for idx, _rec, _reason in mandatory_items}
    remaining = [(idx, rec) for idx, rec in items if idx not in mandatory_pos]

    exact_items = [(idx, rec) for idx, rec in remaining if features(rec)[0]]
    exact_pos = {idx for idx, _rec in exact_items}
    rest = [(idx, rec) for idx, rec in remaining if idx not in exact_pos]

    relevant_items = [(idx, rec) for idx, rec in rest if features(rec)[1] > 0]
    relevant_pos = {idx for idx, _rec in relevant_items}
    rest = [(idx, rec) for idx, rec in rest if idx not in relevant_pos]

    qs_ranked = sorted(
        ((idx, rec) for idx, rec in rest if rec.get("querystore_rank") is not None),
        key=lambda pair: int(pair[1].get("querystore_rank") or 0),
    )
    qs_pos = {idx for idx, _rec in qs_ranked}
    rest = [(idx, rec) for idx, rec in rest if idx not in qs_pos]

    slice_selected = [
        (idx, rec) for idx, rec in rest if str(rec.get("slice_tier") or "").strip()
    ]
    slice_pos = {idx for idx, _rec in slice_selected}
    rest = [(idx, rec) for idx, rec in rest if idx not in slice_pos]

    slice_active = any(str(rec.get("slice_tier") or "").strip() for _idx, rec in items)
    recent_candidates = (
        []
        if slice_active
        else [
            (idx, rec)
            for idx, rec in rest
            if (rec.get("date") or rec.get("clinicalDate"))
            and str(rec.get("resourceType") or "").lower() != "knowledgereference"
        ]
    )
    recent_candidates.sort(
        key=lambda pair: (
            -int(_is_active_condition(pair[1])),
            -recency(pair[1]),
            -_source_priority(pair[1]),
            _stable_id(pair[1], pair[0]),
        )
    )
    recent_items = recent_candidates[:recent_core_limit]
    recent_pos = {idx for idx, _rec in recent_items}
    rest = [(idx, rec) for idx, rec in rest if idx not in recent_pos]

    chart_kb_items: List[Tuple[int, Dict[str, Any]]] = []
    for idx, rec in rest:
        meta = rec.get("metadata") if isinstance(rec.get("metadata"), Mapping) else {}
        if str(rec.get("resourceType") or "") == "KnowledgeReference" and bool(
            meta.get("chart_kb_match")
        ):
            chart_kb_items.append((idx, rec))
    chart_kb_pos = {idx for idx, _rec in chart_kb_items}
    zero_rel_items = [(idx, rec) for idx, rec in rest if idx not in chart_kb_pos]

    exact_items.sort(key=rank_key)
    relevant_items.sort(key=rank_key)
    slice_selected.sort(key=rank_key)

    return (
        mandatory_items
        + [(idx, rec, "exact_match") for idx, rec in exact_items]
        + [(idx, rec, "meaningful_overlap") for idx, rec in relevant_items]
        + [(idx, rec, "querystore_ranked") for idx, rec in qs_ranked]
        + [(idx, rec, f"slice_{rec.get('slice_tier')}") for idx, rec in slice_selected]
        + [
            (idx, rec, "active_condition" if _is_active_condition(rec) else "recent_core")
            for idx, rec in recent_items
        ]
        + [(idx, rec, "chart_kb_guideline") for idx, rec in chart_kb_items]
        + [(idx, rec, "zero_relevance") for idx, rec in zero_rel_items]
    )


def split_chart_for_prefix(
    chart: str,
    *,
    patient_complete: Optional[bool] = None,
    has_prefix_context: bool = True,
) -> Tuple[str, str]:
    """Partition rendered chart lines into ``(patient_invariant_prefix_chart, turn_specific_chart)``."""
    if not has_prefix_context or not chart:
        return chart, ""
    preamble_lines: List[str] = []
    entries: List[Tuple[int, str, bool, bool]] = []
    current_index: Optional[int] = None
    current_lines: List[str] = []
    current_supp = False
    current_inv = False

    def flush() -> None:
        if current_index is not None and current_lines:
            entries.append((current_index, "\n".join(current_lines), current_supp, current_inv))

    for raw_line in chart.splitlines():
        match = _PREFIX_CHART_LINE_RE.match(raw_line.strip())
        if match:
            flush()
            current_index = int(match.group(1))
            current_lines = [raw_line]
            body = _DATE_PREFIX.sub("", match.group(2)).lstrip()
            current_supp = bool(_NON_PATIENT_RECORD_RE.match(body))
            current_inv = (not current_supp) and bool(_INVARIANT_PATIENT_RECORD_RE.match(body))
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

    resolved_complete = (
        bool(patient_complete) if patient_complete is not None else is_contiguous_from_one
    )
    needs_patient_split = (not resolved_complete) and (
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


def requester_line(context: Optional[Mapping[str, Any]]) -> str:
    """One line naming who is asking from captured OpenMRS session account context."""
    account = (context or {}).get("account_context")
    if not isinstance(account, Mapping) or account.get("source") != "openmrs_session":
        return ""
    roles = [
        str(role).strip() for role in (account.get("assigned_roles") or ()) if str(role).strip()
    ]
    location = account.get("session_location")
    place = str(location.get("name") or "").strip() if isinstance(location, Mapping) else ""
    if not roles and not place:
        return ""
    return "Requester: " + (", ".join(roles) or "unknown role") + (f" at {place}" if place else "")


__all__ = [
    "CHART_MARKER",
    "RECENT_CLINICAL_CORE_LIMIT",
    "TURN_RECORDS_HEADER",
    "drop_oldest_completed_turns",
    "is_mandatory_record",
    "is_supplemental_record",
    "rank_records_for_question",
    "requester_line",
    "selection_query_text",
    "split_chart_for_prefix",
    "strip_citation_tokens",
    "strip_prior_assistant_citations_and_coalesce",
]
