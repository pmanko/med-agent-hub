"""Provider-neutral evidence sources and deterministic context selection."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from collections import Counter, OrderedDict
from dataclasses import dataclass, field
from typing import (
    Any,
    Awaitable,
    Callable,
    ClassVar,
    Iterable,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
)

import httpx

from . import kb, model_provisioner, terminology, tokenizers_registry
from .chart_serializer import render_chart
from .config import llm_config, querystore_config, shr_config
from .levels_loader import resolve_backend_model
from .patient_ledger_cache import PatientLedgerCache, default_patient_ledger_cache
from .querystore_client import (
    ContextSliceFetch,
    InconsistentSnapshotError,
    QueryStoreClient,
)
from .ranked_candidates import resolve_ranked_hits_with_retry
from .shr_client import ShrFhirClient

from med_agent_core.context_selection import CHART_MARKER
_CHART_LINE = re.compile(r"^\[(\d+)]\s*(.*)$")
_DATE_PREFIX = re.compile(r"^\((\d{4}-\d{2}-\d{2})\)\s*")
_NON_PATIENT_TEXT_RE = re.compile(
    r"^(?:KnowledgeReference\b|Drug reference\b|Safety finding\b|Active drug order:)",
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
_SUPPLEMENTAL_SOURCES = frozenset({"knowledge-base", "drug-safety"})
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
# A small chart remains whole; larger charts keep this bounded clinical baseline.
_RECENT_CLINICAL_CORE_LIMIT = 32
_CONTEXT_FIT_BACKOFF_RATIO = 0.95
_MAX_CONTEXT_FIT_ATTEMPTS = 3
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


def _is_mandatory_safety_record(
    resource_type: str, text: str, metadata: Mapping[str, Any]
) -> bool:
    if bool(metadata.get("mandatory_context")):
        return True
    normalized_type = re.sub(r"[^a-z]", "", resource_type.lower())
    if normalized_type == "allergyintolerance":
        return True
    body = _DATE_PREFIX.sub("", text).lstrip()
    return body.lower().startswith("allergy:")


def _is_supplemental_record(record: "EvidenceRecord") -> bool:
    if record.resource_type.lower() in _SUPPLEMENTAL_RESOURCE_TYPES:
        return True
    if record.source.lower() in _SUPPLEMENTAL_SOURCES:
        return True
    if record.metadata.get("group") == "reference":
        return True
    body = _DATE_PREFIX.sub("", record.text).lstrip()
    return bool(_NON_PATIENT_TEXT_RE.match(body))


class _RenderedChartText(str):
    """Rendered chart string carrying whether all patient records were retained."""

    patient_complete: Optional[bool] = None


def _tag_chart_text(text: str, patient_complete: bool) -> str:
    if not text:
        return text
    tagged = _RenderedChartText(text)
    tagged.patient_complete = patient_complete
    return tagged


class ContextSourceError(RuntimeError):
    def __init__(self, code: str, message: str, *, source: str) -> None:
        self.code = code
        self.source = source
        super().__init__(message)


class InsufficientContextError(ContextSourceError):
    def __init__(self, message: str, *, required_ids: Sequence[str]) -> None:
        self.required_ids = tuple(required_ids)
        super().__init__("insufficient_context", message, source="selector")


@dataclass(frozen=True)
class ContextRequest:
    messages: Sequence[Mapping[str, Any]]
    patient: Optional[str] = None
    source: Optional[str] = None
    sources: Tuple[str, ...] = ()
    supplemental_sources: Tuple[str, ...] = ()
    question: str = ""
    chart_codes: Tuple[str, ...] = ()
    chart_terms: Tuple[str, ...] = ()
    cql_plan_definition: Optional[str] = None


@dataclass(frozen=True)
class EvidenceRecord:
    stable_id: str
    source: str
    source_priority: int
    resource_type: str
    resource_uuid: Optional[str]
    date: Optional[str]
    text: str
    mandatory: bool = False
    # clinical_date/date_kind mirror querystore's clinicalDate/dateKind: the temporally safe event
    # date (absent when the record has none) and what `date` itself means. None for sources that
    # never populate them (inline charts, static knowledge) rather than a guessed value.
    clinical_date: Optional[str] = None
    date_kind: Optional[str] = None
    # 1-based position among this turn's querystore ranked-search candidates that resolved against
    # the trusted full ledger (server.ranked_candidates); None for every other record, including a
    # querystore record that simply wasn't ranked for this particular question.
    querystore_rank: Optional[int] = None
    # The shared context-slice selection tier (querystore ADR Decision 17:
    # mandatory | exact | recency_anchor | typed | similarity | panel) for querystore-sourced records
    # this turn; None for other sources and when the slice was unavailable. A slice-selected
    # record is never zero-relevance; slice-mandatory records are mandatory.
    slice_tier: Optional[str] = None
    metadata: Mapping[str, Any] = field(default_factory=dict, compare=False)
    raw: Mapping[str, Any] = field(default_factory=dict, compare=False)

    def mapping(self, index: int) -> dict[str, Any]:
        title = str(self.metadata.get("title") or "").strip()
        if not title:
            title = self.text.splitlines()[0][:120]
        mapping = {
            "index": index,
            "sourceId": self.stable_id,
            "source": self.source,
            "resourceType": self.resource_type,
            "resourceUuid": self.resource_uuid,
            "date": self.date,
            "clinicalDate": self.clinical_date,
            "dateKind": self.date_kind,
            "text": self.text,
            "title": title,
        }
        provenance = {
            key: self.metadata.get(key)
            for key in ("authority", "section", "strength", "url", "version", "license")
            if self.metadata.get(key)
        }
        if provenance:
            mapping["provenance"] = provenance
        if (
            self.resource_type
            in {"KnowledgeReference", "drug_reference", "safety_finding", "drug_class_note"}
            or self.metadata.get("group") == "reference"
        ):
            mapping["group"] = "reference"
        if self.metadata.get("memberUuids"):
            mapping["memberUuids"] = list(self.metadata["memberUuids"])
        if self.metadata.get("sensitivity"):
            mapping["sensitivity"] = self.metadata["sensitivity"]
        return mapping


def _render_records(
    records: Sequence[EvidenceRecord], indices: Optional[Sequence[int]] = None
) -> str:
    if not records:
        return ""
    record_indices = indices or range(1, len(records) + 1)

    def rendered_text(record: EvidenceRecord) -> str:
        if record.resource_type == "KnowledgeReference":
            return f"KnowledgeReference (source: {record.source}): {record.text}"
        return record.text

    return (
        "\n".join(
            f"[{index}] {rendered_text(record)}"
            for index, record in zip(record_indices, records)
        )
        + "\n"
    )


@dataclass(frozen=True)
class EvidenceLedger:
    records: Tuple[EvidenceRecord, ...]
    original_text: str = field(default="", compare=False)
    preamble: str = field(default="", compare=False)
    source_metadata: Mapping[str, Mapping[str, Any]] = field(
        default_factory=dict, compare=False
    )

    @property
    def source_names(self) -> Tuple[str, ...]:
        return tuple(dict.fromkeys(record.source for record in self.records))

    def render(self) -> str:
        return (
            self.original_text
            if self.original_text
            else self.preamble + _render_records(self.records)
        )

    def mappings(self) -> list[dict[str, Any]]:
        return [record.mapping(index) for index, record in enumerate(self.records, 1)]

    def raw_records(self) -> list[dict[str, Any]]:
        return [dict(record.raw) for record in self.records if record.raw]


class ContextSource(Protocol):
    name: str
    priority: int
    supports_patient: bool

    async def fetch(self, request: ContextRequest) -> EvidenceLedger:
        ...


class TokenCounter(Protocol):
    async def count(self, model: str, text: str) -> int:
        ...


class ChatTokenCounter(TokenCounter, Protocol):
    async def count_chat(self, model: str, payload: Mapping[str, Any]) -> int:
        ...


@dataclass(frozen=True)
class ContextBudget:
    context_window: int
    reserved_output_tokens: int

    @property
    def input_limit(self) -> int:
        return self.context_window - self.reserved_output_tokens


@dataclass(frozen=True)
class ExcludedRecord:
    stable_id: str
    reason: str


@dataclass(frozen=True)
class IncludedRecord:
    stable_id: str
    reason: str


@dataclass(frozen=True)
class ContextView:
    records: Tuple[EvidenceRecord, ...]
    record_indices: Tuple[int, ...]
    mode: str
    included: Tuple[IncludedRecord, ...]
    excluded: Tuple[ExcludedRecord, ...]
    input_tokens: int
    input_limit: int
    original_text: str = field(default="", compare=False)
    preamble: str = field(default="", compare=False)
    patient_complete: bool = field(default=True, compare=False)

    @property
    def included_ids(self) -> Tuple[str, ...]:
        return tuple(item.stable_id for item in self.included)

    def render(self) -> str:
        if self.mode == "full" and self.original_text:
            return _tag_chart_text(self.original_text, self.patient_complete)
        return _tag_chart_text(
            self.preamble + _render_records(self.records, self.record_indices),
            self.patient_complete,
        )

    def mappings(self) -> list[dict[str, Any]]:
        return [
            record.mapping(index)
            for index, record in zip(self.record_indices, self.records)
        ]


class ContextSelector(Protocol):
    async def __call__(
        self,
        ledger: EvidenceLedger,
        *,
        question: str,
        model: str,
        budget: ContextBudget,
        counter: TokenCounter,
        fixed_text: str = "",
        input_measure: Optional[Callable[[str], Awaitable[int]]] = None,
    ) -> ContextView:
        ...


@dataclass(frozen=True)
class HistoryView:
    messages: Tuple[Mapping[str, Any], ...]
    dropped_turns: Tuple[str, ...]
    stripped_citation_tokens: int
    fixed_input_tokens: Optional[int]


class InlineChartSource:
    name = "inline"
    priority = 10
    supports_patient = False

    async def fetch(self, request: ContextRequest) -> EvidenceLedger:
        chart = _inline_chart(request.messages)
        if not chart:
            raise ContextSourceError(
                "context_source_unavailable",
                "No inline chart was supplied in the request messages.",
                source=self.name,
            )
        records: list[EvidenceRecord] = []
        preamble_lines: list[str] = []
        carried_date: Optional[str] = None
        saw_record = False
        for line in chart.splitlines():
            match = _CHART_LINE.match(line.strip())
            if not match:
                if not saw_record:
                    preamble_lines.append(line)
                continue
            saw_record = True
            original_index, text = match.groups()
            date_match = _DATE_PREFIX.match(text)
            if date_match:
                carried_date = date_match.group(1)
            records.append(
                EvidenceRecord(
                    stable_id=f"inline:{original_index}",
                    source=self.name,
                    source_priority=self.priority,
                    resource_type="ChartRecord",
                    resource_uuid=None,
                    date=carried_date,
                    text=text,
                    mandatory=_is_mandatory_safety_record("ChartRecord", text, {}),
                )
            )
        if not records:
            records.append(
                EvidenceRecord(
                    stable_id="inline:1",
                    source=self.name,
                    source_priority=self.priority,
                    resource_type="ChartRecord",
                    resource_uuid=None,
                    date=None,
                    text=chart.strip(),
                )
            )
            preamble_lines = []
        normalized = chart if chart.endswith("\n") else chart + "\n"
        preamble = "\n".join(preamble_lines)
        if preamble:
            preamble += "\n"
        return EvidenceLedger(
            tuple(records), original_text=normalized, preamble=preamble
        )


class StaticKnowledgeSource:
    """Optional adapter over the hub's provenance-bearing clinical KB."""

    name = "knowledge-base"
    priority = 20
    supports_patient = False

    def __init__(self, corpus: str = "default") -> None:
        self.corpus = corpus

    async def fetch(self, request: ContextRequest) -> EvidenceLedger:
        query = request.question.strip()
        kb_codes: Optional[Sequence[str]] = (
            tuple(request.chart_codes) if request.chart_codes else None
        )

        rows = [dict(r) for r in kb.search(query, k=3, corpus=self.corpus, codes=kb_codes)]
        prior_answer = next(
            (
                str(message.get("content") or "").strip()
                for message in reversed(request.messages)
                if message.get("role") == "assistant"
                and str(message.get("content") or "").strip()
            ),
            "",
        )
        prior_answer = _CITATION_TOKEN.sub("", prior_answer).strip()
        if prior_answer:
            expanded_query = (
                f"{query}\nPrior answer context: {prior_answer[:1200]}".strip()
            )
            expanded_rows = kb.search(
                expanded_query, k=3, corpus=self.corpus, codes=kb_codes
            )
            # Protect current-topic recall while reserving one slot for anaphoric follow-ups.
            # Stable-id deduplication and fixed lane order keep the merge deterministic.
            merged: list[dict[str, Any]] = []
            seen_ids: set[str] = set()

            def add(candidates: Sequence[Mapping[str, Any]], limit: int) -> None:
                for candidate in candidates:
                    source_id = str(candidate.get("id") or "")
                    if not source_id or source_id in seen_ids:
                        continue
                    seen_ids.add(source_id)
                    merged.append(dict(candidate))
                    if len(merged) >= limit:
                        return

            add(rows[:2], 2)
            add(expanded_rows, min(3, len(merged) + 1))
            add(rows[2:], 3)
            rows = merged[:3]
        if self.corpus == "default" and (request.chart_terms or request.chart_codes):
            chart_query = " ".join(request.chart_terms[:8]).strip() or query
            chart_rows = kb.search(
                chart_query,
                k=3,
                corpus=self.corpus,
                codes=kb_codes,
            )
            chart_ids = {str(r.get("id") or "") for r in chart_rows if r.get("id")}
            for existing in rows:
                if str(existing.get("id") or "") in chart_ids:
                    existing["chart_kb_match"] = True
            combined: list[dict[str, Any]] = []
            seen_combined: set[str] = set()

            def append_rows(candidates: Sequence[Mapping[str, Any]], limit: int, mark_chart: bool) -> None:
                for candidate in candidates:
                    cid = str(candidate.get("id") or "")
                    if not cid or cid in seen_combined:
                        continue
                    seen_combined.add(cid)
                    item = dict(candidate)
                    if mark_chart or cid in chart_ids:
                        item["chart_kb_match"] = True
                    combined.append(item)
                    if len(combined) >= limit:
                        return

            append_rows(rows[:2], 2, False)
            append_rows(chart_rows, min(4, len(combined) + 2), True)
            append_rows(rows[2:], 4, False)
            append_rows(chart_rows, 4, True)
            rows = combined[:4]
        records = []
        for position, row in enumerate(rows, 1):
            source_id = str(row.get("id") or position)
            title = str(row.get("title") or "Clinical reference")
            body = str(row.get("text") or "")
            provenance = str(row.get("source") or "").strip()
            text = f"{title}: {body}"
            if provenance:
                text += f" (source: {provenance})"
            records.append(
                EvidenceRecord(
                    stable_id=f"knowledge-base:{source_id}",
                    source=self.name,
                    source_priority=self.priority,
                    resource_type="KnowledgeReference",
                    resource_uuid=source_id,
                    date=None,
                    text=text,
                    metadata={
                        "title": title,
                        "group": "reference",
                        "authority": row.get("source"),
                        "section": row.get("section"),
                        "strength": row.get("strength"),
                        "url": row.get("url"),
                        "version": row.get("version"),
                        "license": row.get("license"),
                        "chart_kb_match": bool(row.get("chart_kb_match")),
                    },
                    raw=row,
                )
            )
        return EvidenceLedger(tuple(records))


_DEFAULT_QUERYSTORE_SLICE_OVERFLOW_CHARS = 120_000


class QueryStoreSource:
    name = "querystore"
    priority = 50
    supports_patient = True

    def __init__(
        self,
        client: QueryStoreClient,
        *,
        cache: Optional[PatientLedgerCache] = None,
        slice_overflow_chars: Optional[int] = None,
    ) -> None:
        self.client = client
        self.cache = cache if cache is not None else default_patient_ledger_cache()
        self.slice_overflow_chars = slice_overflow_chars

    def _effective_slice_overflow_chars(self) -> int:
        if self.slice_overflow_chars is not None:
            return max(0, int(self.slice_overflow_chars))
        raw_env = (os.getenv("QUERYSTORE_SLICE_OVERFLOW_CHARS") or "").strip()
        if raw_env:
            try:
                return max(0, int(raw_env))
            except ValueError:
                pass
        if isinstance(self.client, QueryStoreClient):
            return _DEFAULT_QUERYSTORE_SLICE_OVERFLOW_CHARS
        return 0

    async def fetch(self, request: ContextRequest) -> EvidenceLedger:
        if not request.patient:
            raise ContextSourceError(
                "context_source_unavailable",
                "Querystore requires a patient identifier.",
                source=self.name,
            )
        # Keys the bounded cache on deployment identity + authorization scope + patient, so a
        # reconfigured querystore or service account never reuses another one's cached ledger.
        cache_key = (self.client.base_url, self.client.username, request.patient)
        try:
            cached_ledger = await self.cache.get_ledger(
                cache_key,
                lambda if_none_match: self.client.fetch_patient_ledger(
                    request.patient, if_none_match=if_none_match
                ),
            )
        except Exception as exc:
            raise ContextSourceError(
                "context_source_failed",
                f"Querystore could not retrieve patient {request.patient!r}: {exc}",
                source=self.name,
            ) from exc
        raw_records = list(cached_ledger.records)
        chart, mappings = render_chart(raw_records)
        overflow_chars = self._effective_slice_overflow_chars()
        if (
            overflow_chars > 0
            and cached_ledger.projection_complete
            and len(chart) <= overflow_chars
        ):
            slice_tiers: dict[tuple[Optional[str], Optional[str]], str] = {}
            rank_by_identity: dict[tuple[Optional[str], Optional[str]], int] = {}
            slice_metadata: dict[str, Any] = {}
        else:
            for attempt in range(2):
                try:
                    slice_tiers, slice_ranks, slice_metadata = await self._slice_selection(
                        request, expected_snapshot_id=cached_ledger.snapshot_id
                    )
                    break
                except InconsistentSnapshotError:
                    if attempt:
                        raise ContextSourceError(
                            "context_source_failed",
                            "Querystore changed the patient chart while selecting context.",
                            source=self.name,
                        )
                    cached_ledger = await self.cache.get_ledger(
                        cache_key,
                        lambda if_none_match: self.client.fetch_patient_ledger(
                            request.patient, if_none_match=if_none_match
                        ),
                    )
                    raw_records = list(cached_ledger.records)
                    chart, mappings = render_chart(raw_records)
            # A current QueryStore slice already ran the question-aware ranked selection. Reuse its
            # similarity order instead of issuing the same embedding/index query a second time. The
            # separate ranked endpoint remains a compatibility fallback for older deployments.
            rank_by_identity = (
                slice_ranks
                if slice_metadata.get("similarity_ranks_complete") is True
                else await self._ranked_candidate_identities(request, raw_records)
            )
        records: list[EvidenceRecord] = []
        raw_by_key = {
            (record.get("resourceType"), record.get("resourceUuid")): record
            for record in raw_records
            if record and record.get("resourceType") and record.get("resourceUuid")
        }
        for mapping in mappings:
            identity = (mapping.get("resourceType"), mapping.get("resourceUuid"))
            raw = raw_by_key.get(identity, {})
            stable_id = f"querystore:{mapping.get('resourceType')}:{mapping.get('resourceUuid')}"
            metadata = raw.get("metadata") or {}
            resource_type = str(mapping.get("resourceType") or "Record")
            text = str(mapping.get("text") or "")
            records.append(
                EvidenceRecord(
                    stable_id=stable_id,
                    source=self.name,
                    source_priority=self.priority,
                    resource_type=resource_type,
                    resource_uuid=mapping.get("resourceUuid"),
                    date=mapping.get("date"),
                    text=text,
                    querystore_rank=rank_by_identity.get(identity),
                    slice_tier=slice_tiers.get(identity),
                    # Slice-mandatory is authoritative for querystore records (the shared
                    # contract, querystore ADR Decision 17); the local heuristic stays as the
                    # union term so a slice outage never weakens safety inclusion.
                    mandatory=(slice_tiers.get(identity) == "mandatory")
                    or _is_mandatory_safety_record(resource_type, text, metadata),
                    clinical_date=raw.get("clinicalDate"),
                    date_kind=raw.get("dateKind"),
                    metadata=metadata,
                    raw=raw,
                )
            )
        source_metadata = {
            self.name: {
                # fetch_patient_ledger exhausts the stable paginated read API before this ledger
                # is returned. Context slicing only ranks that complete patient snapshot.
                "patient_ledger_complete": cached_ledger.projection_complete,
                **({"context_slice": slice_metadata} if slice_metadata else {}),
            }
        }
        return EvidenceLedger(
            tuple(records), original_text=chart, source_metadata=source_metadata
        )

    async def _slice_selection(
        self, request: ContextRequest, *, expected_snapshot_id: str
    ) -> tuple[
        dict[tuple[Optional[str], Optional[str]], str],
        dict[tuple[Optional[str], Optional[str]], int],
        dict[str, Any],
    ]:
        """Selection tiers and similarity ranks from Querystore's shared context slice.

        Empty metadata means the client predates the contract or the slice call failed. The
        caller then uses the legacy ranked endpoint and local policy as a degradation path.
        """
        fetch = getattr(self.client, "fetch_context_slice", None)
        if fetch is None:
            return {}, {}, {}
        try:
            # interpret=True: cue routing, temporal gating, and retrieval preprocessing run
            # server-side (querystore ADR Decision 18) — the RAW question goes over, so the
            # hub's and bundled's interpretations cannot drift.
            result = await fetch(
                request.patient, request.question.strip(), interpret=True
            )
        except InconsistentSnapshotError:
            raise
        except Exception:
            return {}, {}, {}
        if not isinstance(result, ContextSliceFetch):
            return {}, {}, {}
        if result.chart_snapshot_id != expected_snapshot_id:
            raise InconsistentSnapshotError(
                "Querystore context slice does not match the validated patient ledger"
            )
        tiers: dict[tuple[Optional[str], Optional[str]], str] = {}
        ranks: dict[tuple[Optional[str], Optional[str]], int] = {}
        similarity_ranks_complete = True
        for row in result.records:
            if not isinstance(row, Mapping):
                continue
            tier = row.get("tier")
            if isinstance(tier, str) and tier:
                identity = (row.get("resourceType"), row.get("resourceUuid"))
                tiers[identity] = tier
                if tier == "similarity":
                    provided_rank = row.get("rank")
                    if type(provided_rank) is int and provided_rank > 0:
                        ranks[identity] = provided_rank
                    else:
                        similarity_ranks_complete = False
        return (
            tiers,
            ranks,
            {
                "slice_id": result.slice_id,
                "chart_snapshot_id": result.chart_snapshot_id,
                "total_count": result.total_count,
                "chart_size": result.chart_size,
                "chart_truncated": result.chart_truncated,
                "projection_complete": result.projection_complete,
                "similarity_ranks_complete": similarity_ranks_complete,
                "effective_types": list(result.effective_types),
                "temporal_applied": result.temporal_applied,
            },
        )

    async def _ranked_candidate_identities(
        self, request: ContextRequest, raw_records: list[dict[str, Any]]
    ) -> dict[tuple[Optional[str], Optional[str]], int]:
        """1-based rank per resolved identity for this turn's question, or ``{}`` when there is no
        question or ranked search cannot be trusted this turn — ranked candidates are supplementary
        evidence, never fatal to the turn (roadmap: "without allowing ranked search to replace the
        full evidence ledger")."""
        question = request.question.strip()
        if not question:
            return {}
        try:
            hits = await self.client.search_patient_records(request.patient, question)
        except Exception:
            return {}
        cache_key = (self.client.base_url, self.client.username, request.patient)

        async def refetch_ledger() -> list[dict[str, Any]]:
            return await self.cache.get_records(
                cache_key,
                lambda if_none_match: self.client.fetch_patient_ledger(
                    request.patient, if_none_match=if_none_match
                ),
            )

        resolved = await resolve_ranked_hits_with_retry(
            hits, raw_records, refetch_ledger
        )
        return {
            (record.get("resourceType"), record.get("resourceUuid")): position
            for position, record in enumerate(resolved, start=1)
        }


_PENDING_TASK_STATUSES = frozenset(
    {"in-progress", "requested", "ready", "accepted", "received"}
)


def _iso_day(raw: Any) -> Optional[str]:
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if len(text) >= 10 and re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return text[:10]
    return None


def _coding_label(concept: Any) -> tuple[str, str]:
    if not isinstance(concept, Mapping):
        return ("Unknown", "")
    display = str(concept.get("text") or "").strip()
    code_label = ""
    for coding in concept.get("coding") or []:
        if not isinstance(coding, Mapping):
            continue
        code = str(coding.get("code") or "").strip()
        system = str(coding.get("system") or "").strip()
        c_disp = str(coding.get("display") or "").strip()
        if not display and c_disp:
            display = c_disp
        if code and not code_label:
            if "loinc.org" in system.lower():
                code_label = f"LOINC:{code}"
            elif "ciel" in system.lower() or "openmrs" in system.lower():
                code_label = f"CIEL:{code}"
            else:
                code_label = code
    return (display or code_label or "Clinical item", code_label)


def _format_shr_obs_value(resource: Mapping[str, Any]) -> str:
    vq = resource.get("valueQuantity")
    if isinstance(vq, Mapping) and vq.get("value") is not None:
        unit = str(vq.get("unit") or vq.get("code") or "").strip()
        return f"{vq['value']} {unit}".strip()
    vcc = resource.get("valueCodeableConcept")
    if isinstance(vcc, Mapping):
        lbl, _ = _coding_label(vcc)
        return lbl
    if resource.get("valueString") is not None:
        return str(resource.get("valueString")).strip()
    if isinstance(resource.get("valueBoolean"), bool):
        return "Yes" if resource["valueBoolean"] else "No"
    return "recorded"


def _is_outside_facility_record(
    resource: Mapping[str, Any], org_names: Mapping[str, str]
) -> tuple[bool, str]:
    performer_name = ""
    for perf in resource.get("performer") or []:
        if not isinstance(perf, Mapping):
            continue
        ref = str(perf.get("reference") or "").strip()
        disp = str(perf.get("display") or "").strip()
        if not disp and ref:
            disp = org_names.get(ref, "") or org_names.get(ref.split("/")[-1], "")
        if disp:
            performer_name = disp
        if "outside" in ref.lower() or "outside" in disp.lower() or "referring" in disp.lower():
            return True, performer_name or "Outside Referring CCC Facility"
    for note in resource.get("note") or []:
        text = str((note or {}).get("text") or "").lower() if isinstance(note, Mapping) else ""
        if "outside-facility" in text or "outside facility" in text or "transfer-in" in text:
            return True, performer_name or "Outside Referring CCC Facility"
    return False, performer_name


def _extract_cql_actions(result: Mapping[str, Any]) -> List[Dict[str, str]]:
    actions: List[Dict[str, str]] = []
    resources: List[Mapping[str, Any]] = []
    rt = result.get("resourceType")
    if rt == "Bundle":
        for entry in result.get("entry") or []:
            if isinstance(entry, Mapping) and isinstance(entry.get("resource"), Mapping):
                resources.append(entry["resource"])
    else:
        resources.append(result)
        for item in result.get("contained") or []:
            if isinstance(item, Mapping):
                resources.append(item)
        for item in result.get("_resolved_activities") or []:
            if isinstance(item, Mapping):
                resources.append(item)

    seen_titles: set[tuple[str, str]] = set()
    for res in resources:
        res_type = str(res.get("resourceType") or "")
        if res_type == "RequestGroup":
            for act in res.get("action") or []:
                if not isinstance(act, Mapping):
                    continue
                title = str(act.get("title") or "").strip()
                desc = str(act.get("description") or "").strip()
                if title or desc:
                    key = (title, desc)
                    if key not in seen_titles:
                        seen_titles.add(key)
                        actions.append({"title": title or "Recommendation", "description": desc})
        elif res_type == "CarePlan":
            for act in res.get("activity") or []:
                if not isinstance(act, Mapping):
                    continue
                detail = act.get("detail")
                if isinstance(detail, Mapping):
                    title, _ = _coding_label(detail.get("code"))
                    desc = str(detail.get("description") or "").strip()
                    if title != "Unknown" or desc:
                        key = (title, desc)
                        if key not in seen_titles:
                            seen_titles.add(key)
                            actions.append({"title": title, "description": desc})
            if not actions and res.get("description"):
                desc = str(res.get("description")).strip()
                actions.append({"title": str(res.get("title") or "CarePlan"), "description": desc})
        elif res_type == "ServiceRequest":
            title, _ = _coding_label(res.get("code"))
            desc = str(res.get("intent") or "order")
            if title and title != "Unknown":
                key = (title, desc)
                if key not in seen_titles:
                    seen_titles.add(key)
                    actions.append({"title": title, "description": desc})
    return actions


class ShrFhirSource:
    """Central HAPI FHIR v8 SHR evidence source (Tasks, IPS $summary, SMART L3 CQL)."""

    name = "shr"
    priority = 50
    supports_patient = True

    def __init__(
        self,
        client: ShrFhirClient,
        *,
        default_plan_definition: str = "who-smart-hiv-viral-load-l3",
    ) -> None:
        self.client = client
        self.default_plan_definition = default_plan_definition.strip()

    async def fetch(self, request: ContextRequest) -> EvidenceLedger:
        if not request.patient:
            raise ContextSourceError(
                "context_source_unavailable",
                "Central SHR requires a patient identifier.",
                source=self.name,
            )
        patient_id = request.patient.strip()
        records: list[EvidenceRecord] = []
        solo_source = not request.sources or set(request.sources) == {self.name}

        # 1. Task status disambiguation (pending vs. never-ordered labs)
        try:
            tasks = await self.client.fetch_patient_tasks(patient_id)
        except Exception as exc:
            raise ContextSourceError(
                "context_source_failed",
                f"Central SHR could not retrieve Tasks for patient {patient_id!r}: {exc}",
                source=self.name,
            ) from exc

        pending_task_count = 0
        for task in tasks:
            task_id = str(task.get("id") or "").strip()
            if not task_id:
                continue
            status = str(task.get("status") or "unknown").strip().lower()
            is_pending = status in _PENDING_TASK_STATUSES
            if is_pending:
                pending_task_count += 1
            sr = task.get("_resolved_service_request") or {}
            sr_code = sr.get("code") or task.get("code") or {}
            test_display, code_label = _coding_label(sr_code)
            if test_display == "Unknown":
                test_display = str(task.get("description") or "Laboratory test").strip()
            date_iso = _iso_day(task.get("authoredOn") or sr.get("authoredOn") or task.get("lastModified"))
            date_prefix = f"({date_iso}) " if date_iso else ""
            code_suffix = f" ({code_label})" if code_label else ""
            explanation = (
                "active order pending regional lab fulfillment (ordered, not yet resulted)"
                if is_pending
                else f"laboratory task status is {status}"
            )
            text = f"{date_prefix}Central SHR Lab Task [status={status}]: {test_display}{code_suffix} — {explanation}."
            records.append(
                EvidenceRecord(
                    stable_id=f"shr:Task:{task_id}",
                    source=self.name,
                    source_priority=self.priority,
                    resource_type="Task",
                    resource_uuid=task_id,
                    date=date_iso,
                    clinical_date=date_iso,
                    date_kind="clinical_event" if date_iso else None,
                    text=text,
                    mandatory=is_pending,
                    metadata={"title": f"SHR Task ({status}): {test_display}"},
                    raw={k: v for k, v in task.items() if not k.startswith("_")},
                )
            )

        # 2. IPS Patient/$summary reconciliation (outside transfer-in records)
        try:
            summary_bundle = await self.client.fetch_patient_summary(patient_id)
        except Exception as exc:
            raise ContextSourceError(
                "context_source_failed",
                f"Central SHR could not retrieve Patient/$summary for {patient_id!r}: {exc}",
                source=self.name,
            ) from exc

        entries = [
            e["resource"]
            for e in (summary_bundle.get("entry") or [])
            if isinstance(e, Mapping) and isinstance(e.get("resource"), Mapping)
        ]
        org_names: dict[str, str] = {}
        for res in entries:
            if res.get("resourceType") == "Organization":
                oid = str(res.get("id") or "").strip()
                oname = str(res.get("name") or "").strip()
                if oid and oname:
                    org_names[oid] = oname
                    org_names[f"Organization/{oid}"] = oname

        outside_count = 0
        recent_summary_items: list[EvidenceRecord] = []
        for res in entries:
            rt = str(res.get("resourceType") or "")
            rid = str(res.get("id") or "").strip()
            if rt == "Composition":
                sections = [
                    str(sec.get("title") or "").strip()
                    for sec in (res.get("section") or [])
                    if isinstance(sec, Mapping) and sec.get("title")
                ]
                comp_date = _iso_day(res.get("date"))
                date_prefix = f"({comp_date}) " if comp_date else ""
                sec_text = ", ".join(sections[:8]) if sections else "clinical summary"
                records.append(
                    EvidenceRecord(
                        stable_id=f"shr:ips:Composition:{rid or patient_id}",
                        source=self.name,
                        source_priority=self.priority,
                        resource_type="Composition",
                        resource_uuid=rid or patient_id,
                        date=comp_date,
                        clinical_date=comp_date,
                        date_kind="administrative" if comp_date else None,
                        text=(
                            f"{date_prefix}Central SHR IPS Patient/$summary: "
                            f"{len(entries)} consolidated entries across sections: {sec_text}."
                        ),
                        mandatory=True,
                        metadata={"title": "Central SHR IPS Patient/$summary"},
                        raw=dict(res),
                    )
                )
                continue

            if rt not in {
                "Observation",
                "Condition",
                "MedicationStatement",
                "MedicationRequest",
                "AllergyIntolerance",
                "DiagnosticReport",
            }:
                continue

            is_outside, performer_name = _is_outside_facility_record(res, org_names)
            obs_date = _iso_day(
                res.get("effectiveDateTime")
                or res.get("onsetDateTime")
                or res.get("authoredOn")
                or res.get("issued")
                or res.get("recordedDate")
            )
            date_prefix = f"({obs_date}) " if obs_date else ""
            if rt in {"Observation", "DiagnosticReport"}:
                display, code_label = _coding_label(res.get("code"))
                val = _format_shr_obs_value(res) if rt == "Observation" else str(res.get("status") or "final")
                code_suffix = f" ({code_label})" if code_label else ""
                origin = (
                    f" [outside transfer-in from {performer_name}]"
                    if is_outside
                    else " [Central SHR IPS]"
                )
                line = f"{date_prefix}{display}{code_suffix}: {val}{origin}."
            elif rt in {"MedicationStatement", "MedicationRequest"}:
                display, code_label = _coding_label(res.get("medicationCodeableConcept"))
                code_suffix = f" ({code_label})" if code_label else ""
                line = f"{date_prefix}Medication: {display}{code_suffix} [Central SHR IPS]."
            else:
                display, code_label = _coding_label(res.get("code"))
                code_suffix = f" ({code_label})" if code_label else ""
                line = f"{date_prefix}{rt}: {display}{code_suffix} [Central SHR IPS]."

            rec_id = rid or hashlib.sha256(line.encode("utf-8")).hexdigest()[:12]
            rec = EvidenceRecord(
                stable_id=f"shr:ips:{rt}:{rec_id}",
                source=self.name,
                source_priority=self.priority,
                resource_type=rt,
                resource_uuid=rec_id,
                date=obs_date,
                clinical_date=obs_date,
                date_kind="clinical_event" if obs_date else None,
                text=line,
                mandatory=is_outside,
                metadata={
                    "title": f"{'Outside Transfer-In ' if is_outside else 'SHR IPS '}{rt}: {display}",
                    "outside_transfer_in": is_outside,
                },
                raw=dict(res),
            )
            if is_outside:
                outside_count += 1
                records.append(rec)
            elif solo_source:
                recent_summary_items.append(rec)

        if solo_source and recent_summary_items:
            recent_summary_items.sort(key=lambda r: (r.date or "", r.stable_id), reverse=True)
            records.extend(recent_summary_items[:15])

        # 3. WHO SMART L3 CQL PlanDefinition/$apply
        explicit_plan = request.cql_plan_definition is not None
        plan_raw = (
            request.cql_plan_definition.strip()
            if request.cql_plan_definition is not None
            else self.default_plan_definition
        )
        plan_id = "" if plan_raw.lower() in {"", "none", "off"} else plan_raw
        cql_status = "disabled"
        cql_actions: list[dict[str, str]] = []
        if plan_id:
            try:
                apply_res = await self.client.apply_plan_definition(plan_id, patient_id)
            except Exception as exc:
                raise ContextSourceError(
                    "context_source_failed",
                    f"Central SHR CQL PlanDefinition/{plan_id}/$apply failed for {patient_id!r}: {exc}",
                    source=self.name,
                ) from exc
            if apply_res is None:
                if explicit_plan:
                    raise ContextSourceError(
                        "context_source_failed",
                        f"Central SHR PlanDefinition {plan_id!r} was not found (HTTP 404).",
                        source=self.name,
                    )
                cql_status = "not_found"
            else:
                cql_status = "evaluated"
                careplan_id = str(apply_res.get("id") or plan_id).strip()
                cql_actions = _extract_cql_actions(apply_res)
                cp_date = _iso_day(apply_res.get("created"))
                date_prefix = f"({cp_date}) " if cp_date else ""
                for idx, act in enumerate(cql_actions, start=1):
                    desc_part = f" — {act['description']}" if act["description"] else ""
                    records.append(
                        EvidenceRecord(
                            stable_id=f"shr:CarePlan:{plan_id}:{idx}",
                            source=self.name,
                            source_priority=self.priority,
                            resource_type="CarePlan",
                            resource_uuid=careplan_id,
                            date=cp_date,
                            clinical_date=cp_date,
                            date_kind="administrative" if cp_date else None,
                            text=(
                                f"{date_prefix}WHO SMART L3 CQL Recommendation "
                                f"[{plan_id}]: {act['title']}{desc_part}"
                            ),
                            mandatory=True,
                            metadata={"title": f"WHO SMART L3 CQL: {act['title']}"},
                            raw=dict(apply_res),
                        )
                    )

        source_metadata = {
            self.name: {
                "patient_id": patient_id,
                "task_count": len(tasks),
                "pending_task_count": pending_task_count,
                "ips_entry_count": len(entries),
                "outside_transfer_record_count": outside_count,
                "cql_plan_definition": plan_id or None,
                "cql_status": cql_status,
                "cql_recommendation_count": len(cql_actions),
            }
        }
        return EvidenceLedger(tuple(records), source_metadata=source_metadata)


class SourceRegistry:
    def __init__(self, sources: Iterable[ContextSource]) -> None:
        self._sources = {source.name: source for source in sources}
        if "inline" not in self._sources:
            self._sources["inline"] = InlineChartSource()

    @classmethod
    def default(cls) -> "SourceRegistry":
        sources: list[ContextSource] = [InlineChartSource(), StaticKnowledgeSource()]
        if querystore_config.enabled:
            sources.append(
                QueryStoreSource(
                    QueryStoreClient(
                        querystore_config.base_url,
                        querystore_config.username,
                        querystore_config.password,
                    )
                )
            )
        if shr_config.enabled:
            sources.append(
                ShrFhirSource(
                    ShrFhirClient(
                        shr_config.base_url,
                        timeout=shr_config.timeout_seconds,
                    ),
                    default_plan_definition=shr_config.default_plan_definition,
                )
            )
        return cls(sources)

    async def build_ledger(self, request: ContextRequest) -> EvidenceLedger:
        sources = self._resolve(request)
        resolved_names = tuple(source.name for source in sources)
        resolved_request = ContextRequest(
            messages=request.messages,
            patient=request.patient,
            source=request.source or (resolved_names[0] if resolved_names else None),
            sources=resolved_names,
            supplemental_sources=request.supplemental_sources,
            question=request.question,
            cql_plan_definition=request.cql_plan_definition,
        )
        supp_names = set(request.supplemental_sources)
        primary_sources = tuple(
            source for source in sources if source.name not in supp_names and source.name != "knowledge-base"
        )
        secondary_sources = tuple(
            source for source in sources if source.name in supp_names or source.name == "knowledge-base"
        )
        ledger_by_name: dict[str, EvidenceLedger] = {}
        for source in primary_sources:
            ledger_by_name[source.name] = await source.fetch(resolved_request)
        if secondary_sources:
            primary_records = tuple(
                record
                for source in primary_sources
                for record in ledger_by_name[source.name].records
            )
            chart_codes, chart_terms = (
                terminology.extract_chart_clinical_signals(primary_records)
                if primary_records
                else ((), ())
            )
            secondary_request = ContextRequest(
                messages=request.messages,
                patient=request.patient,
                source=resolved_request.source,
                sources=resolved_names,
                supplemental_sources=request.supplemental_sources,
                question=request.question,
                chart_codes=chart_codes,
                chart_terms=chart_terms,
                cql_plan_definition=request.cql_plan_definition,
            )
            for source in secondary_sources:
                ledger_by_name[source.name] = await source.fetch(secondary_request)
        ledgers = [ledger_by_name[source.name] for source in sources]
        records = tuple(record for ledger in ledgers for record in ledger.records)
        stable_ids = [record.stable_id for record in records]
        duplicate_ids = sorted(
            source_id for source_id, count in Counter(stable_ids).items() if count > 1
        )
        if duplicate_ids:
            raise ContextSourceError(
                "context_source_failed",
                f"Context sources emitted duplicate stable ids: {duplicate_ids}",
                source="registry",
            )
        original_text = ledgers[0].original_text if len(ledgers) == 1 else ""
        preamble = "".join(ledger.preamble for ledger in ledgers if ledger.preamble)
        source_metadata = {
            source_name: metadata
            for ledger in ledgers
            for source_name, metadata in ledger.source_metadata.items()
        }
        return EvidenceLedger(
            records,
            original_text=original_text,
            preamble=preamble,
            source_metadata=source_metadata,
        )

    def _resolve(self, request: ContextRequest) -> Tuple[ContextSource, ...]:
        requested = request.sources or ((request.source,) if request.source else ())
        if requested:
            primary_names = tuple(dict.fromkeys(requested))
        elif request.patient:
            patient_sources = sorted(
                (
                    source
                    for source in self._sources.values()
                    if source.supports_patient
                ),
                key=lambda source: (-source.priority, source.name),
            )
            if patient_sources:
                primary_names = (patient_sources[0].name,)
            elif _inline_chart(request.messages):
                primary_names = ("inline",)
            else:
                raise ContextSourceError(
                    "context_source_unavailable",
                    "A patient identifier was supplied, but no patient context source is configured.",
                    source="auto",
                )
        else:
            primary_names = ("inline",)

        resolved = []
        for source_name in dict.fromkeys(
            (*primary_names, *request.supplemental_sources)
        ):
            source = self._sources.get(source_name)
            if source is None:
                raise ContextSourceError(
                    "context_source_unavailable",
                    f"Context source {source_name!r} is not configured.",
                    source=source_name,
                )
            resolved.append(source)
        return tuple(resolved)


class RouterTokenCounter:
    """Exact token count from the configured llama.cpp-compatible router."""

    _chat_count_modes: ClassVar[dict[str, str]] = {}
    _CHAT_COUNT_CACHE_SIZE = 32

    def __init__(
        self,
        base_url: Optional[str] = None,
        api_key: Optional[str] = None,
        *,
        timeout: Optional[float] = None,
        client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.base_url = (base_url or llm_config.base_url).rstrip("/")
        self.api_key = api_key if api_key is not None else llm_config.api_key
        if timeout is None:
            raw = (os.getenv("LLM_TOKENIZER_TIMEOUT_SECONDS") or "120.0").strip()
            try:
                timeout = float(raw)
            except ValueError:
                timeout = 120.0
        self.timeout = timeout
        self._client: Optional[httpx.AsyncClient] = client
        self._chat_counts: OrderedDict[str, int] = OrderedDict()
        self._http_requests = 0
        self._chat_cache_hits = 0
        self._chat_counts_performed = 0

    def _hold_local_router_lock(self, backend_model: str):
        """Serialize local router tokenization under ``_ROUTER_LOCK`` and enforce capacity."""
        from . import team

        return team.prepared_router_call(
            backend_model,
            base_url=self.base_url,
            api_key=self.api_key,
            is_remote=llm_config.is_remote_openai,
            record_slot_evidence=False,
            acquire_for_remote=False,
            provision_local=False,
        )

    @classmethod
    def reset_capability_cache(cls) -> None:
        """Clear process-level endpoint discovery (primarily for isolated tests)."""
        cls._chat_count_modes.clear()

    def _http_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        return self._client

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def stats(self) -> Mapping[str, Any]:
        return {
            "http_requests": self._http_requests,
            "chat_counts_performed": self._chat_counts_performed,
            "chat_cache_hits": self._chat_cache_hits,
            "chat_count_mode": self._chat_count_modes.get(self.base_url, "unknown"),
            "cached_prompt_counts": len(self._chat_counts),
        }

    @staticmethod
    def _chat_count_key(model: str, payload: Mapping[str, Any]) -> str:
        # Only fields that can affect the rendered input belong in this key.
        # Generation knobs and output limits do not change prompt tokens.
        input_payload = {
            "model": model,
            **{
                key: payload[key]
                for key in (
                    "messages",
                    "tools",
                    "tool_choice",
                    "chat_template_kwargs",
                )
                if key in payload
            },
        }
        encoded = json.dumps(
            input_payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def _remember_chat_count(self, key: str, count: int) -> int:
        self._chat_counts[key] = count
        self._chat_counts.move_to_end(key)
        while len(self._chat_counts) > self._CHAT_COUNT_CACHE_SIZE:
            self._chat_counts.popitem(last=False)
        return count

    @staticmethod
    def _router_root_url(base_url: str) -> str:
        clean = base_url.rstrip("/")
        if clean.endswith("/v1"):
            clean = clean[:-3].rstrip("/")
        return clean

    async def _post_token_request(self, client, url, *, json, headers):
        """Retry one dropped connection across idempotent token-count requests."""
        for attempt in range(2):
            try:
                self._http_requests += 1
                return await client.post(url, json=json, headers=headers)
            except httpx.TransportError:
                if attempt == 1:
                    raise
        raise AssertionError("unreachable")

    async def count(self, model: str, text: str) -> int:
        if self._chat_count_modes.get(self.base_url) == "local_fallback":
            return LocalDeterministicTokenCounter._estimate_tokens(text)
        if not llm_config.is_remote_openai:
            await model_provisioner.ensure_local_model_provisioned(model)
        backend_model = resolve_backend_model(
            model,
            provider=llm_config.provider,
            model_map_raw=llm_config.model_map_raw,
        )
        root_url = self._router_root_url(self.base_url)
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        payload = {"model": backend_model, "content": text, "add_special": False}
        try:
            async with self._hold_local_router_lock(backend_model):
                response = await self._post_token_request(
                    self._http_client(),
                    f"{root_url}/tokenize",
                    json=payload,
                    headers=headers,
                )
                if response.status_code in (404, 405):
                    self._chat_count_modes[self.base_url] = "local_fallback"
                    return LocalDeterministicTokenCounter._estimate_tokens(text)
                response.raise_for_status()
                body = response.json()
        except Exception as exc:
            raise ContextSourceError(
                "tokenization_unavailable",
                f"Exact tokenizer unavailable for model {model!r}: {exc}",
                source="llama-router",
            ) from exc
        tokens = body.get("tokens")
        if isinstance(tokens, list):
            return len(tokens)
        for key in ("count", "n_tokens"):
            if isinstance(body.get(key), int):
                return int(body[key])
        raise ContextSourceError(
            "tokenization_unavailable",
            f"Tokenizer response for model {model!r} had no token count.",
            source="llama-router",
        )

    async def count_records(self, model: str, texts: Sequence[str]) -> Tuple[int, ...]:
        """Count rendered records in one tokenizer request.

        Token pieces are mapped back to deterministic byte ranges. The assembled
        chat prompt is still counted separately before admission.
        """
        if not texts:
            return ()
        if self._chat_count_modes.get(self.base_url) == "local_fallback":
            return tuple(
                LocalDeterministicTokenCounter._estimate_tokens(text) for text in texts
            )
        if not llm_config.is_remote_openai:
            await model_provisioner.ensure_local_model_provisioned(model)
        backend_model = resolve_backend_model(
            model,
            provider=llm_config.provider,
            model_map_raw=llm_config.model_map_raw,
        )
        root_url = self._router_root_url(self.base_url)
        separator = "\n\x1eMAH-CONTEXT-RECORD-BOUNDARY\x1e\n"
        suffix = 0
        while any(separator in text for text in texts):
            suffix += 1
            separator = f"\n\x1eMAH-CONTEXT-RECORD-BOUNDARY-{suffix}\x1e\n"
        content = separator.join(texts)
        content_bytes = content.encode("utf-8")
        separator_bytes = separator.encode("utf-8")
        ranges: list[tuple[int, int]] = []
        position = 0
        for index, text in enumerate(texts):
            text_bytes = text.encode("utf-8")
            ranges.append((position, position + len(text_bytes)))
            position += len(text_bytes)
            if index < len(texts) - 1:
                position += len(separator_bytes)

        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        try:
            async with self._hold_local_router_lock(backend_model):
                response = await self._post_token_request(
                    self._http_client(),
                    f"{root_url}/tokenize",
                    json={
                        "model": backend_model,
                        "content": content,
                        "add_special": False,
                        "parse_special": False,
                        "with_pieces": True,
                    },
                    headers=headers,
                )
                if response.status_code in (404, 405):
                    self._chat_count_modes[self.base_url] = "local_fallback"
                    return tuple(
                        LocalDeterministicTokenCounter._estimate_tokens(text)
                        for text in texts
                    )
                response.raise_for_status()
                tokens = response.json().get("tokens")
            if not isinstance(tokens, list):
                raise ValueError("tokenize response had no tokens")

            reconstructed = bytearray()
            spans: list[tuple[int, int]] = []
            for token in tokens:
                if not isinstance(token, Mapping):
                    raise ValueError("tokenize response had no token pieces")
                piece = token.get("piece")
                if isinstance(piece, str):
                    piece_bytes = piece.encode("utf-8")
                elif isinstance(piece, list) and all(
                    isinstance(item, int) and 0 <= item <= 255 for item in piece
                ):
                    piece_bytes = bytes(piece)
                else:
                    raise ValueError("tokenize response had an invalid token piece")
                start = len(reconstructed)
                reconstructed.extend(piece_bytes)
                spans.append((start, len(reconstructed)))
            if bytes(reconstructed) != content_bytes:
                raise ValueError("token pieces did not reconstruct the record batch")
        except Exception as exc:
            raise ContextSourceError(
                "tokenization_unavailable",
                f"Exact record tokenizer unavailable for model {model!r}: {exc}",
                source="llama-router",
            ) from exc

        costs = [0] * len(texts)
        record_index = 0
        for token_start, token_end in spans:
            while record_index < len(ranges) and ranges[record_index][1] <= token_start:
                record_index += 1
            overlapping = record_index
            while overlapping < len(ranges) and ranges[overlapping][0] < token_end:
                range_start, range_end = ranges[overlapping]
                if token_start < range_end and token_end > range_start:
                    costs[overlapping] += 1
                overlapping += 1
        return tuple(costs)

    async def count_chat(self, model: str, payload: Mapping[str, Any]) -> int:
        """Count the exact model-templated request accepted by llama.cpp.

        Newer servers expose a direct chat input-token endpoint. Older supported
        router builds expose the equivalent two-step operation: apply the model's
        chat template, then tokenize that rendered prompt. OpenAI-only servers
        (LiteLLM, Ollama, vLLM) without llama.cpp tokenizer endpoints fall back
        cleanly to deterministic subword estimation.
        """
        if not llm_config.is_remote_openai:
            await model_provisioner.ensure_local_model_provisioned(model)
        backend_model = resolve_backend_model(
            model,
            provider=llm_config.provider,
            model_map_raw=llm_config.model_map_raw,
        )
        root_url = self._router_root_url(self.base_url)
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        body = dict(payload)
        body["model"] = backend_model
        count_key = self._chat_count_key(backend_model, body)
        cached = self._chat_counts.get(count_key)
        if cached is not None:
            self._chat_cache_hits += 1
            self._chat_counts.move_to_end(count_key)
            return cached
        self._chat_counts_performed += 1
        if self._chat_count_modes.get(self.base_url) == "local_fallback":
            local_count = await LocalDeterministicTokenCounter().count_chat(model, body)
            return self._remember_chat_count(count_key, local_count)
        try:
            client = self._http_client()
            async with self._hold_local_router_lock(backend_model):
                mode = self._chat_count_modes.get(self.base_url)
                if mode != "template":
                    response = await self._post_token_request(
                        client,
                        f"{root_url}/v1/chat/completions/input_tokens",
                        json=body,
                        headers=headers,
                    )
                    if response.status_code not in (404, 405):
                        response.raise_for_status()
                        result = response.json()
                        count = result.get("input_tokens")
                        if isinstance(count, int) and count >= 0:
                            self._chat_count_modes[self.base_url] = "direct"
                            return self._remember_chat_count(count_key, count)
                        raise ValueError(
                            "chat token-count response had no input_tokens"
                        )
                    self._chat_count_modes[self.base_url] = "template"

                # ``response_format`` is an out-of-band generation grammar in llama.cpp,
                # not chat-template input. /apply-template accepts only these fields.
                template_body = {
                    key: body[key]
                    for key in ("model", "messages", "tools", "tool_choice")
                    if key in body
                }
                template = await self._post_token_request(
                    client,
                    f"{root_url}/apply-template",
                    json=template_body,
                    headers=headers,
                )
                if template.status_code in (404, 405):
                    self._chat_count_modes[self.base_url] = "local_fallback"
                    local_count = await LocalDeterministicTokenCounter().count_chat(
                        model, body
                    )
                    return self._remember_chat_count(count_key, local_count)
                template.raise_for_status()
                prompt = template.json().get("prompt")
                if not isinstance(prompt, str):
                    raise ValueError("apply-template response had no prompt")
                tokenized = await self._post_token_request(
                    client,
                    f"{root_url}/tokenize",
                    json={
                        "model": backend_model,
                        "content": prompt,
                        "add_special": False,
                        "parse_special": True,
                    },
                    headers=headers,
                )
                if tokenized.status_code in (404, 405):
                    self._chat_count_modes[self.base_url] = "local_fallback"
                    local_count = await LocalDeterministicTokenCounter().count_chat(
                        model, body
                    )
                    return self._remember_chat_count(count_key, local_count)
                tokenized.raise_for_status()
                tokens = tokenized.json().get("tokens")
                if isinstance(tokens, list):
                    return self._remember_chat_count(count_key, len(tokens))
                raise ValueError("tokenize response had no tokens")
        except Exception as exc:
            raise ContextSourceError(
                "tokenization_unavailable",
                f"Exact chat-template token count unavailable for model {model!r}: {exc}",
                source="llama-router",
            ) from exc


class LocalDeterministicTokenCounter:
    """Offline exact token counter (bundled Gemma 4 SentencePiece + OpenAI tiktoken).

    Zero HTTP calls are made at runtime: Gemma/MedGemma models use the bundled
    Gemma 4 SentencePiece tokenizer asset, and OpenAI/BPE families use pre-cached
    tiktoken encodings so ``mac-hub``, ``gpu-hub``, and ``api-hub`` count identical
    exact prompt tokens in ``<1 ms``.
    """

    _CHAT_COUNT_CACHE_SIZE = 32

    def __init__(self) -> None:
        self._chat_counts_performed = 0
        self._chat_cache_hits = 0
        self._chat_counts: OrderedDict[str, int] = OrderedDict()

    @staticmethod
    def _family_for_model(model: str = "") -> str:
        resolved = resolve_backend_model(
            model,
            provider=llm_config.provider,
            model_map_raw=llm_config.model_map_raw,
        )
        return tokenizers_registry.infer_tokenizer_family(resolved or model)

    @classmethod
    def _estimate_tokens(cls, text: str, model: str = "gemma-4-12b") -> int:
        if not text:
            return 0
        counter = tokenizers_registry.get_exact_token_counter(
            cls._family_for_model(model)
        )
        return counter(text)

    async def aclose(self) -> None:
        return None

    def stats(self) -> Mapping[str, Any]:
        return {
            "http_requests": 0,
            "chat_counts_performed": self._chat_counts_performed,
            "chat_cache_hits": self._chat_cache_hits,
            "chat_count_mode": "local_deterministic",
            "cached_prompt_counts": len(self._chat_counts),
        }

    async def count(self, model: str, text: str) -> int:
        return self._estimate_tokens(text, model)

    async def count_records(self, model: str, texts: Sequence[str]) -> Tuple[int, ...]:
        if not texts:
            return ()
        counter = tokenizers_registry.get_exact_token_counter(
            self._family_for_model(model)
        )
        return tuple(counter(text) for text in texts)

    async def count_chat(self, model: str, payload: Mapping[str, Any]) -> int:
        family = self._family_for_model(model)
        cache_key = RouterTokenCounter._chat_count_key(family, payload)
        cached = self._chat_counts.get(cache_key)
        if cached is not None:
            self._chat_cache_hits += 1
            self._chat_counts.move_to_end(cache_key)
            return cached
        self._chat_counts_performed += 1
        messages = payload.get("messages") or ()
        tools = payload.get("tools") or None
        total = tokenizers_registry.count_chat_messages_tokens(
            messages,
            tools=tools,
            tokenizer_family=family,
        )
        self._chat_counts[cache_key] = total
        self._chat_counts.move_to_end(cache_key)
        while len(self._chat_counts) > self._CHAT_COUNT_CACHE_SIZE:
            self._chat_counts.popitem(last=False)
        return total


def default_token_counter() -> TokenCounter:
    """Return the configured TokenCounter for runtime profile execution."""
    if llm_config.use_local_tokenizer:
        return LocalDeterministicTokenCounter()
    return RouterTokenCounter()


def _inline_chart(messages: Sequence[Mapping[str, Any]]) -> str:
    user_contents: list[str] = []
    for message in messages:
        content = message.get("content")
        if message.get("role") != "user" or not isinstance(content, str):
            continue
        user_contents.append(content)
        marker = content.find(CHART_MARKER)
        if marker >= 0:
            return content[marker + len(CHART_MARKER) :].lstrip("\r\n")
        if any(_CHART_LINE.match(line.strip()) for line in content.splitlines()):
            return content
    if len(user_contents) >= 2:
        return user_contents[0]
    return ""


def is_chart_message(message: Mapping[str, Any]) -> bool:
    content = message.get("content")
    role = message.get("role")
    if role not in {"user", "system"} or not isinstance(content, str):
        return False
    if getattr(content, "is_records_prefix", False) or CHART_MARKER in content:
        return True
    if role != "user":
        return False
    return any(_CHART_LINE.match(line.strip()) for line in content.splitlines())


async def fit_message_history(
    messages: Sequence[Mapping[str, Any]],
    *,
    model: str,
    budget: ContextBudget,
    counter: TokenCounter,
    fixed_renderer: Callable[[Sequence[Mapping[str, Any]]], str],
    mandatory_text: str = "",
    required_ids: Sequence[str] = (),
    input_measure: Optional[
        Callable[[Sequence[Mapping[str, Any]]], Awaitable[int]]
    ] = None,
    defer_when_no_droppable: bool = False,
) -> HistoryView:
    """Fit prior turns while preserving the current question and latest completed turn."""

    normalized = [dict(message) for message in messages]
    conversation = [
        index
        for index, message in enumerate(normalized)
        if message.get("role") in {"user", "assistant"}
        and not is_chart_message(message)
    ]
    current_user = next(
        (
            index
            for index in reversed(conversation)
            if normalized[index].get("role") == "user"
        ),
        None,
    )
    stripped = 0
    if current_user is not None:
        for index, message in enumerate(normalized):
            if index >= current_user or message.get("role") != "assistant":
                continue
            content = message.get("content")
            if not isinstance(content, str):
                continue
            cleaned, count = _CITATION_TOKEN.subn("", content)
            stripped += count
            message["content"] = re.sub(r"[ \t]{2,}", " ", cleaned).strip()

    completed: list[tuple[str, tuple[int, ...]]] = []
    active: list[int] = []
    turn_number = 0
    for index in conversation:
        if current_user is not None and index >= current_user:
            break
        role = normalized[index].get("role")
        if role == "user":
            if active and any(
                normalized[item].get("role") == "assistant" for item in active
            ):
                turn_number += 1
                completed.append((f"turn:{turn_number}", tuple(active)))
            active = [index]
        elif active:
            active.append(index)
    if active and any(normalized[item].get("role") == "assistant" for item in active):
        turn_number += 1
        completed.append((f"turn:{turn_number}", tuple(active)))

    def input_text(candidate: Sequence[Mapping[str, Any]]) -> str:
        fixed = fixed_renderer(candidate)
        return fixed + ("\n" if fixed and mandatory_text else "") + mandatory_text

    removed: set[int] = set()
    dropped: list[str] = []
    droppable = completed[:-1]
    if defer_when_no_droppable and not droppable:
        return HistoryView(
            messages=tuple(normalized),
            dropped_turns=(),
            stripped_citation_tokens=stripped,
            fixed_input_tokens=None,
        )

    current_tokens = (
        await input_measure(normalized)
        if input_measure is not None
        else await counter.count(model, input_text(normalized))
    )
    # The most recent completed turn is protected. Older complete turns are dropped oldest-first.
    for turn_id, indices in droppable:
        if current_tokens <= budget.input_limit:
            break
        removed.update(indices)
        dropped.append(turn_id)
        candidate = [
            message for index, message in enumerate(normalized) if index not in removed
        ]
        current_tokens = (
            await input_measure(candidate)
            if input_measure is not None
            else await counter.count(model, input_text(candidate))
        )

    fitted = tuple(
        message for index, message in enumerate(normalized) if index not in removed
    )
    if current_tokens > budget.input_limit:
        raise InsufficientContextError(
            "The current question, latest completed turn, prompts, and mandatory evidence "
            "exceed the exact model input budget.",
            required_ids=required_ids,
        )
    return HistoryView(
        messages=fitted,
        dropped_turns=tuple(dropped),
        stripped_citation_tokens=stripped,
        fixed_input_tokens=current_tokens,
    )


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


def _query_features(question: str) -> tuple[set[str], set[str]]:
    tokens = _normalized_terms(question) | _acronym_terms(question)
    exact = {
        token.lower()
        for token in _QUERY_TOKEN.findall(question or "")
        if any(separator in token for separator in ("-", "_", ":", "/"))
        and not _is_time_window_token(token)
        and (
            any(character.isalpha() for character in token)
            or _ISO_DATE_TOKEN.fullmatch(token)
        )
    }
    exact.update(
        match.group(0).lower().strip()
        for match in _EXPLICIT_ID.finditer(question or "")
    )
    exact.update(phrase.lower().strip() for phrase in _QUOTED.findall(question or ""))
    return tokens, {item for item in exact if item}


def _is_active_condition(record: EvidenceRecord) -> bool:
    normalized_type = re.sub(r"[^a-z]", "", record.resource_type.lower())
    body = _DATE_PREFIX.sub("", record.text).strip().lower()
    is_condition = normalized_type == "condition" or body.startswith("condition:")
    return is_condition and "status: active" in body


def _ranked_records(
    records: Sequence[EvidenceRecord],
    question: str,
    *,
    recent_core_limit: int = _RECENT_CLINICAL_CORE_LIMIT,
) -> list[tuple[EvidenceRecord, str]]:
    if recent_core_limit < 0:
        raise ValueError("recent_core_limit cannot be negative")
    query_tokens, exact_terms = _query_features(question)

    def features(record: EvidenceRecord) -> tuple[int, int]:
        title = str(record.metadata.get("title") or "")
        text = f"{record.resource_type} {title} {record.text}"
        ordered_record_tokens = [token.lower() for token in _QUERY_TOKEN.findall(text)]
        record_tokens = _normalized_terms(text) | _acronym_terms(text)

        def exact_match(term: str) -> bool:
            term_tokens = [token.lower() for token in _QUERY_TOKEN.findall(term)]
            if not term_tokens:
                return False
            width = len(term_tokens)
            return any(
                ordered_record_tokens[index : index + width] == term_tokens
                for index in range(len(ordered_record_tokens) - width + 1)
            )

        exact = int(any(exact_match(term) for term in exact_terms))
        overlap = len(query_tokens & record_tokens)
        return exact, overlap

    def recency(record: EvidenceRecord) -> int:
        # Prefer clinical_date: an administrative record_date (e.g. a Condition's dateCreated
        # audit fallback) must not outrank a genuinely recent clinical event.
        try:
            return int((record.clinical_date or record.date or "").replace("-", ""))
        except ValueError:
            return 0

    def rank_key(record: EvidenceRecord) -> tuple[int, int, int, str]:
        return (
            -features(record)[1],
            -recency(record),
            -record.source_priority,
            record.stable_id,
        )

    mandatory = [(record, "mandatory") for record in records if record.mandatory]
    remaining = [record for record in records if not record.mandatory]
    exact = [record for record in remaining if features(record)[0]]
    exact_ids = {record.stable_id for record in exact}
    rest = [record for record in remaining if record.stable_id not in exact_ids]
    relevant = [record for record in rest if features(record)[1] > 0]
    relevant_ids = {record.stable_id for record in relevant}
    rest = [record for record in rest if record.stable_id not in relevant_ids]
    # Querystore's ranked search (BM25/semantic) is a second, independent relevance signal that
    # can surface a paraphrase the local keyword ranker above misses. Additive, never a
    # replacement: unioned in above recent_core, below the local exact/relevant matches.
    querystore_ranked = sorted(
        (record for record in rest if record.querystore_rank is not None),
        key=lambda record: record.querystore_rank,
    )
    querystore_ranked_ids = {record.stable_id for record in querystore_ranked}
    rest = [record for record in rest if record.stable_id not in querystore_ranked_ids]
    # Shared-slice guarantee: a record querystore's context slice selected (typed-complete,
    # recency anchor, similarity, panel completion) is never zero-relevance, even when the
    # local lexical ranker sees no overlap — the slice IS the selection contract.
    slice_selected = [record for record in rest if record.slice_tier]
    slice_selected_ids = {record.stable_id for record in slice_selected}
    rest = [record for record in rest if record.stable_id not in slice_selected_ids]
    # When the shared slice served this turn, recency inclusion is its recency_anchor tier's
    # job (temporal-gated per the roadmap) — the local always-on recent-core heuristic yields,
    # so a non-temporal question no longer pulls recent-but-unrelated records into the prompt.
    slice_active = any(record.slice_tier for record in records)
    recent_candidates = (
        []
        if slice_active
        else [
            record
            for record in rest
            if record.date and record.resource_type.lower() != "knowledgereference"
        ]
    )
    recent_candidates.sort(
        key=lambda record: (
            -int(_is_active_condition(record)),
            -recency(record),
            -record.source_priority,
            record.stable_id,
        )
    )
    recent = recent_candidates[:recent_core_limit]
    recent_ids = {record.stable_id for record in recent}
    rest = [record for record in rest if record.stable_id not in recent_ids]
    chart_kb = [
        record
        for record in rest
        if record.resource_type == "KnowledgeReference"
        and bool(record.metadata.get("chart_kb_match"))
    ]
    chart_kb_ids = {record.stable_id for record in chart_kb}
    rest = [record for record in rest if record.stable_id not in chart_kb_ids]
    zero_relevance = list(rest)
    exact.sort(key=rank_key)
    relevant.sort(key=rank_key)
    slice_selected.sort(key=rank_key)
    return (
        mandatory
        + [(record, "exact_match") for record in exact]
        + [(record, "meaningful_overlap") for record in relevant]
        + [(record, "querystore_ranked") for record in querystore_ranked]
        + [(record, f"slice_{record.slice_tier}") for record in slice_selected]
        + [
            (
                record,
                "active_condition" if _is_active_condition(record) else "recent_core",
            )
            for record in recent
        ]
        + [(record, "chart_kb_guideline") for record in chart_kb]
        + [(record, "zero_relevance") for record in zero_relevance]
    )


async def select_context(
    ledger: EvidenceLedger,
    *,
    question: str,
    model: str,
    budget: ContextBudget,
    counter: TokenCounter,
    fixed_text: str = "",
    input_measure: Optional[Callable[[str], Awaitable[int]]] = None,
    recent_core_limit: int = _RECENT_CLINICAL_CORE_LIMIT,
) -> ContextView:
    if budget.input_limit <= 0:
        raise InsufficientContextError(
            "Reserved output tokens consume the entire context window.",
            required_ids=tuple(
                record.stable_id for record in ledger.records if record.mandatory
            ),
        )

    ranked = _ranked_records(
        ledger.records, question, recent_core_limit=recent_core_limit
    )
    zero_relevance_ids = {
        record.stable_id for record, reason in ranked if reason == "zero_relevance"
    }
    eligible = [
        (record, reason) for record, reason in ranked if reason != "zero_relevance"
    ]
    ranked_reasons = {record.stable_id: reason for record, reason in eligible}
    source_indices = {
        id(record): index for index, record in enumerate(ledger.records, 1)
    }

    def canonical(records: Sequence[EvidenceRecord]) -> list[EvidenceRecord]:
        return sorted(records, key=lambda item: source_indices[id(item)])

    all_patient_ids = {
        record.stable_id
        for record in ledger.records
        if not _is_supplemental_record(record)
    }

    def has_all_patient_records(records: Sequence[EvidenceRecord]) -> bool:
        if not all_patient_ids:
            return True
        included_set = {record.stable_id for record in records}
        return all_patient_ids <= included_set

    def render_selected(records: Sequence[EvidenceRecord]) -> str:
        ordered = canonical(records)
        rendered = ledger.preamble + _render_records(
            ordered, [source_indices[id(record)] for record in ordered]
        )
        return _tag_chart_text(rendered, has_all_patient_records(ordered))

    async def measure(chart: str) -> int:
        candidate_input = fixed_text + ("\n" if fixed_text and chart else "") + chart
        return (
            await input_measure(chart)
            if input_measure is not None
            else await counter.count(model, candidate_input)
        )

    all_eligible_records = canonical([record for record, _reason in eligible])
    all_eligible_chart = render_selected(all_eligible_records)
    all_eligible_tokens: Optional[int] = None
    if not zero_relevance_ids:
        full_chart = _tag_chart_text(ledger.render(), True)
        full_tokens = await measure(full_chart)
        if full_tokens <= budget.input_limit:
            return ContextView(
                records=ledger.records,
                record_indices=tuple(range(1, len(ledger.records) + 1)),
                mode="full",
                included=tuple(
                    IncludedRecord(record.stable_id, "full_context")
                    for record in ledger.records
                ),
                excluded=(),
                input_tokens=full_tokens,
                input_limit=budget.input_limit,
                original_text=full_chart,
                preamble=ledger.preamble,
                patient_complete=True,
            )
        if str(full_chart) == str(all_eligible_chart):
            all_eligible_tokens = full_tokens
    elif recent_core_limit >= _RECENT_CLINICAL_CORE_LIMIT:
        # When the full patient chart plus eligible supplemental references fits within
        # the input budget, retain every patient record so messages[0] stays 100%
        # question-invariant across single-turn and multi-turn queries on that patient
        # while still excluding zero-relevance supplemental KB articles.
        zero_relevance_supp_ids = {
            record.stable_id
            for record in ledger.records
            if record.stable_id in zero_relevance_ids and _is_supplemental_record(record)
        }
        full_patient_records = [
            record
            for record in ledger.records
            if record.stable_id not in zero_relevance_supp_ids
        ]
        if len(full_patient_records) > len(all_eligible_records):
            if not zero_relevance_supp_ids:
                full_chart = _tag_chart_text(ledger.render(), True)
                full_tokens = await measure(full_chart)
                if full_tokens <= budget.input_limit:
                    return ContextView(
                        records=ledger.records,
                        record_indices=tuple(range(1, len(ledger.records) + 1)),
                        mode="full",
                        included=tuple(
                            IncludedRecord(record.stable_id, "full_context")
                            for record in ledger.records
                        ),
                        excluded=(),
                        input_tokens=full_tokens,
                        input_limit=budget.input_limit,
                        original_text=full_chart,
                        preamble=ledger.preamble,
                        patient_complete=True,
                    )
            else:
                full_patient_chart = render_selected(full_patient_records)
                full_patient_tokens = await measure(full_patient_chart)
                if full_patient_tokens <= budget.input_limit:
                    return ContextView(
                        records=tuple(full_patient_records),
                        record_indices=tuple(
                            source_indices[id(record)]
                            for record in full_patient_records
                        ),
                        mode="selected",
                        included=tuple(
                            IncludedRecord(
                                record.stable_id,
                                ranked_reasons.get(
                                    record.stable_id, "full_patient_chart"
                                ),
                            )
                            for record in full_patient_records
                        ),
                        excluded=tuple(
                            ExcludedRecord(record.stable_id, "zero_relevance")
                            for record in ledger.records
                            if record.stable_id in zero_relevance_supp_ids
                        ),
                        input_tokens=full_patient_tokens,
                        input_limit=budget.input_limit,
                        preamble=ledger.preamble,
                        patient_complete=True,
                    )

    if all_eligible_tokens is None:
        all_eligible_tokens = await measure(all_eligible_chart)

    if all_eligible_tokens <= budget.input_limit:
        return ContextView(
            records=tuple(all_eligible_records),
            record_indices=tuple(
                source_indices[id(record)] for record in all_eligible_records
            ),
            mode="selected",
            included=tuple(
                IncludedRecord(record.stable_id, ranked_reasons[record.stable_id])
                for record in all_eligible_records
            ),
            excluded=tuple(
                ExcludedRecord(record.stable_id, "zero_relevance")
                for record in ledger.records
                if record.stable_id in zero_relevance_ids
            ),
            input_tokens=all_eligible_tokens,
            input_limit=budget.input_limit,
            preamble=ledger.preamble,
            patient_complete=has_all_patient_records(all_eligible_records),
        )

    protected_slice_tiers = {"exact", "typed", "panel"}

    def is_protected(record: EvidenceRecord, reason: str) -> bool:
        return (
            reason in {"mandatory", "exact_match"}
            or record.slice_tier in protected_slice_tiers
        )

    protected = [record for record, reason in eligible if is_protected(record, reason)]
    protected = canonical(protected)
    protected_tokens = await measure(render_selected(protected))
    if protected_tokens > budget.input_limit:
        raise InsufficientContextError(
            "Required mandatory, exact, typed-complete, or panel evidence exceeds "
            "the exact model input budget.",
            required_ids=tuple(record.stable_id for record in protected),
        )

    optional = [
        record for record, reason in eligible if not is_protected(record, reason)
    ]
    selected = list(protected)
    current_tokens = protected_tokens
    available_tokens = budget.input_limit - protected_tokens
    rendered_records = tuple(
        _render_records((record,), (source_indices[id(record)],)) for record in optional
    )
    count_records = getattr(counter, "count_records", None)
    if callable(count_records):
        record_cost_values = await count_records(model, rendered_records)
    else:
        # Custom test/debug counters retain a correct fallback. Product profiles use
        # RouterTokenCounter.count_records, which is one batched tokenizer request.
        record_cost_values = tuple(
            await asyncio.gather(
                *(counter.count(model, rendered) for rendered in rendered_records)
            )
        )
    if len(record_cost_values) != len(optional) or any(
        not isinstance(cost, int) or cost < 0 for cost in record_cost_values
    ):
        raise ContextSourceError(
            "tokenization_unavailable",
            "Exact record tokenizer returned invalid record costs.",
            source="selector",
        )
    costs = {
        record.stable_id: max(1, cost)
        for record, cost in zip(optional, record_cost_values)
    }
    unit_budget = available_tokens
    for _attempt in range(_MAX_CONTEXT_FIT_ATTEMPTS):
        remaining_units = unit_budget
        packed: list[EvidenceRecord] = []
        used_units = 0
        for record in optional:
            cost = costs[record.stable_id]
            if cost <= remaining_units:
                packed.append(record)
                remaining_units -= cost
                used_units += cost

        if not packed:
            break
        trial_records = canonical(protected + packed)
        trial_tokens = await measure(render_selected(trial_records))
        if trial_tokens <= budget.input_limit:
            selected = trial_records
            current_tokens = trial_tokens
            break

        # A boundary-sensitive tokenizer should not let one underestimated record
        # strand smaller evidence behind it. Confirm the first ranked candidate alone;
        # if it cannot fit, exclude it from subsequent bounded packing attempts.
        first_record = packed[0]
        singleton_tokens = (
            trial_tokens
            if len(packed) == 1
            else await measure(render_selected(protected + [first_record]))
        )
        if singleton_tokens > budget.input_limit:
            costs[first_record.stable_id] = available_tokens + 1
            continue

        trial_variable_tokens = max(1, trial_tokens - protected_tokens)
        adjusted_budget = int(
            unit_budget
            * (available_tokens / trial_variable_tokens)
            * _CONTEXT_FIT_BACKOFF_RATIO
        )
        unit_budget = min(unit_budget - 1, used_units - 1, adjusted_budget)
        if unit_budget <= 0:
            break

    selected_ids = {record.stable_id for record in selected}
    excluded_reasons = {
        record.stable_id: "zero_relevance"
        for record in ledger.records
        if record.stable_id in zero_relevance_ids
    }
    for record, reason in eligible:
        if record.stable_id not in selected_ids:
            excluded_reasons[record.stable_id] = f"token_budget_after_{reason}"

    excluded = tuple(
        ExcludedRecord(record.stable_id, excluded_reasons[record.stable_id])
        for record in ledger.records
        if record.stable_id in excluded_reasons
    )

    return ContextView(
        records=tuple(selected),
        record_indices=tuple(source_indices[id(record)] for record in selected),
        mode="selected",
        included=tuple(
            IncludedRecord(record.stable_id, ranked_reasons[record.stable_id])
            for record in selected
        ),
        excluded=excluded,
        input_tokens=current_tokens,
        input_limit=budget.input_limit,
        preamble=ledger.preamble,
        patient_complete=has_all_patient_records(selected),
    )
