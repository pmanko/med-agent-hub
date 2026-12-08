"""Deterministic temporal grounding for the synthesis evidence (P0 anchor + P1 series).

The synth fabricates dates/trends because it eyeballs the chart. Here we parse the serialized
chart text server-side and emit a compact block the synth REPORTS from instead of deriving:
  - a reference-date ANCHOR line (the simulated "now") so "recent"/"most recent" are defined;
  - per-concept numeric SERIES sorted oldest->newest, with most-recent value+date, range, the
    data window, and a trend direction ONLY when >=2 points exist (the no-trend-from-one-point guard).
All relative to the resolved anchor. Pure functions; no LLM, no I/O. Grounded in the real chart
format (chartsearchai PatientChartSerializer): `[N] (YYYY-MM-DD) <Class> — <concept>: <value> <unit>`.
"""
from __future__ import annotations

import calendar
import datetime as _dt
import json
import re
import unicodedata
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

# A record line is `[N] <rest>`; the date `(YYYY-MM-DD)` is present only on the FIRST line of a
# same-date run (the serializer run-length-compresses it — e.g. Ellcky keeps 8/276 dates), so it is
# parsed as an OPTIONAL prefix and carried forward to the dateless follow-ons.
_REC_RE = re.compile(r"^\[(\d+)\]\s*(.*)$")
_DATE_PREFIX_RE = re.compile(r"^\((\d{4}-\d{2}-\d{2})\)\s*(.*)$")
_DATE_RE = re.compile(r"\((\d{4}-\d{2}-\d{2})\)")
_ISO_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_ISO_TOKEN_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_UNICODE_HYPHEN = "\u2010\u2011\u2012\u2013\u2014\u2015\u2212\ufe58\ufe63\uff0d"
_NON_ASCII_ISO_TOKEN_RE = re.compile(
    rf"\b\d{{4}}[{_UNICODE_HYPHEN}]\d{{2}}[{_UNICODE_HYPHEN}]\d{{2}}\b"
)
_TRUNCATED_ISO_TOKEN_RE = re.compile(r"\b\d{4}-\d{1,2}\b(?!-)")
_DOUBLE_SEPARATOR_DATE_RE = re.compile(
    r"\b\d{4}\s*[-_/]\s*\d{1,2}\s*[-_/]{2,}\s*\d{1,4}\b"
)
_BRACKETED_DATE_RE = re.compile(r"\b\d{4}\s*[-_/]\s*\d{1,2}\s*[-_/]\s*\[[^\]\s]{1,8}\]")
_DATE_LIKE_RE = re.compile(
    r"(?<![\w])[\d\u0660-\u0669\u0966-\u096f]{1,4}\s*[-_/]\s*"
    r"[\d\u0660-\u0669\u0966-\u096f]{1,2}\s*[-_/]\s*"
    r"[\d\u0660-\u0669\u0966-\u096f]{1,4}(?![\w])"
)
_DATE_ID_TOKEN_RE = re.compile(r"\bD\d{4}_\d{2}_\d{2}\b")
_LEADING_NUM_RE = re.compile(r"^([+-]?\d+(?:\.\d+)?)\s*(.*)$")
_TRAJECTORY_SUFFIX_RE = re.compile(
    r"\s*\((?:initial\s+(?P<init_val>[+-]?\d+(?:\.\d+)?)\s+on\s+(?P<init_date>\d{4}-\d{2}-\d{2})"
    r"(?:.*?;\s*range\s+(?P<min_val>[+-]?\d+(?:\.\d+)?)(?:\s+on\s+(?P<min_date>\d{4}-\d{2}-\d{2}))?"
    r"\s+to\s+(?P<max_val>[+-]?\d+(?:\.\d+)?)(?:\s+on\s+(?P<max_date>\d{4}-\d{2}-\d{2}))?)?\b.*|"
    r"recorded\s+\d{4}-\d{2}-\d{2},\s*n=1)\)\s*$"
)
_NUMBER_TOKEN_RE = re.compile(r"(?<![\[\d.-])([+-]?\d+(?:\.\d+)?)(?![\]\d.-])")
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+|\n+")
_DELTA_PREFIX_RE = re.compile(
    r"(?:\b(?:(?:loss|gain|drop|decrease|increase|change|difference|reduction|fall|rise|decline)"
    r"\s+of|by)\s+(?:about\s+|approximately\s+|~\s*)?|"
    r"\b(?:below|above|under|over|(?:less|more|greater|fewer|higher|lower)\s+than|at\s+(?:least|most)|up\s+to)"
    r"\s+(?:the\s+|a\s+|an\s+)?(?:(?:normal|typical|target|reference|standard|recommended)\s+)?(?:(?:threshold|limit|cutoff|bound)\s+of\s+)?|"
    r"[<>≤≥]=?\s*)$",
    re.I,
)
_UPCOMING_RE = re.compile(
    r"\b(upcoming|future|next|scheduled|appointment|follow-?up|return visit)\b", re.I
)
_FUTURE_EVENT_PATTERN = r"(?:appointment|visit|follow-?up|return[- ]visit)"
_FUTURE_DATE_PREFIX_RE = re.compile(
    rf"(?:\b(?:(?:next|upcoming|future)\s+)+{_FUTURE_EVENT_PATTERN}(?:\s+date)?\b"
    rf"(?:\s+(?:is|will be|on|for))?|"
    rf"\b{_FUTURE_EVENT_PATTERN}(?:\s+date)?\b\s+is\s+scheduled\s+for|"
    rf"(?:\bhas\s+(?:a\s+)?|^\s*(?:(?:the|a)\s+)?)"
    rf"scheduled\s+{_FUTURE_EVENT_PATTERN}(?:\s+date)?\b"
    rf"(?:\s+(?:is|will be|on|for))?)\s*$",
    re.I,
)
_FUTURE_DATE_SUFFIX_RE = re.compile(
    rf"^\s*(?:(?:is|will be)\s+)?(?:the\s+)?"
    rf"(?:(?:next|upcoming|future)\s+)+{_FUTURE_EVENT_PATTERN}\b",
    re.I,
)
_NO_UPCOMING_RE = re.compile(
    r"\b(no|none|not|without|does not|doesn't|isn't|not documented|no documented)"
    r"\b.{0,90}\b(upcoming|future|next|appointment|follow-?up|return visit)\b",
    re.I,
)
_CITATION_SEQUENCE_RE = re.compile(r"(?:\s*,?\s*\[\d+\])+", re.I)
_SAFE_NO_UPCOMING_CLAIM_RE = re.compile(
    r"(?:(?:the )?(?:record|chart) (?:does not|doesn't) (?:show|document) any|no) "
    r"(?:upcoming|future) (?:appointments?|visits?)"
    r"(?: (?:are )?(?:documented|shown))?"
    r"(?:; (?:all listed (?:return[- ]visit|appointment|follow-?up) dates|"
    r"all scheduled (?:return[- ]visits?|appointments?|follow-?ups?)) are "
    r"(?:in the )?(?:past|historical))?[.!]?",
    re.I,
)
_LAST_VISIT_RE = re.compile(
    r"\b(last|most recent|latest)\b.{0,30}\b(visit|encounter)\b", re.I
)
_VISIT_ASSERTION_NEGATION_RE = re.compile(
    r"^\s*(?:(?:is|was|remains)\s+)?(?:not documented|not available|unknown|none)\b",
    re.I,
)
_VISIT_DATE_RELATION_NEGATION_RE = re.compile(
    r"^\s*(?:\[\d+\]\s*)?(?:(?:is|was)\s+not(?:\s+(?:on|at|dated|the\s+date\s+of\s+the))?|"
    r"did\s+not\s+occur(?:\s+on)?)\s*$",
    re.I,
)
_TREND_RE = re.compile(
    r"\b(trend|changed|change|increas(?:e|ed|ing)|decreas(?:e|ed|ing)|declin(?:e|ed|ing)|"
    r"improv(?:e|ed|ing)|worsen(?:ed|ing)?|gain(?:ed|ing)?|growing|growth|lost|losing|rising|falling)\b",
    re.I,
)
_UP_WORD_RE = re.compile(
    r"\b(increas(?:e|ed|ing)|gain(?:ed|ing)?|growing|rose|rising|up|higher|improv(?:e|ed|ing))\b",
    re.I,
)
_DOWN_WORD_RE = re.compile(
    r"\b(decreas(?:e|ed|ing)|declin(?:e|ed|ing)|lost|losing|fell|falling|down|lower|worsen(?:ed|ing)?)\b",
    re.I,
)
_NEGATED_UP_RE = re.compile(
    r"\b(not|no|isn't|is not|wasn't|was not)\b.{0,20}\b(gain(?:ed|ing)?|growing|increas(?:e|ed|ing))\b",
    re.I,
)
_WINDOW_RE = re.compile(
    r"\b(past|last)\s+(year|12\s+months?|6\s+months?|six\s+months?)\b", re.I
)
_CONCEPT_STOP_TOKENS = {
    "and",
    "the",
    "for",
    "with",
    "from",
    "into",
    "past",
    "last",
    "year",
    "years",
    "month",
    "months",
    "date",
    "dated",
    "time",
    "times",
    "number",
    "count",
    "counts",
    "value",
    "values",
    "measurement",
    "measurements",
    "current",
    "recent",
    "most",
    "latest",
}

# Record classes whose date is NOT a clinical visit: an administrative enrollment (a Program) carries
# its enrollment date, which can post-date the last actual visit (Aloice's TB Program "enrolled"
# 2026-05-20 when the last clinical visit was 2026-01-07). These are labeled, never reported as a visit.
_ADMIN_CLASSES = {"Program"}
_ENCOUNTER_CLASSES = {"encounter", "visit"}

# chart_serializer marks a record whose querystore dateKind is not clinical_event with a trailing
# "[administrative]" / "[unknown]" — a per-record signal, unlike the class-name-based _ADMIN_CLASSES
# above (Patient, Condition-without-encounter, etc. all share this without a dedicated class name).
_DATE_KIND_MARKER_RE = re.compile(r"\s*\[(administrative|unknown)]\s*$")


def _is_admin_event(event: Dict[str, Any]) -> bool:
    """True when an event's date must be excluded from clinical-date reasoning: either its class
    is a known non-visit administrative type (Program), or chart_serializer's per-record dateKind
    marker says so."""
    return event.get("cls") in _ADMIN_CLASSES or not event.get("is_clinical_event", True)


def is_safe_no_upcoming_claim(value: str) -> bool:
    """Return whether the entire value is the bounded deterministic no-upcoming claim."""
    normalized = _CITATION_SEQUENCE_RE.sub("", (value or "").strip())
    normalized = re.sub(r"\s+([.;!?])", r"\1", " ".join(normalized.split()))
    return bool(_SAFE_NO_UPCOMING_CLAIM_RE.fullmatch(normalized))


def _parse_iso_date(value: Optional[str]) -> Optional[_dt.date]:
    if not value or not _ISO_RE.fullmatch(str(value)):
        return None
    try:
        return _dt.date.fromisoformat(str(value))
    except ValueError:
        return None


def _date_id(value: Optional[str]) -> Optional[str]:
    return (
        f"D{value.replace('-', '_')}" if value and _parse_iso_date(str(value)) else None
    )


def _shift_months(date: _dt.date, months: int) -> _dt.date:
    month_index = date.year * 12 + (date.month - 1) + months
    year, month0 = divmod(month_index, 12)
    month = month0 + 1
    day = min(date.day, calendar.monthrange(year, month)[1])
    return _dt.date(year, month, day)


def _add_date_role(
    roles_by_date: Dict[str, set], value: Optional[str], role: str
) -> None:
    if value and _parse_iso_date(str(value)):
        roles_by_date.setdefault(str(value), set()).add(role)


def _date_ledger_entry(
    value: str, roles: set, reference_date: Optional[str]
) -> Dict[str, Any]:
    date = _parse_iso_date(value)
    ref = _parse_iso_date(reference_date)
    if not date:
        return {"date_id": _date_id(value), "iso": value}
    return {
        "date_id": _date_id(value),
        "iso": value,
        "year": date.year,
        "month": date.month,
        "month_name": calendar.month_name[date.month],
        "day": date.day,
        "relation_to_reference": _relation_to_anchor(value, reference_date),
        "days_from_reference": (date - ref).days if ref else None,
    }


def _date_ledger(
    roles_by_date: Dict[str, set], reference_date: Optional[str]
) -> List[Dict[str, Any]]:
    return [
        _date_ledger_entry(value, roles, reference_date)
        for value, roles in sorted(roles_by_date.items(), reverse=True)
    ]


_NON_PATIENT_RECORD_RE = re.compile(
    r"^(?:KnowledgeReference\b|Drug reference\b|Safety finding\b|Active drug order:)",
    re.I,
)


def _record_class(body: str) -> str:
    """The leading class token of a record body: 'Finding — Weight: 41' -> 'Finding';
    'Program: TB Program...' -> 'Program'; 'Drug order: Lamivudine' -> 'Drug order'."""
    head = body.split(" — ", 1)[0]
    head = head.split(":", 1)[0]
    return head.strip()


def parse_events(chart: str) -> List[Dict[str, Any]]:
    """One {date, cls, body, is_clinical_event} per record line, carrying the run-leader's date
    forward to dateless follow-ons (run-length compression). cls types the event for the timeline
    (Finding / Test / Assessment / Drug order / Program / ...). is_clinical_event is False when
    chart_serializer's trailing "[administrative]"/"[unknown]" marker is present (stripped from
    body before cls/text are derived); True otherwise, including for sources that never emit the
    marker at all."""
    out: List[Dict[str, Any]] = []
    last_date: Optional[str] = None
    for line in (chart or "").splitlines():
        m = _REC_RE.match(line.strip())
        if not m:
            continue
        body = m.group(2)
        dm = _DATE_PREFIX_RE.match(body)
        if dm:
            last_date = dm.group(1)
            body = dm.group(2)
        elif _NON_PATIENT_RECORD_RE.match(body):
            last_date = None
            continue
        if last_date is None:
            continue
        is_clinical_event = True
        marker = _DATE_KIND_MARKER_RE.search(body)
        if marker:
            is_clinical_event = False
            body = _DATE_KIND_MARKER_RE.sub("", body)
        out.append(
            {
                "index": int(m.group(1)),
                "date": last_date,
                "cls": _record_class(body),
                "body": body,
                "is_clinical_event": is_clinical_event,
            }
        )
    return out


def resolve_anchor(
    anchor: Optional[str], chart: str, *, timezone_name: Optional[str] = None
) -> Optional[str]:
    """Resolve the reference 'now' (ISO date).
       - None / 'latest_record' -> the max date of a CLINICAL record (administrative enrollments are
         excluded — a Program can post-date the last visit and must not define 'now');
       - 'wall_clock' -> today's date (real clock);
       - an explicit 'YYYY-MM-DD' -> itself.
    Returns None when latest_record is requested but the chart has no dates."""
    mode = (anchor or "latest_record").strip()
    if mode == "wall_clock":
        if timezone_name:
            return _dt.datetime.now(ZoneInfo(timezone_name)).date().isoformat()
        return _dt.date.today().isoformat()
    if _ISO_RE.fullmatch(mode):
        return mode
    events = parse_events(chart)
    if events:
        clinical = [e["date"] for e in events if not _is_admin_event(e)]
        return max(clinical) if clinical else None
    dates = _DATE_RE.findall(chart or "")
    return max(dates) if dates else None


def _clean_concept(raw: str) -> str:
    """'Weight (kg), WT)' -> 'Weight'; 'CD4 count' -> 'CD4 count'; keeps 'CD4%'."""
    c = raw.strip()
    cut = c.find(" (")  # drop unit/synonym noise after the first ' ('
    if cut > 0:
        c = c[:cut]
    return c.rstrip(" ),").strip()


def parse_dated_observations(chart: str) -> List[Dict[str, Any]]:
    """Parse `[N] [(date)] <Class> — <concept>: <value> <unit>` lines into numeric observations:
    {index, date, concept, value, unit, raw}. The `(date)` appears only on the FIRST line of a
    same-date run (run-length compression) and is carried forward to the dateless follow-ons.
    Only rows whose value begins with a number (true numeric series) are kept — drug orders /
    Yes-No assessments are skipped. De-duplicated per (concept, date), keeping the first.
    """
    out: List[Dict[str, Any]] = []
    seen: set = set()
    last_date: Optional[str] = None
    for line in (chart or "").splitlines():
        m = _REC_RE.match(line.strip())
        if not m:
            continue
        index, rest = int(m.group(1)), m.group(2)
        dm = _DATE_PREFIX_RE.match(rest)
        if (
            dm
        ):  # run leader carries the date; same-date follow-ons drop it -> carry forward
            last_date = dm.group(1)
            rest = dm.group(2)
        elif _NON_PATIENT_RECORD_RE.match(rest):
            last_date = None
            continue
        date = last_date
        if date is None:
            continue  # record(s) before any dated line — no date to attribute
        if (
            _DATE_KIND_MARKER_RE.search(rest)
            or _record_class(rest).strip().lower() in _ADMIN_CLASSES
        ):
            continue
        if " — " in rest:
            rest = rest.split(" — ", 1)[1]
        if ":" not in rest:
            continue
        head, _, tail = rest.partition(":")
        value_text = tail.strip()
        if _ISO_RE.match(value_text):
            continue  # a date-valued obs (e.g. "Return visit date: 2006-05-18"), not a measurement
        nm = _LEADING_NUM_RE.match(value_text)
        if not nm:
            continue  # not a numeric obs
        concept = _clean_concept(head)
        if not concept:
            continue
        raw_unit = nm.group(2).strip()
        traj_match = _TRAJECTORY_SUFFIX_RE.search(raw_unit)
        unit = _TRAJECTORY_SUFFIX_RE.sub("", raw_unit).strip() if traj_match else raw_unit
        if traj_match and traj_match.group("init_val") and traj_match.group("init_date"):
            init_date = traj_match.group("init_date")
            init_val = float(traj_match.group("init_val"))
            latest_val = float(nm.group(1))
            init_key = (concept, init_date)
            if init_key not in seen:
                seen.add(init_key)
                out.append(
                    {
                        "index": index,
                        "date": init_date,
                        "concept": concept,
                        "value": init_val,
                        "unit": unit,
                        "raw": line.strip(),
                    }
                )
            for ext_val_s, ext_date_s in (
                (traj_match.group("min_val"), traj_match.group("min_date")),
                (traj_match.group("max_val"), traj_match.group("max_date")),
            ):
                if ext_val_s is None:
                    continue
                ext_val = float(ext_val_s)
                ext_date = ext_date_s or init_date
                if (ext_date == init_date and ext_val == init_val) or (
                    ext_date == date and ext_val == latest_val
                ):
                    continue
                ext_key = (concept, ext_date, ext_val)
                if ext_key not in seen:
                    seen.add(ext_key)
                    if ext_date != date:
                        seen.add((concept, ext_date))
                    out.append(
                        {
                            "index": index,
                            "date": ext_date,
                            "concept": concept,
                            "value": ext_val,
                            "unit": unit,
                            "raw": line.strip(),
                        }
                    )
        key = (concept, date)
        if key in seen and not (
            traj_match
            and traj_match.group("init_val")
            and traj_match.group("init_date") == date
        ):
            for existing in reversed(out):
                if (
                    existing.get("concept") == concept
                    and existing.get("date") == date
                    and existing.get("index") != index
                ):
                    existing.setdefault("extra_indices", []).append(index)
                    break
            continue
        seen.add(key)
        out.append(
            {
                "index": index,
                "date": date,
                "concept": concept,
                "value": float(nm.group(1)),
                "unit": unit,
                "raw": line.strip(),
            }
        )
    return out


def parse_dated_date_observations(chart: str) -> List[Dict[str, Any]]:
    """Parse date-valued observations such as `Return visit date: 2006-05-18`.

    These are not numeric series, but they are exactly the records models need for appointment
    and follow-up questions. The row's record date is the source date; `value_date` is the
    date documented by the observation."""
    out: List[Dict[str, Any]] = []
    seen: set = set()
    last_date: Optional[str] = None
    for line in (chart or "").splitlines():
        m = _REC_RE.match(line.strip())
        if not m:
            continue
        index, rest = int(m.group(1)), m.group(2)
        dm = _DATE_PREFIX_RE.match(rest)
        if dm:
            last_date = dm.group(1)
            rest = dm.group(2)
        elif _NON_PATIENT_RECORD_RE.match(rest):
            last_date = None
            continue
        source_date = last_date
        if source_date is None:
            continue
        cls = _record_class(rest)
        if _DATE_KIND_MARKER_RE.search(rest) or cls.strip().lower() in _ADMIN_CLASSES:
            continue
        if " — " in rest:
            rest = rest.split(" — ", 1)[1]
        if ":" not in rest:
            continue
        head, _, tail = rest.partition(":")
        value_text = tail.strip()
        dm_value = _ISO_TOKEN_RE.search(value_text)
        if not dm_value:
            continue
        concept = _clean_concept(head)
        if not concept:
            continue
        value_date = dm_value.group(0)
        key = (concept, source_date, value_date, index)
        if key in seen:
            continue
        seen.add(key)
        out.append(
            {
                "index": index,
                "date": source_date,
                "source_date": source_date,
                "value_date": value_date,
                "concept": concept,
                "cls": cls,
                "raw": line.strip(),
            }
        )
    return out


def _relation_to_anchor(date: str, anchor: Optional[str]) -> str:
    if not anchor:
        return "unknown"
    if date < anchor:
        return "past"
    if date > anchor:
        return "future"
    return "today"


def _point(o: Dict[str, Any]) -> Dict[str, Any]:
    pt: Dict[str, Any] = {
        "index": o.get("index"),
        "date": o.get("date"),
        "effective_date_id": _date_id(o.get("date")),
        "value": o.get("value"),
        "unit": o.get("unit") or "",
    }
    if o.get("extra_indices"):
        pt["extra_indices"] = list(o["extra_indices"])
    return pt


def _series_direction(first: float, last: float) -> str:
    if last > first:
        return "up"
    if last < first:
        return "down"
    return "flat"


def _summarize_events(
    events: List[Dict[str, Any]], date: str, *, include_summaries: bool = True
) -> Dict[str, Any]:
    same = [e for e in events if e.get("date") == date]
    out = {
        "date": date,
        "date_id": _date_id(date),
        "record_count": len(same),
        "indices": [e.get("index") for e in same if e.get("index") is not None],
        "classes": sorted({e.get("cls") for e in same if e.get("cls")}),
    }
    if include_summaries:
        out["summaries"] = [e.get("body") for e in same[:35] if e.get("body")]
    return out


def _extract_active_conditions_and_programs(
    events: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Return active Program, Condition/Diagnosis, and latest WHO stage records (most recent per concept)."""
    out: List[Dict[str, Any]] = []
    seen_keys: set = set()
    for e in events:
        cls = str(e.get("cls") or "").strip()
        cls_lower = cls.lower()
        body = str(e.get("body") or "").strip()
        body_lower = body.lower()
        if not body:
            continue
        is_active_program = cls == "Program" and "status: active" in body_lower
        is_active_condition = (
            cls_lower in {"condition", "diagnosis", "problem"}
            and not re.search(
                r"\bstatus:\s*(?:inactive|resolved|refuted|entered-in-error)\b",
                body_lower,
            )
            and not re.search(
                r":\s*(?:no|not|none|negative|without|absent|ruled out)\b",
                body_lower,
            )
        )
        is_who_stage = "current who hiv stage" in cls_lower or body_lower.startswith(
            "current who hiv stage:"
        )
        if not (is_active_program or is_active_condition or is_who_stage):
            continue
        label = body.split(":", 1)[-1].split(". ", 1)[0].strip().lower()
        key = (
            "who_stage" if is_who_stage else cls_lower,
            "who_stage" if is_who_stage else label,
        )
        if key in seen_keys:
            continue
        seen_keys.add(key)
        out.append(
            {
                "index": e.get("index"),
                "date": e.get("date"),
                "cls": cls,
                "summary": body,
            }
        )
    return out


_ORDER_DURATION_RE = re.compile(
    r"\bDuration:\s*(\d+(?:\.\d+)?)\s*(days?|weeks?|months?|years?)\b",
    re.I,
)
_ORDER_STOPPED_DATE_RE = re.compile(
    r"\b(?:Stopped|Ended|Expired):\s*(\d{4}-\d{2}-\d{2})\b",
    re.I,
)


def compute_order_end_date(
    order_date: Optional[str], body: str
) -> Tuple[Optional[str], Optional[str]]:
    """Compute ``(end_date_iso, duration_label)`` from an order line's explicit stop date or finite ``Duration:``."""
    text = str(body or "")
    stopped_match = _ORDER_STOPPED_DATE_RE.search(text)
    if stopped_match:
        return stopped_match.group(1), None
    dur_match = _ORDER_DURATION_RE.search(text)
    if not dur_match:
        return None, None
    raw_val, raw_unit = dur_match.group(1), dur_match.group(2)
    duration_label = f"{raw_val} {raw_unit}"
    start_dt = _parse_iso_date(str(order_date or "")[:10])
    if start_dt is None:
        return None, duration_label
    try:
        val = float(raw_val)
    except ValueError:
        return None, duration_label
    if val <= 0:
        return None, duration_label
    unit_low = raw_unit.lower()
    if unit_low.startswith("day"):
        end_dt = start_dt + _dt.timedelta(days=max(1, round(val)))
    elif unit_low.startswith("week"):
        end_dt = start_dt + _dt.timedelta(days=max(1, round(val * 7)))
    elif unit_low.startswith("month"):
        end_dt = _shift_months(start_dt, max(1, round(val)))
    elif unit_low.startswith("year"):
        end_dt = _shift_months(start_dt, max(1, round(val * 12)))
    else:
        return None, duration_label
    return end_dt.isoformat(), duration_label


def _classify_drug_order_status(
    order_date: Optional[str],
    body: str,
    reference_date: Optional[str],
) -> Tuple[str, Optional[str], Optional[str]]:
    """Return ``(status, end_date_iso, duration_label)`` for a drug order at ``reference_date``."""
    text = str(body or "")
    lower = text.lower()
    if "action: discontinue" in lower:
        return "discontinued", str(order_date or "")[:10] or None, None
    end_iso, duration_label = compute_order_end_date(order_date, text)
    ref_dt = _parse_iso_date(str(reference_date or "")[:10]) if reference_date else None
    end_dt = _parse_iso_date(end_iso) if end_iso else None
    if "no longer in force" in lower or "order status: stopped" in lower or "order status: expired" in lower:
        return "stopped", end_iso, duration_label
    if _ORDER_STOPPED_DATE_RE.search(text):
        if ref_dt is None or (end_dt is not None and end_dt <= ref_dt):
            return "stopped", end_iso, duration_label
    if end_dt is not None and ref_dt is not None and end_dt <= ref_dt:
        return "completed", end_iso, duration_label
    if end_dt is not None:
        return "active_until_end_date", end_iso, duration_label
    return "ongoing", None, duration_label


def _extract_medication_order_summary(
    events: List[Dict[str, Any]],
    reference_date: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Summarize per-medication order status neutrally with finite-duration completion and zero cross-class supersession."""
    raw_drug_events = [
        e for e in events if str(e.get("cls") or "") == "Drug order"
    ]
    if not raw_drug_events:
        return None

    def _drug_label(body: str) -> str:
        name = body.split(":", 1)[1] if ":" in body else body
        return name.split(". ", 1)[0].strip(" .")

    discontinued_dates: Dict[str, str] = {}
    new_drug_events: List[Dict[str, Any]] = []
    for e in raw_drug_events:
        body = str(e.get("body") or "")
        label = _drug_label(body)
        norm = label.lower()
        if not norm:
            continue
        if "action: discontinue" in body.lower():
            d_str = str(e.get("date") or "")
            if d_str and d_str > discontinued_dates.get(norm, ""):
                discontinued_dates[norm] = d_str
            continue
        new_drug_events.append(e)

    if not new_drug_events:
        return None

    ordered = sorted(
        new_drug_events,
        key=lambda e: (str(e.get("date") or ""), -(int(e.get("index") or 0))),
        reverse=True,
    )
    by_drug: Dict[str, List[Dict[str, Any]]] = {}
    for e in ordered:
        label = _drug_label(str(e.get("body") or ""))
        norm = label.lower()
        if norm:
            by_drug.setdefault(norm, []).append(e)

    active_orders: List[Dict[str, Any]] = []
    ended_orders: List[Dict[str, Any]] = []
    ref_iso = str(reference_date or "")[:10]

    for norm, group in by_drug.items():
        latest = group[0]
        body = str(latest.get("body") or "")
        order_date = str(latest.get("date") or "")
        label = _drug_label(body)
        status, end_iso, duration_label = _classify_drug_order_status(
            order_date, body, reference_date
        )
        disc_date = discontinued_dates.get(norm)
        if (
            disc_date
            and disc_date >= order_date
            and (not ref_iso or disc_date <= ref_iso)
        ):
            status = "discontinued"
            end_iso = disc_date

        item: Dict[str, Any] = {
            "index": latest.get("index"),
            "date": order_date,
            "drug": label,
            "status": status,
        }
        if duration_label:
            item["duration"] = duration_label
        if end_iso:
            item["end_date"] = end_iso

        if status in {"completed", "stopped", "discontinued"}:
            prior_dates = [
                str(prev.get("date") or "")
                for prev in group[1:]
                if prev.get("date") and str(prev.get("date")) != order_date
            ]
            if prior_dates:
                item["prior_order_dates"] = list(dict.fromkeys(prior_dates))[:6]
            ended_orders.append(item)
        else:
            active_orders.append(item)

    latest_date = max(str(e.get("date") or "") for e in new_drug_events)
    summary: Dict[str, Any] = {
        "latest_order_date": latest_date,
        "active_or_ongoing_orders": active_orders,
    }
    if ended_orders:
        summary["completed_or_ended_orders"] = ended_orders[:12]
    return summary


_CATEGORICAL_SERIES_CONCEPT_RE = re.compile(
    r"\b(?:adherence|stage|staging|hospitalized|complaints?|plan)\b", re.I
)


def _extract_categorical_series(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Build longitudinal summaries for repeated categorical clinical observations (e.g. past-week
    vs. last-month drug adherence, WHO staging, hospitalization status)."""
    by_concept: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        if _is_admin_event(e):
            continue
        cls_lower = str(e.get("cls") or "").strip().lower()
        if cls_lower in _ENCOUNTER_CLASSES or cls_lower in {
            "drug order",
            "test order",
            "condition",
            "program",
            "patient",
        }:
            continue
        body = str(e.get("body") or "").strip()
        if ":" not in body:
            continue
        concept, val = [part.strip() for part in body.split(":", 1)]
        if not concept or not val or len(val) > 60:
            continue
        if _ISO_RE.fullmatch(val) or re.match(
            r"^-?\d+(?:\.\d+)?(?:\s*[a-zA-Z%/^0-9._-]+)?$", val
        ):
            continue
        if not _CATEGORICAL_SERIES_CONCEPT_RE.search(concept):
            continue
        by_concept.setdefault(concept, []).append(
            {
                "date": str(e.get("date") or ""),
                "value": val,
                "index": e.get("index"),
            }
        )
    out: List[Dict[str, Any]] = []
    for concept, raw_pts in sorted(by_concept.items()):
        ordered = sorted(
            raw_pts, key=lambda p: (p["date"], -(int(p["index"] or 0)))
        )
        deduped: List[Dict[str, Any]] = []
        seen_date_val: set = set()
        for p in ordered:
            key = (p["date"], p["value"].lower())
            if key in seen_date_val:
                continue
            seen_date_val.add(key)
            deduped.append(p)
        distinct_dates = {p["date"] for p in deduped if p["date"]}
        if len(distinct_dates) < 2:
            continue
        counts: Dict[str, int] = {}
        for p in deduped:
            counts[p["value"]] = counts.get(p["value"], 0) + 1
        out.append(
            {
                "concept": concept,
                "n_points": len(deduped),
                "value_counts": counts,
                "most_recent": deduped[-1],
                "points": deduped,
            }
        )
    return out


def _clinical_encounter_events(events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Return only clinical records that explicitly represent an encounter or visit."""
    return [
        event
        for event in events
        if not _is_admin_event(event)
        and str(event.get("cls") or "").strip().lower() in _ENCOUNTER_CLASSES
    ]


def build_temporal_facts(
    chart: str, anchor: Optional[str], *, anchor_mode: Optional[str] = None
) -> Dict[str, Any]:
    """Build the deterministic JSON sidecar the model can parse for temporal inference."""
    reference_date = (
        resolve_anchor(anchor, chart)
        if (anchor and not _ISO_RE.fullmatch(anchor))
        else anchor
    )
    if reference_date is None:
        reference_date = resolve_anchor(None, chart)
    mode = anchor_mode or anchor or "latest_record"

    events = parse_events(chart)
    encounter_events = _clinical_encounter_events(events)
    encounter_dates = sorted({e["date"] for e in encounter_events}, reverse=True)
    clinical_events = [e for e in events if not _is_admin_event(e)]
    clinical_dates = sorted(
        {e["date"] for e in clinical_events}, reverse=True
    )
    admin_dates = sorted(
        {e["date"] for e in events if _is_admin_event(e)}, reverse=True
    )
    date_roles: Dict[str, set] = {}
    _add_date_role(date_roles, reference_date, "reference_date")
    ref_date = _parse_iso_date(reference_date)
    if ref_date:
        _add_date_role(
            date_roles,
            _shift_months(ref_date, -6).isoformat(),
            "past_6_months_window_start",
        )
        _add_date_role(
            date_roles,
            _shift_months(ref_date, -12).isoformat(),
            "past_12_months_window_start",
        )
    for e in events:
        role = "admin_record_date" if _is_admin_event(e) else "clinical_record_date"
        _add_date_role(
            date_roles,
            e.get("date"),
            role,
        )
        for body_iso in _ISO_TOKEN_RE.findall(str(e.get("body") or "")):
            _add_date_role(date_roles, body_iso, role)

    by_concept: Dict[str, List[Dict[str, Any]]] = {}
    observations = parse_dated_observations(chart)
    for o in observations:
        _add_date_role(date_roles, o.get("date"), "numeric_measurement_date")
        by_concept.setdefault(o["concept"], []).append(o)

    numeric_series: List[Dict[str, Any]] = []
    for concept, points in sorted(by_concept.items()):
        series = sorted(points, key=lambda o: o["date"])
        most_recent = series[-1]
        values = [o["value"] for o in series]
        trend_supported = len(series) >= 2
        direction = (
            _series_direction(series[0]["value"], most_recent["value"])
            if trend_supported
            else "none"
        )
        numeric_series.append(
            {
                "concept": concept,
                "points": [_point(o) for o in series],
                "n_points": len(series),
                "most_recent": _point(most_recent),
                "window": {
                    "start": series[0]["date"],
                    "start_date_id": _date_id(series[0]["date"]),
                    "end": most_recent["date"],
                    "end_date_id": _date_id(most_recent["date"]),
                },
                "range": {"min": min(values), "max": max(values)},
                "trend_supported": trend_supported,
                "direction": direction,
                "delta": (most_recent["value"] - series[0]["value"])
                if trend_supported
                else None,
            }
        )

    date_obs = parse_dated_date_observations(chart)
    for o in date_obs:
        _add_date_role(date_roles, o.get("source_date"), "date_observation_source_date")
        _add_date_role(date_roles, o.get("value_date"), "date_observation_value_date")
    return_visit_dates = [
        {
            "index": o.get("index"),
            "date": o.get("date"),
            "date_id": _date_id(o.get("date")),
            "source_date": o.get("source_date"),
            "source_date_id": _date_id(o.get("source_date")),
            "value_date": o.get("value_date"),
            "value_date_id": _date_id(o.get("value_date")),
            "concept": o.get("concept"),
            "cls": o.get("cls"),
            "relation_to_reference": _relation_to_anchor(
                o["value_date"], reference_date
            ),
        }
        for o in date_obs
        if "return visit" in o.get("concept", "").lower()
    ]

    appointment_terms = (
        "appointment",
        "return visit",
        "follow-up",
        "follow up",
        "scheduled visit",
    )
    all_candidates = [
        {
            "index": o.get("index"),
            "source_date": o.get("source_date"),
            "source_date_id": _date_id(o.get("source_date")),
            "date": o.get("value_date"),
            "date_id": _date_id(o.get("value_date")),
            "concept": o.get("concept"),
            "source_type": "date_observation",
            "status": "candidate",
            "relation_to_reference": _relation_to_anchor(
                o.get("value_date", ""), reference_date
            ),
        }
        for o in date_obs
        if any(term in o.get("concept", "").lower() for term in appointment_terms)
    ]
    candidates_by_relation = {
        rel: [c for c in all_candidates if c["relation_to_reference"] == rel]
        for rel in ("past", "today", "future", "unknown")
    }
    candidates_by_relation["all"] = all_candidates
    ledger = _date_ledger(date_roles, reference_date)

    return {
        "date_output_contract": {
            "copy_dates_verbatim_from_date_ledger": True,
            "date_id_format": "DYYYY_MM_DD",
            "do_not_reformat_dates": True,
        },
        "date_ledger": ledger,
        "anchor_mode": mode,
        "reference_date": reference_date,
        "reference_date_id": _date_id(reference_date),
        "last_clinical_encounter": (
            _summarize_events(encounter_events, encounter_dates[0])
            if encounter_dates
            else None
        ),
        "latest_clinical_activity": (
            _summarize_events(clinical_events, clinical_dates[0])
            if clinical_dates
            else None
        ),
        "active_conditions_and_programs": _extract_active_conditions_and_programs(
            events
        ),
        "latest_medication_orders": _extract_medication_order_summary(
            events, reference_date
        ),
        "clinical_dates": [
            _summarize_events(events, d, include_summaries=False)
            for d in clinical_dates
        ],
        "admin_dates": [
            _summarize_events(
                [e for e in events if _is_admin_event(e)],
                d,
                include_summaries=False,
            )
            for d in admin_dates
        ],
        "numeric_series": numeric_series,
        "return_visit_dates": return_visit_dates,
        "appointment_candidates": candidates_by_relation,
        # The answer rules read the records; render_temporal_facts never shows them to a model.
        "records": [
            {
                "index": e["index"],
                "date": e["date"],
                "cls": e["cls"],
                "body": e["body"],
                "clinical": e["is_clinical_event"],
            }
            for e in events
        ],
    }


def _format_index_runs(indices: List[Any]) -> str:
    """Losslessly compress integer record indices into compact run notation (e.g. ``'[1..52]'``)."""
    clean = sorted({int(i) for i in (indices or []) if isinstance(i, int)})
    if not clean:
        return "[]"
    runs: List[str] = []
    start = prev = clean[0]
    for val in clean[1:]:
        if val == prev + 1:
            prev = val
            continue
        runs.append(f"{start}..{prev}" if prev > start + 1 else (f"{start},{prev}" if prev > start else str(start)))
        start = prev = val
    runs.append(f"{start}..{prev}" if prev > start + 1 else (f"{start},{prev}" if prev > start else str(start)))
    return "[" + ",".join(runs) + "]"


def _compact_event_summary_for_prompt(
    summary: Optional[Dict[str, Any]],
    *,
    days_by_iso: Optional[Mapping[str, Any]] = None,
    include_summaries: bool = True,
) -> Optional[Dict[str, Any]]:
    """Keep date/order/citation affordances losslessly without verbose class or date_id mirrors."""
    if not isinstance(summary, dict):
        return summary
    date_iso = summary.get("date")
    out: Dict[str, Any] = {
        "date": date_iso,
        "n": summary.get("record_count"),
    }
    if days_by_iso and date_iso in days_by_iso:
        out["days_from_ref"] = days_by_iso[date_iso]
    indices = summary.get("indices")
    if indices:
        out["span"] = _format_index_runs(list(indices))
    summaries = summary.get("summaries")
    if include_summaries and summaries:
        out["highlights"] = [
            str(s).split(". ", 1)[0].strip() for s in summaries[:8] if str(s).strip()
        ]
    return out


def _format_compact_series_point(
    pt: Mapping[str, Any], *, include_unit: bool = False
) -> str:
    val = pt.get("value")
    if isinstance(val, float) and val.is_integer():
        val_str = str(int(val))
    else:
        val_str = str(val)
    unit = str(pt.get("unit") or "").strip()
    val_part = f"{val_str} {unit}".strip() if (include_unit and unit) else val_str
    idx = pt.get("index")
    extras = pt.get("extra_indices") or []
    refs = ",".join(
        str(i) for i in ([idx] if idx is not None else []) + list(extras)
    )
    return f"{pt.get('date')}: {val_part} [{refs}]"


def compact_temporal_facts_for_prompt(facts: Dict[str, Any]) -> Dict[str, Any]:
    """Return the compact, lossless model-visible temporal sidecar.

    The full ``temporal_facts`` object stays in memory for deterministic gate checks and trace/audit
    metadata. The compact prompt sidecar preserves every temporal signal (``reference_date``,
    6/12-month windows and recent orders, ``date_ledger`` ISO/relation/staleness deltas, last-visit
    date and highlights, active conditions/programs and medication orders, longitudinal
    ``numeric_series`` endpoints + chronological ``[N]`` points, and appointment candidates) while
    eliminating redundant ``DYYYY_MM_DD`` ids, decomposed year/month/day fields, duplicated 35-line
    encounter summaries, and verbose per-point JSON objects (~75% fewer tokens).
    """
    if not facts:
        return {}
    reference_date = facts.get("reference_date")
    raw_ledger = facts.get("date_ledger") or []
    days_by_iso: Dict[str, Any] = {
        str(d.get("iso")): d.get("days_from_reference")
        for d in raw_ledger
        if isinstance(d, Mapping) and d.get("iso")
    }
    compact_ledger = [
        {
            "iso": d.get("iso"),
            "rel": d.get("relation_to_reference"),
            "days": d.get("days_from_reference"),
        }
        for d in raw_ledger
        if isinstance(d, Mapping) and d.get("iso")
    ]

    windows: Dict[str, Any] = {}
    ref_dt = _parse_iso_date(str(reference_date)) if reference_date else None
    if ref_dt is not None:
        w6_start = _shift_months(ref_dt, -6).isoformat()
        w12_start = _shift_months(ref_dt, -12).isoformat()
        w6_dates = [
            str(d.get("date"))
            for d in (facts.get("clinical_dates") or [])
            if isinstance(d, Mapping)
            and d.get("date")
            and w6_start <= str(d.get("date")) <= str(reference_date)
        ]
        w6_orders: List[str] = []
        for r in (facts.get("records") or []):
            if not (
                isinstance(r, Mapping)
                and r.get("date")
                and w6_start <= str(r.get("date")) <= str(reference_date)
                and str(r.get("cls") or "").strip().lower() in {"drug order", "test order"}
            ):
                continue
            r_body = str(r.get("body") or "")
            head = r_body.split(". ", 1)[0].strip()
            if str(r.get("cls") or "").strip().lower() == "drug order":
                ord_status, ord_end, ord_dur = _classify_drug_order_status(
                    str(r.get("date")), r_body, str(reference_date)
                )
                if ord_status == "completed" and ord_end:
                    head += f" (Duration: {ord_dur}; completed {ord_end})"
                elif ord_status == "active_until_end_date" and ord_end:
                    head += f" (Duration: {ord_dur}; active until {ord_end})"
                elif ord_status in {"stopped", "discontinued"}:
                    head += f" ({ord_status})"
            w6_orders.append(f"{r.get('date')}: {head} [{r.get('index')}]")
            if len(w6_orders) >= 20:
                break
        windows = {
            "past_6_months": {
                "start": w6_start,
                "end": reference_date,
                "clinical_dates": w6_dates,
                "orders": w6_orders,
            },
            "past_12_months": {
                "start": w12_start,
                "end": reference_date,
            },
        }

    enc = facts.get("last_clinical_encounter")
    act = facts.get("latest_clinical_activity")
    same_act_date = (
        isinstance(enc, Mapping)
        and isinstance(act, Mapping)
        and enc.get("date") == act.get("date")
    )

    compact_series: List[Dict[str, Any]] = []
    for s in facts.get("numeric_series") or []:
        if not isinstance(s, Mapping):
            continue
        pts = [p for p in (s.get("points") or []) if isinstance(p, Mapping)]
        if not pts:
            continue
        n_pts = int(s.get("n_points") or len(pts))
        if n_pts <= 1 or not s.get("trend_supported"):
            compact_series.append(
                {
                    "concept": s.get("concept"),
                    "n_points": n_pts,
                    "latest": _format_compact_series_point(pts[-1], include_unit=True),
                    "trend_supported": False,
                }
            )
            continue
        unit = str(pts[-1].get("unit") or pts[0].get("unit") or "").strip()
        entry: Dict[str, Any] = {
            "concept": s.get("concept"),
            **({"unit": unit} if unit else {}),
            "n_points": n_pts,
            "earliest": _format_compact_series_point(pts[0], include_unit=True),
            "latest": _format_compact_series_point(pts[-1], include_unit=True),
            "range": s.get("range"),
            "trend_supported": True,
            "direction": s.get("direction"),
            "delta": s.get("delta"),
            "points": [_format_compact_series_point(p, include_unit=False) for p in pts],
        }
        compact_series.append(entry)

    def _fmt_appt(c: Mapping[str, Any]) -> Dict[str, Any]:
        return {
            "date": c.get("date"),
            "documented_on": c.get("source_date"),
            "concept": c.get("concept"),
            "rel": c.get("relation_to_reference"),
            "index": c.get("index"),
        }

    appt = facts.get("appointment_candidates") or {}
    past_appts = [c for c in (appt.get("past") or []) if isinstance(c, Mapping)]
    future_appts = [c for c in (appt.get("future") or []) if isinstance(c, Mapping)]
    today_appts = [c for c in (appt.get("today") or []) if isinstance(c, Mapping)]

    prompt_facts: Dict[str, Any] = {
        "render_profile": "compact",
        "anchor_mode": facts.get("anchor_mode"),
        "reference_date": reference_date,
        **({"windows": windows} if windows else {}),
        "date_ledger": compact_ledger,
        "last_clinical_encounter": _compact_event_summary_for_prompt(
            enc, days_by_iso=days_by_iso, include_summaries=True
        ),
        "latest_clinical_activity": _compact_event_summary_for_prompt(
            act, days_by_iso=days_by_iso, include_summaries=not same_act_date
        ),
        "active_conditions_and_programs": facts.get("active_conditions_and_programs")
        or [],
        "latest_medication_orders": facts.get("latest_medication_orders"),
        "clinical_dates": [
            _compact_event_summary_for_prompt(
                d, days_by_iso=days_by_iso, include_summaries=False
            )
            for d in (facts.get("clinical_dates") or [])
        ],
        "admin_dates": [
            _compact_event_summary_for_prompt(
                d, days_by_iso=days_by_iso, include_summaries=False
            )
            for d in (facts.get("admin_dates") or [])
        ],
        "numeric_series": compact_series,
        "appointment_candidates": {
            "counts": {
                k: len(appt.get(k) or [])
                for k in ("past", "today", "future", "unknown")
            },
            "future": [_fmt_appt(c) for c in future_appts],
            "today": [_fmt_appt(c) for c in today_appts],
            "latest_past": [_fmt_appt(c) for c in past_appts[:5]],
        },
    }
    return prompt_facts


def render_temporal_facts(facts: Dict[str, Any], profile: str = "full") -> str:
    """Render the JSON sidecar as model-visible evidence.

    ``profile`` is a configured temporal-render policy, never an implicit default change:
    ``"full"`` (the default, and the only behavior every research/batch arm has ever seen) ships
    the ``facts`` dict except the internal ``records`` list read only by deterministic answer
    rules; ``"compact"`` is an explicit per-level opt-in for context-window pressure on small
    product profiles and drops repeated per-date class mirrors.
    """
    if not facts:
        return ""
    if profile == "compact":
        prompt_facts = compact_temporal_facts_for_prompt(facts)
        marker = "compact deterministic JSON from the chart"
    else:
        prompt_facts = {key: value for key, value in facts.items() if key != "records"}
        marker = "deterministic JSON from the chart"
    return (
        f"Structured temporal facts ({marker}). "
        "For any date you write, copy an `iso` value from `date_ledger`; do not reformat "
        "or reconstruct dates from memory.\n"
        "```json\n" + json.dumps(prompt_facts, separators=(",", ":")) + "\n```"
    )


def _compact_facts_summary(facts: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not facts:
        return None
    appt = facts.get("appointment_candidates") or {}
    return {
        "reference_date": facts.get("reference_date"),
        "reference_date_id": facts.get("reference_date_id"),
        "date_ledger_count": len(facts.get("date_ledger") or []),
        "last_clinical_encounter": facts.get("last_clinical_encounter"),
        "latest_clinical_activity": facts.get("latest_clinical_activity"),
        "appointment_candidate_counts": {
            k: len(appt.get(k) or []) for k in ("past", "today", "future")
        },
        "numeric_series": [
            {
                "concept": s.get("concept"),
                "n_points": s.get("n_points"),
                "direction": s.get("direction"),
                "window": s.get("window"),
            }
            for s in (facts.get("numeric_series") or [])
        ],
    }


def compact_temporal_facts_summary(
    facts: Optional[Dict[str, Any]]
) -> Optional[Dict[str, Any]]:
    """Small trace/report summary for the otherwise-full prompt sidecar."""
    return _compact_facts_summary(facts)


def _gate_result(
    mode: str,
    status: str,
    checks: List[Dict[str, Any]],
    patch_answer: Optional[str] = None,
    patch_citations: Optional[List[int]] = None,
) -> Dict[str, Any]:
    return {
        "schema_version": "temporal_gate.v1",
        "mode": mode,
        "status": status,
        "checks": checks,
        "patch_answer": patch_answer,
        "patch_citations": patch_citations or [],
    }


def _add_check(
    checks: List[Dict[str, Any]],
    check_id: str,
    status: str,
    severity: str,
    claim: str,
    reason: str,
    source_indices: Optional[List[int]] = None,
) -> None:
    checks.append(
        {
            "id": check_id,
            "status": status,
            "severity": severity,
            "claim": claim,
            "reason": reason,
            "source_indices": source_indices or [],
        }
    )


def _final_gate_status(checks: List[Dict[str, Any]]) -> str:
    if not checks:
        return "not_applicable"
    if any(c.get("status") == "fail" for c in checks):
        return "fail"
    if any(c.get("status") == "warn" for c in checks):
        return "warn"
    return "pass"


_MEASUREMENT_DATE_PREFIX_RE = re.compile(
    r"(?:\b\d+(?:\.\d+)?\s*(?:%|[A-Za-z][A-Za-z/^0-9]{0,11})|"
    r"\b(?:point|measurement|result|reading|value|count|level|test))"
    r"\s+(?:recorded\s+|measured\s+)?(?:on|from)\s*$",
    re.I,
)
_SEPARATE_VISIT_MEASUREMENT_RE = re.compile(
    r"\b(?:to|from|beyond|since|before|after|prior|than|versus|vs\.?|compared|while|whereas|but)\b|;",
    re.I,
)


def _asserted_last_visit_dates(question: str, answer: str) -> List[str]:
    """Return dates governed by a positive last-visit assertion.

    Bind each date to the nearest ``last visit/encounter`` phrase on either side within the same
    assertion. This avoids a broad disclaimer elsewhere masking a contradictory assertion, without
    having to enumerate conjunctions such as "but", "although", or "yet".
    """
    question_asks_last = bool(_LAST_VISIT_RE.search(question or ""))
    answer = answer or ""
    named_visits = [
        match
        for match in _LAST_VISIT_RE.finditer(answer)
        if not re.search(r"\breturn[- ]visit\b", match.group(0), re.I)
    ]
    date_matches = list(_ISO_TOKEN_RE.finditer(answer))

    # A visit phrase governs only its nearest date, and not a date that belongs to a
    # separate measurement endpoint: in "from 52 kg on 2025-10-22 to 41 kg by the last visit"
    # no visit date is given, whereas in "At the last visit, weight was 52 kg on 2025-10-22"
    # the measurement is explicitly placed at that visit.
    governed = set()
    for visit_match in named_visits:
        def measurement_date(d: re.Match) -> bool:
            if not _MEASUREMENT_DATE_PREFIX_RE.search(answer[max(0, d.start() - 30) : d.start()]):
                return False
            between_start = min(d.end(), visit_match.end())
            between_end = max(d.start(), visit_match.start())
            return bool(_SEPARATE_VISIT_MEASUREMENT_RE.search(answer[between_start:between_end]))

        if date_matches:
            nearest = min(
                date_matches,
                key=lambda d: min(
                    abs(d.start() - visit_match.end()), abs(visit_match.start() - d.end())
                ),
            )
            if not measurement_date(nearest):
                governed.add(nearest.start())
    asserted: List[str] = []
    for date_match in date_matches:
        candidates = []
        for visit_match in named_visits if date_match.start() in governed else []:
            between_start = min(date_match.end(), visit_match.end())
            between_end = max(date_match.start(), visit_match.start())
            between = answer[between_start:between_end] if between_end > between_start else ""
            distance = min(
                abs(date_match.start() - visit_match.end()),
                abs(visit_match.start() - date_match.end()),
            )
            if distance <= 120 and not re.search(r"[.!?]\s+", between):
                candidates.append((distance, visit_match, between))
        if candidates:
            _distance, nearest, between = min(candidates, key=lambda item: item[0])
            immediate_prefix = answer[max(0, nearest.start() - 30) : nearest.start()]
            directly_negated = bool(
                re.search(
                    r"\b(?:no|without)\s+(?:explicit\s+)?(?:the\s+)?$|"
                    r"\bnot\s+(?:the\s+)?$",
                    immediate_prefix,
                    re.I,
                )
            )
            assertion_tail = answer[
                nearest.end() : min(len(answer), max(date_match.end(), nearest.end() + 50))
            ]
            if (
                not directly_negated
                and not _VISIT_DATE_RELATION_NEGATION_RE.match(between)
                and not _VISIT_ASSERTION_NEGATION_RE.match(assertion_tail)
            ):
                asserted.append(date_match.group(0))
            continue
        if (
            question_asks_last
            and not named_visits
            and len(date_matches) == 1
            and len(answer.split()) <= 15
            and not re.search(
                r"\b(?:return[- ]visit|appointment|follow-?up)\b", answer, re.I
            )
        ):
            local = answer[max(0, date_match.start() - 100) : date_match.end()]
            if not re.search(r"\bclinical activity\b", local, re.I) and not re.search(
                r"\b(?:no|without)\b.{0,50}\b(?:visit|encounter)\b", answer, re.I
            ):
                asserted.append(date_match.group(0))
    return sorted(set(asserted))


def _date_has_future_framing(sentence: str, date_match: re.Match) -> bool:
    prefix = sentence[max(0, date_match.start() - 120) : date_match.start()]
    suffix = sentence[date_match.end() : min(len(sentence), date_match.end() + 80)]
    prefix_match = _FUTURE_DATE_PREFIX_RE.search(prefix)
    if prefix_match:
        clause_start = max(
            (
                boundary.end()
                for boundary in re.finditer(
                    r"[.;!?]|\b(?:but|however|yet)\b", prefix[: prefix_match.end()], re.I
                )
            ),
            default=0,
        )
        clause = prefix[clause_start : prefix_match.end()]
        if not _NO_UPCOMING_RE.search(clause):
            return True
    return bool(_FUTURE_DATE_SUFFIX_RE.search(suffix))


def _no_upcoming_claim_scope(answer: str) -> str:
    for sentence in _SENTENCE_RE.split(answer or ""):
        match = _NO_UPCOMING_RE.search(sentence)
        if not match:
            continue
        if is_safe_no_upcoming_claim(sentence):
            return sentence.strip()[:240]
        return match.group(0)[:240]
    return (answer or "")[:240]


def _latest_candidate(cands: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    return max(
        (c for c in cands if c.get("date")), key=lambda c: c["date"], default=None
    )


def _allowed_iso_dates(facts: Dict[str, Any]) -> set:
    contract = facts.get("date_output_contract") or {}
    allowed = {
        str(d)
        for d in (contract.get("allowed_iso_dates") or [])
        if _parse_iso_date(str(d))
    }
    if allowed:
        return allowed
    return {
        str(d.get("iso"))
        for d in (facts.get("date_ledger") or [])
        if isinstance(d, dict) and _parse_iso_date(str(d.get("iso")))
    }


_GARBLED_ISO_RE = re.compile(r"\b(\d{4})[-_](\d{2})[-_](\d{2})\b")


def repair_garbled_dates(text: str, facts: Optional[Dict[str, Any]]) -> Tuple[str, List[Dict[str, str]]]:
    """Put a hyphen back where the sampler wrote an underscore in a chart date.

    ``2026-01_26`` becomes ``2026-01-26`` only when that is a date in the chart's ledger; any
    other malformed token is left for the date check to flag. Returns the text and one
    ``{"from", "to"}`` entry per repair.
    """
    if not text or "_" not in text or not isinstance(facts, dict):
        return text, []
    allowed = _allowed_iso_dates(facts)
    repairs: List[Dict[str, str]] = []

    def fix(match: re.Match) -> str:
        raw = match.group(0)
        if "_" not in raw:
            return raw
        candidate = "-".join(match.groups())
        if candidate not in allowed:
            return raw
        if not any(r["from"] == raw for r in repairs):
            repairs.append({"from": raw, "to": candidate})
        return candidate

    return _GARBLED_ISO_RE.sub(fix, text), repairs


def _date_output_failures(answer: str, facts: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Find dates the model should not have emitted: malformed date-like strings and
    valid ISO dates absent from the model-visible date ledger."""
    allowed = _allowed_iso_dates(facts)
    out: List[Dict[str, Any]] = []
    seen: set = set()

    def _add(kind: str, raw: str, reason: str) -> None:
        key = (kind, raw)
        if key in seen:
            return
        seen.add(key)
        out.append({"kind": kind, "date": raw, "reason": reason})

    for raw in _DATE_ID_TOKEN_RE.findall(answer or ""):
        _add(
            "date_id_exposed",
            raw,
            "a date_id meant for internal matching, not a user-facing date",
        )
    extra_patterns = [
        (
            _NON_ASCII_ISO_TOKEN_RE,
            "malformed",
            "uses non-ASCII hyphens; copy an exact YYYY-MM-DD from date_ledger",
        ),
        (
            _DOUBLE_SEPARATOR_DATE_RE,
            "malformed",
            "contains repeated date separators, not an exact YYYY-MM-DD string copied from date_ledger",
        ),
        (
            _BRACKETED_DATE_RE,
            "malformed",
            "contains bracketed characters inside a date, not an exact YYYY-MM-DD string copied from date_ledger",
        ),
        (
            _TRUNCATED_ISO_TOKEN_RE,
            "malformed",
            "is truncated; copy a complete YYYY-MM-DD string from date_ledger",
        ),
    ]
    for pattern, kind, reason in extra_patterns:
        for m in pattern.finditer(answer or ""):
            raw = m.group(0)
            if _ISO_RE.fullmatch(raw):
                continue
            _add(kind, raw, reason)
    for m in _DATE_LIKE_RE.finditer(answer or ""):
        raw = m.group(0)
        if _ISO_RE.fullmatch(raw):
            continue
        _add("malformed", raw, "not an exact YYYY-MM-DD string copied from date_ledger")
    for raw in _ISO_TOKEN_RE.findall(answer or ""):
        if _parse_iso_date(raw) and raw not in allowed:
            _add("not_in_ledger", raw, "valid ISO shape but not present in date_ledger")
    return out


def _series_terms(item: Dict[str, Any]) -> Tuple[List[str], set[str]]:
    concept = str(item.get("concept") or "").lower()
    phrase_tokens = [
        token for token in re.split(r"[^a-z0-9%]+", concept) if len(token) >= 2
    ]
    aliases = {
        token
        for token in phrase_tokens
        if len(token) >= 3 and token not in _CONCEPT_STOP_TOKENS
    }
    if "haemoglobin" in concept:
        aliases.update({"hemoglobin", "hgb"})
    if "weight" in concept:
        aliases.update({"wt", "growth", "gaining"})
    if "height" in concept:
        aliases.update({"growth", "growing"})
    if "cd4" in concept:
        aliases.add("cd4")
    return phrase_tokens, aliases


def _selected_series(
    question: str,
    answer: str,
    facts: Dict[str, Any],
    citations: Optional[List[int]] = None,
) -> List[Dict[str, Any]]:
    series = facts.get("numeric_series") or []

    def scored(text: str) -> List[Tuple[int, set[str], Dict[str, Any]]]:
        word_list = [
            token
            for token in re.split(r"[^a-z0-9%]+", (text or "").lower())
            if token
        ]
        words = set(word_list)
        candidates: List[Tuple[int, set[str], Dict[str, Any]]] = []
        for item in series:
            phrase_tokens, aliases = _series_terms(item)
            matched = words & aliases
            phrase_match = bool(phrase_tokens) and any(
                word_list[start : start + len(phrase_tokens)] == phrase_tokens
                for start in range(len(word_list) - len(phrase_tokens) + 1)
            )
            value = (100 if phrase_match else 0) + len(matched)
            if value > 0:
                candidates.append((value, matched, item))
        return candidates

    cited = {int(value) for value in re.findall(r"\[(\d+)]", answer or "")} | {
        value for value in (citations or []) if isinstance(value, int)
    }
    by_citation = [
        item
        for item in series
        if cited
        and any(
            isinstance(point.get("index"), int) and point["index"] in cited
            for point in (item.get("points") or [])
        )
    ]
    candidates = scored(answer)
    if not candidates:
        candidates = scored(question)
    if len(by_citation) == 1 and (
        not candidates
        or all(score < 100 and matched <= {"cells"} for score, matched, _item in candidates)
    ):
        return by_citation
    selected: List[Dict[str, Any]] = []
    for score, matched, item in candidates:
        dominated = any(
            score < 100 and matched <= other_matched and score < other_score
            for other_score, other_matched, _other_item in candidates
        )
        if not dominated:
            selected.append(item)
    return selected


def _named_series(text: str, series: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The series ``text`` names in full ("CD4 count") or by an unambiguous measurement alias
    ("hemoglobin", "CD4"), or all of them when it names none.

    A trend claim is about the measurement it names; a series matched only by a shared word
    ("cells" in "White blood cells" beside a CD4 count) is not checked for a trend."""
    word_list = [token for token in re.split(r"[^a-z0-9%]+", (text or "").lower()) if token]
    words = set(word_list)
    named = []
    for item in series:
        phrase_tokens, aliases = _series_terms(item)
        core_tokens = [token for token in phrase_tokens if token not in _CONCEPT_STOP_TOKENS]
        explicit_aliases = aliases - set(phrase_tokens) - {"growth", "gaining", "growing"}
        phrase_match = bool(phrase_tokens) and any(
            word_list[start : start + len(phrase_tokens)] == phrase_tokens
            for start in range(len(word_list) - len(phrase_tokens) + 1)
        )
        core_match = bool(core_tokens) and any(
            word_list[start : start + len(core_tokens)] == core_tokens
            for start in range(len(word_list) - len(core_tokens) + 1)
        )
        if phrase_match or core_match or bool(words & explicit_aliases):
            named.append(item)
    return named or list(series)


def _series_mention_spans(answer: str, item: Dict[str, Any]) -> List[Tuple[int, int]]:
    phrase_tokens, aliases = _series_terms(item)
    if phrase_tokens:
        phrase_pattern = r"(?<![a-z0-9%])" + r"\s+".join(
            re.escape(token) for token in phrase_tokens
        ) + r"(?![a-z0-9%])"
        phrase_spans = [
            match.span() for match in re.finditer(phrase_pattern, answer, re.I)
        ]
        if phrase_spans:
            return phrase_spans
    spans: set[Tuple[int, int]] = set()
    for term in sorted(aliases, key=len, reverse=True):
        pattern = r"(?<![a-z0-9%])" + re.escape(term) + r"(?![a-z0-9%])"
        spans.update(match.span() for match in re.finditer(pattern, answer, re.I))
    clustered: List[Tuple[int, int]] = []
    for start, end in sorted(spans):
        if not clustered or start - clustered[-1][1] > 40:
            clustered.append((start, end))
        else:
            clustered[-1] = (clustered[-1][0], max(clustered[-1][1], end))
    return clustered


def _answer_direction_for_series(
    answer: str, item: Dict[str, Any], selected: List[Dict[str, Any]]
) -> Optional[str]:
    mentions = [
        (index, span)
        for index, candidate in enumerate(selected)
        for span in _series_mention_spans(answer, candidate)
    ]
    target_index = next(
        (index for index, candidate in enumerate(selected) if candidate is item), None
    )
    if target_index is None or not any(index == target_index for index, _span in mentions):
        return _answer_direction(answer) if len(selected) == 1 else None

    direction_spans: List[Tuple[str, Tuple[int, int]]] = [
        ("down", match.span()) for match in _DOWN_WORD_RE.finditer(answer)
    ]
    for match in _UP_WORD_RE.finditer(answer):
        local = answer[max(0, match.start() - 25) : match.end()]
        direction_spans.append(
            ("down" if _NEGATED_UP_RE.search(local) else "up", match.span())
        )

    directions: set[str] = set()
    for direction, (direction_start, direction_end) in direction_spans:
        distances = []
        for index, (mention_start, mention_end) in mentions:
            if direction_start >= mention_end:
                distance = direction_start - mention_end
            elif mention_start >= direction_end:
                distance = mention_start - direction_end
            else:
                distance = 0
            distances.append((distance, index))
        nearest = min((distance for distance, _index in distances), default=None)
        assigned = {
            index for distance, index in distances if nearest is not None and distance == nearest
        }

        preceding = sorted(
            (
                (mention_start, mention_end, index)
                for index, (mention_start, mention_end) in mentions
                if mention_end <= direction_start
            ),
            key=lambda value: value[1],
        )
        if preceding and re.fullmatch(
            r"\s*(?:both\s+)?", answer[preceding[-1][1] : direction_start], re.I
        ):
            group = [preceding[-1]]
            for candidate in reversed(preceding[:-1]):
                connector = answer[candidate[1] : group[-1][0]]
                if not re.fullmatch(
                    r"\s*(?:(?:,|/|&)(?:\s*(?:and|or))?|(?:and|or))\s*",
                    connector,
                    re.I,
                ):
                    break
                group.append(candidate)
            assigned.update(index for _start, _end, index in group)

        following = sorted(
            (
                (mention_start, mention_end, index)
                for index, (mention_start, mention_end) in mentions
                if mention_start >= direction_end
            ),
            key=lambda value: value[0],
        )
        if following and re.fullmatch(
            r"\s*", answer[direction_end : following[0][0]]
        ):
            group = [following[0]]
            for candidate in following[1:]:
                connector = answer[group[-1][1] : candidate[0]]
                if not re.fullmatch(
                    r"\s*(?:(?:,|/|&)(?:\s*(?:and|or))?|(?:and|or))\s*",
                    connector,
                    re.I,
                ):
                    break
                group.append(candidate)
            assigned.update(index for _start, _end, index in group)

        if target_index in assigned:
            directions.add(direction)
    return next(iter(directions)) if len(directions) == 1 else None


def _answer_direction(answer: str) -> Optional[str]:
    if _NEGATED_UP_RE.search(answer):
        return "down"
    has_down = bool(_DOWN_WORD_RE.search(answer))
    has_up = bool(_UP_WORD_RE.search(answer))
    if has_down and not has_up:
        return "down"
    if has_up and not has_down:
        return "up"
    return None


def _format_value(v: Any) -> str:
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def _series_patch(series: Dict[str, Any]) -> tuple[str, List[int]]:
    pts = series.get("points") or []
    if not pts:
        return (
            "The chart does not contain dated measurements for this temporal trend.",
            [],
        )
    first, last = pts[0], pts[-1]
    unit = (" " + str(last.get("unit"))) if last.get("unit") else ""
    if len(pts) == 1:
        return (
            f"The chart shows one dated {series.get('concept')} measurement: "
            f"{_format_value(last.get('value'))}{unit} on {last.get('date')} [{last.get('index')}]. "
            "A trend cannot be determined from one point.",
            [last.get("index")] if isinstance(last.get("index"), int) else [],
        )
    direction = {"up": "increased", "down": "decreased", "flat": "was unchanged"}.get(
        series.get("direction"), "changed"
    )
    return (
        f"The documented {series.get('concept')} series {direction} from "
        f"{_format_value(first.get('value'))}{unit} on {first.get('date')} [{first.get('index')}] "
        f"to {_format_value(last.get('value'))}{unit} on {last.get('date')} [{last.get('index')}].",
        [i for i in (first.get("index"), last.get("index")) if isinstance(i, int)],
    )


def _has_exact_unit_suffix(suffix: str, unit: str) -> bool:
    normalized_suffix = unicodedata.normalize("NFKC", suffix).translate(
        str.maketrans({"⁄": "/", "∕": "/", "−": "-"})
    )
    normalized_unit = unicodedata.normalize("NFKC", unit).translate(
        str.maketrans({"⁄": "/", "∕": "/", "−": "-"})
    )
    match = re.match(re.escape(normalized_unit) + r"(?![a-z0-9])", normalized_suffix, re.I)
    if not match:
        return False
    continuation = normalized_suffix[match.end() :]
    return not re.match(
        r"\s*(?:/|per\b|(?:[·*]\s*)?m\s*(?:\^\s*)?(?:\{\s*)?"
        r"(?:-\s*)?[23](?:\s*\})?)",
        continuation,
        re.I,
    )


def _series_value_candidates(
    text: str, series: Dict[str, Any]
) -> List[tuple[re.Match, float]]:
    """Return numeric claims that belong to this series, excluding nearby other measures."""
    # The generic tokenizer excludes hyphen-adjacent digits to avoid treating ISO dates as
    # measurements. Dates have already been blanked by the caller, so normalize a remaining
    # numeric range separator without changing string offsets.
    text = re.sub(r"(?<=\d)-(?=\d)", "–", text)
    values: List[tuple[re.Match, float]] = []
    all_numbers: List[tuple[re.Match, float]] = []
    for match in _NUMBER_TOKEN_RE.finditer(text):
        # A digit inside a unit ("cells/mm3") or a change amount ("a loss of 3 kg", "rose by
        # 5") is not a recorded value of the series.
        if match.start() and text[match.start() - 1].isalpha():
            continue
        if _DELTA_PREFIX_RE.search(text[max(0, match.start() - 24) : match.start()]):
            continue
        try:
            all_numbers.append((match, float(match.group())))
        except ValueError:
            continue

    units = {
        str(point.get("unit") or "").strip().lower()
        for point in (series.get("points") or [])
        if str(point.get("unit") or "").strip()
    }
    concept_tokens = {
        token
        for token in re.split(
            r"[^a-z0-9%]+", str(series.get("concept") or "").lower()
        )
        if len(token) >= 2 and token not in _CONCEPT_STOP_TOKENS
    }
    concept = str(series.get("concept") or "").lower()
    if "haemoglobin" in concept:
        concept_tokens.update({"hemoglobin", "hgb"})
    if "weight" in concept:
        concept_tokens.update({"weight", "wt"})
    if "height" in concept:
        concept_tokens.update({"height", "ht"})
    if "cd4" in concept:
        concept_tokens.add("cd4")

    explicit: set[int] = set()
    for index, (match, _value) in enumerate(all_numbers):
        suffix = text[match.end() : match.end() + 24].lstrip().lower()
        if any(_has_exact_unit_suffix(suffix, unit) for unit in units):
            explicit.add(index)

    # In ranges such as "53 to 52 kg", the trailing unit applies to both values.
    for index in tuple(explicit):
        if index == 0:
            continue
        previous = all_numbers[index - 1][0]
        current = all_numbers[index][0]
        between = text[previous.end() : current.start()]
        if re.fullmatch(r"\s*(?:to|through|[-–—])\s*", between, re.I):
            explicit.add(index - 1)

    for index, item in enumerate(all_numbers):
        match, _value = item
        if index in explicit:
            values.append(item)
            continue
        prefix = text[max(0, match.start() - 40) : match.start()].lower()
        words = re.findall(r"[a-z][a-z0-9%]*", prefix)
        if words and any(word in concept_tokens for word in words[-3:]):
            values.append(item)
    return values


def _claim_local_series_values(
    text: str,
    series: Dict[str, Any],
    selected_series: List[Dict[str, Any]],
) -> List[tuple[re.Match, float]]:
    values = _series_value_candidates(text, series)
    if len(selected_series) <= 1:
        return values

    target_index = next(
        (index for index, candidate in enumerate(selected_series) if candidate is series),
        None,
    )
    if target_index is None:
        return []
    if re.search(r"\brespectively\b", text, re.I):
        mention_starts: List[tuple[int, int]] = []
        for index, candidate in enumerate(selected_series):
            spans = _series_mention_spans(text, candidate)
            if not spans:
                mention_starts = []
                break
            mention_starts.append((min(start for start, _end in spans), index))
        unit_sets = [
            {
                unicodedata.normalize("NFKC", str(point.get("unit") or "").strip())
                for point in candidate.get("points") or []
                if str(point.get("unit") or "").strip()
            }
            for candidate in selected_series
        ]
        common_units = set.intersection(*unit_sets) if unit_sets else set()
        ordered_values: List[tuple[re.Match, float]] = []
        for match in _NUMBER_TOKEN_RE.finditer(text):
            try:
                ordered_values.append((match, float(match.group())))
            except ValueError:
                continue
        last_value_end = ordered_values[-1][0].end() if ordered_values else 0
        shared_unit_suffix = text[last_value_end : last_value_end + 40].lstrip()
        if (
            len(mention_starts) == len(selected_series)
            and len({start for start, _index in mention_starts})
            == len(selected_series)
            and len(ordered_values) == len(selected_series)
            and common_units
            and any(
                _has_exact_unit_suffix(shared_unit_suffix, unit)
                for unit in common_units
            )
        ):
            mention_order = [index for _start, index in sorted(mention_starts)]
            return [ordered_values[mention_order.index(target_index)]]
    if not values:
        return []
    mentions = [
        (index, span)
        for index, candidate in enumerate(selected_series)
        for span in _series_mention_spans(text, candidate)
    ]
    if not any(index == target_index for index, _span in mentions):
        return []

    assigned: List[tuple[re.Match, float]] = []
    for value_match, value in values:
        distances: List[tuple[int, int]] = []
        for index, (start, end) in mentions:
            if value_match.start() >= end:
                distance = value_match.start() - end
            elif start >= value_match.end():
                distance = start - value_match.end()
            else:
                distance = 0
            distances.append((distance, index))
        nearest = min((distance for distance, _index in distances), default=None)
        nearest_series = {
            index
            for distance, index in distances
            if nearest is not None and distance == nearest
        }
        if nearest_series == {target_index}:
            assigned.append((value_match, value))
    return assigned


_STRONG_SEPARATOR_RE = re.compile(r"\b(?:to|and|versus|vs\.?|but|while)\b|;", re.I)
_NON_AND_STRONG_SEPARATOR_RE = re.compile(r"\b(?:to|versus|vs\.?|but|while|whereas)\b|;", re.I)
_WEAK_SEPARATOR_RE = re.compile(r",")
_COORDINATED_DATE_CONNECTOR_RE = re.compile(
    r"^\s*(?:,\s*(?:(?:and|or)\s+)?|(?:and|or|&|as well as)\s+)(?:on\s+)?$",
    re.I,
)
_RELATIVE_TIME_ANCHOR_RE = re.compile(
    r"\b(?:last|most recent|latest|current|currently|now|today|baseline|previous|prior|earlier|later|subsequent|initial)\b",
    re.I,
)


def _segment(text: str, separators: Sequence[re.Match], start: int, end: int) -> Tuple[int, int]:
    """The span between the nearest separators around ``start``..``end``."""
    left = max((m.end() for m in separators if m.end() <= start), default=0)
    right = min((m.start() for m in separators if m.start() >= end), default=len(text))
    return left, right


def _between_date_intervals(
    sentence: str, date_matches: Sequence[re.Match]
) -> Dict[int, Tuple[str, str]]:
    """Map date match start offsets to ``(start_iso, end_iso)`` for ``between D1 and D2`` spans."""
    intervals: Dict[int, Tuple[str, str]] = {}
    for prev, curr in zip(date_matches, date_matches[1:]):
        if prev.start() in intervals or curr.start() in intervals:
            continue
        lead_prefix = sentence[max(0, prev.start() - 16) : prev.start()]
        between = sentence[prev.end() : curr.start()]
        if re.search(r"\bbetween\s+$", lead_prefix, re.I) and re.fullmatch(
            r"\s+and\s+", between, re.I
        ):
            lo, hi = sorted((prev.group(), curr.group()))
            intervals[prev.start()] = (lo, hi)
            intervals[curr.start()] = (lo, hi)
    return intervals


def _coordinated_date_groups(
    sentence: str, date_matches: Sequence[re.Match]
) -> Tuple[Dict[int, List[re.Match]], List[Tuple[int, int]]]:
    """Group dates joined directly in a coordinated list (e.g. 'on 2025-10-22 and 2026-01-07')
    or in a 'between D1 and D2' interval."""
    if len(date_matches) < 2:
        return {d.start(): [d] for d in date_matches}, []
    groups: List[List[re.Match]] = [[date_matches[0]]]
    connector_spans: List[Tuple[int, int]] = []
    for prev, curr in zip(date_matches, date_matches[1:]):
        between = sentence[prev.end() : curr.start()]
        group_lead_prefix = sentence[max(0, groups[-1][0].start() - 16) : groups[-1][0].start()]
        is_between_pair = (
            len(groups[-1]) == 1
            and bool(re.search(r"\bbetween\s+$", group_lead_prefix, re.I))
            and bool(re.fullmatch(r"\s+and\s+", between, re.I))
        )
        if is_between_pair or (
            _COORDINATED_DATE_CONNECTOR_RE.match(between)
            and not re.search(r"\b(?:between|from)\s+$", group_lead_prefix, re.I)
        ):
            groups[-1].append(curr)
            connector_spans.append((prev.end(), curr.start()))
        else:
            groups.append([curr])
    by_start = {d.start(): group for group in groups for d in group}
    return by_start, connector_spans


def _value_date_bindings(
    sentence: str, date_matches: Sequence[re.Match], values: Sequence[Tuple[re.Match, float]]
) -> List[Tuple[re.Match, Tuple[re.Match, float]]]:
    """Bind each value to the date(s) it is stated with.

    A value takes the nearest date in its own clause (split at commas and at "to", "and",
    "versus", "but", "while", ";"), else the nearest date in its span between those words, else
    a shared sentence-leading date across coordinated "and" measurement clauses, else none: in
    "from 52 kg on 2025-10-22 to 41 kg by the last visit" the 41 has no date of its own.
    Coordinated date lists ("52 kg on 2025-10-22 and 2026-01-07") bind the shared value to each
    coordinated date. With "respectively", values pair with dates in order.
    """
    if re.search(r"\brespectively\b", sentence, re.I) and len(date_matches) == len(values):
        return list(zip(date_matches, values))
    between_intervals = _between_date_intervals(sentence, date_matches)
    date_groups, connector_spans = _coordinated_date_groups(sentence, date_matches)

    def in_date_connector(m: re.Match) -> bool:
        return any(start <= m.start() and m.end() <= end for start, end in connector_spans)

    strong = [m for m in _STRONG_SEPARATOR_RE.finditer(sentence) if not in_date_connector(m)]
    weak = strong + [m for m in _WEAK_SEPARATOR_RE.finditer(sentence) if not in_date_connector(m)]
    bindings: List[Tuple[re.Match, Tuple[re.Match, float]]] = []
    for item in values:
        value_match = item[0]
        bound_group: Optional[List[re.Match]] = None
        for separators in (weak, strong):
            left, right = _segment(sentence, separators, value_match.start(), value_match.end())
            local = [d for d in date_matches if left <= d.start() and d.end() <= right]
            if local:
                nearest = min(
                    local,
                    key=lambda d: min(
                        abs(d.start() - value_match.end()), abs(value_match.start() - d.end())
                    ),
                )
                bound_group = date_groups.get(nearest.start(), [nearest])
                break
        if bound_group is None and between_intervals:
            for d in date_matches:
                if (
                    d.start() in between_intervals
                    and d.start() >= value_match.end()
                    and not any(
                        value_match.end() <= other.start() < d.start()
                        for other in date_matches
                        if other.start() not in between_intervals
                    )
                    and not re.search(
                        r"\b(?:versus|vs\.?|but|while|whereas)\b|;",
                        sentence[value_match.end() : d.start()],
                        re.I,
                    )
                ):
                    bound_group = date_groups.get(d.start(), [d])
                    break
        if bound_group is None and date_matches:
            lead_date = date_matches[0]
            strong_left, strong_right = _segment(
                sentence, strong, value_match.start(), value_match.end()
            )
            lead_prefix = sentence[: lead_date.start()]
            if (
                lead_date.end() <= value_match.start()
                and not _NUMBER_TOKEN_RE.search(lead_prefix)
                and not _MEASUREMENT_DATE_PREFIX_RE.search(
                    sentence[max(0, lead_date.start() - 30) : lead_date.start()]
                )
                and not _NON_AND_STRONG_SEPARATOR_RE.search(
                    sentence[lead_date.end() : value_match.start()]
                )
                and not _RELATIVE_TIME_ANCHOR_RE.search(sentence[strong_left:strong_right])
            ):
                bound_group = date_groups.get(lead_date.start(), [lead_date])
        if bound_group:
            for d in bound_group:
                bindings.append((d, item))
    return bindings


def _date_value_failures(
    answer: str,
    series: Dict[str, Any],
    selected_series: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    points = series.get("points") or []
    by_date: Dict[str, set] = {}
    value_dates: Dict[float, set] = {}
    for p in points:
        try:
            val = float(p.get("value"))
        except (TypeError, ValueError):
            continue
        by_date.setdefault(str(p.get("date")), set()).add(val)
        value_dates.setdefault(val, set()).add(str(p.get("date")))
    percent_series = any("%" in str(p.get("unit") or "") for p in points)
    out = []
    for sentence in _SENTENCE_RE.split(answer or ""):
        clean_sentence = re.sub(r"\[\d+\]", "", sentence)
        date_matches = list(_ISO_TOKEN_RE.finditer(clean_sentence))
        if not date_matches:
            continue
        value_sentence = list(clean_sentence)
        for date_match in date_matches:
            value_sentence[date_match.start() : date_match.end()] = " " * len(
                date_match.group()
            )
        value_text = "".join(value_sentence)
        values = _claim_local_series_values(
            value_text, series, selected_series or [series]
        )
        if not percent_series:
            # "341 cells/uL (14%)": the percentage belongs to another measure.
            values = [
                item
                for item in values
                if not value_text[item[0].end() : item[0].end() + 3].lstrip().startswith("%")
            ]
        if not values:
            continue
        all_expected_values = sorted(value_dates)
        for _match, val in values:
            if val not in value_dates:
                failure = {
                    "date": date_matches[0].group() if len(date_matches) == 1 else None,
                    "value": val,
                    "expected_values": all_expected_values,
                }
                if failure not in out:
                    out.append(failure)
        between_intervals = _between_date_intervals(clean_sentence, date_matches)
        bindings = _value_date_bindings(clean_sentence, date_matches, values)
        for date_match, (_nearest_match, val) in bindings:
            date = date_match.group()
            failure = None
            if val not in value_dates:
                continue
            interval = between_intervals.get(date_match.start())
            if interval:
                lo, hi = interval
                if any(lo <= d <= hi for d in value_dates[val]):
                    continue
            if date in by_date and val not in by_date[date]:
                failure = {
                    "date": date,
                    "value": val,
                    "expected_values": sorted(by_date[date]),
                }
            elif val in value_dates and date not in value_dates[val]:
                failure = {
                    "date": date,
                    "value": val,
                    "expected_dates": sorted(value_dates[val]),
                }
            if failure and failure not in out:
                out.append(failure)
    return out


def run_temporal_gate(
    question: str,
    answer: str,
    citations: Optional[List[int]],
    temporal_facts: Optional[Dict[str, Any]],
    mode: str = "off",
) -> Dict[str, Any]:
    """High-precision runtime gate for temporal claims.

    The gate is deliberately conservative: it blocks only deterministic contradictions in the
    structured temporal facts and otherwise emits warnings/no-op metadata."""
    normalized_mode = (mode or "off").strip().lower()
    if normalized_mode not in {"off", "warn", "enforce"}:
        normalized_mode = "off"
    if normalized_mode == "off":
        return _gate_result(normalized_mode, "not_applicable", [])
    if not temporal_facts:
        return _gate_result(normalized_mode, "not_applicable", [])

    checks: List[Dict[str, Any]] = []
    q = question or ""
    a = answer or ""
    qa = q + "\n" + a
    ref = temporal_facts.get("reference_date")
    appt = temporal_facts.get("appointment_candidates") or {}
    future = appt.get("future") or []
    past = appt.get("past") or []
    all_candidates = appt.get("all") or []
    patch_answer: Optional[str] = None
    patch_citations: List[int] = []

    for failure in _date_output_failures(a, temporal_facts)[:5]:
        _add_check(
            checks,
            "date_format",
            "fail",
            "block",
            str(failure.get("date"))[:240],
            f"The answer emits {failure.get('date')!r}, which is {failure.get('reason')}.",
            [c for c in (citations or []) if isinstance(c, int)],
        )

    if _UPCOMING_RE.search(qa):
        no_upcoming = bool(_NO_UPCOMING_RE.search(a))
        if future and no_upcoming:
            newest = _latest_candidate(future)
            _add_check(
                checks,
                "upcoming_date",
                "fail",
                "block",
                a[:240],
                "The answer says no upcoming appointment, but temporal_facts has future appointment candidates.",
                [c.get("index") for c in future if isinstance(c.get("index"), int)],
            )
            if newest:
                patch_answer = (
                    f"The chart documents a future return-visit/appointment candidate on "
                    f"{newest.get('date')} [{newest.get('index')}]."
                )
                patch_citations = (
                    [newest["index"]] if isinstance(newest.get("index"), int) else []
                )
        if not future and no_upcoming:
            _add_check(
                checks,
                "upcoming_date",
                "pass",
                "warn",
                _no_upcoming_claim_scope(a),
                "No future appointment candidates are present after the reference date.",
                sorted(
                    {
                        candidate.get("index")
                        for candidate in all_candidates
                        if isinstance(candidate.get("index"), int)
                    }
                ),
            )
        for sentence in _SENTENCE_RE.split(a):
            for date_match in _ISO_TOKEN_RE.finditer(sentence):
                if not _date_has_future_framing(sentence, date_match):
                    continue
                date = date_match.group()
                if ref and date <= ref:
                    indices = [
                        c.get("index") for c in all_candidates if c.get("date") == date
                    ]
                    _add_check(
                        checks,
                        "upcoming_date",
                        "fail",
                        "block",
                        sentence[:240],
                        f"The answer frames {date} as upcoming/future, but reference_date is {ref}.",
                        [i for i in indices if isinstance(i, int)],
                    )
                    latest_past = _latest_candidate(past)
                    if not patch_answer and latest_past:
                        patch_answer = (
                            f"No upcoming appointment is documented after {ref}. The latest return-visit "
                            f"date found is {latest_past.get('date')}, which is before the reference date "
                            f"[{latest_past.get('index')}]."
                        )
                        patch_citations = (
                            [latest_past["index"]]
                            if isinstance(latest_past.get("index"), int)
                            else []
                        )
        if (
            all_candidates
            and re.search(r"\bappointment\b", a, re.I)
            and not re.search(r"return visit date", a, re.I)
        ):
            _add_check(
                checks,
                "upcoming_date",
                "warn",
                "warn",
                a[:240],
                "The chart has appointment-like date observations, not a formal Appointment resource/status.",
                [
                    c.get("index")
                    for c in all_candidates
                    if isinstance(c.get("index"), int)
                ],
            )

    last = temporal_facts.get("last_clinical_encounter") or {}
    latest_activity = temporal_facts.get("latest_clinical_activity") or {}
    last_date = last.get("date")
    if _LAST_VISIT_RE.search(qa):
        asserted_visit_dates = _asserted_last_visit_dates(q, a)
        if last_date and any(date != last_date for date in asserted_visit_dates):
            indices = [i for i in (last.get("indices") or []) if isinstance(i, int)]
            _add_check(
                checks,
                "last_visit",
                "fail",
                "block",
                a[:240],
                f"The answer gives a last-visit date other than the deterministic last clinical encounter {last_date}.",
                indices,
            )
            if not patch_answer:
                cite = "".join(f"[{i}]" for i in indices[:3])
                patch_answer = (
                    f"The most recent clinical visit/encounter documented in the chart is {last_date}"
                    + (f" {cite}." if cite else ".")
                )
                patch_citations = indices[:3]
        elif not last_date and asserted_visit_dates:
            activity_date = latest_activity.get("date")
            activity_indices = [
                i
                for i in (latest_activity.get("indices") or [])
                if isinstance(i, int)
            ]
            _add_check(
                checks,
                "last_visit",
                "fail",
                "block",
                a[:240],
                "The answer asserts a last-visit date, but the evidence ledger has no explicit visit/encounter record.",
                activity_indices[:1],
            )
            if not patch_answer:
                cite = f" [{activity_indices[0]}]" if activity_indices else ""
                activity_clause = (
                    f" The latest dated clinical activity is {activity_date}{cite}."
                    if activity_date
                    else ""
                )
                patch_answer = (
                    "No explicit visit/encounter record is documented in the available chart."
                    + activity_clause
                )
                patch_citations = activity_indices[:1]

    selected = _selected_series(q, a, temporal_facts, citations)
    if _TREND_RE.search(qa) and selected:
        for s in _named_series(a, selected):
            answer_dir = _answer_direction_for_series(a, s, selected)
            indices = [
                p.get("index")
                for p in (s.get("points") or [])
                if isinstance(p.get("index"), int)
            ]
            if not s.get("trend_supported") and (
                _NO_TREND_CLAIM_RE.search(a) or _NO_OTHER_VALUES_RE.search(a)
            ):
                if _series_refuses_trend(a, s, selected, answer_dir):
                    _add_check(
                        checks,
                        "single_point_trend",
                        "pass",
                        "info",
                        a[:240],
                        f"{s.get('concept')} has one dated point and the answer says no trend can be drawn.",
                        indices,
                    )
                    if _WINDOW_RE.search(qa):
                        window = s.get("window") or {}
                        _add_check(
                            checks,
                            "window_scope",
                            "info",
                            "info",
                            a[:240],
                            f"The chart's {s.get('concept')} data spans less than the requested window (first point {window.get('first_date_in_window')}).",
                            indices,
                        )
                    continue
            if not s.get("trend_supported"):
                _add_check(
                    checks,
                    "single_point_trend",
                    "fail",
                    "block",
                    a[:240],
                    f"{s.get('concept')} has fewer than two dated points, so no trend is supported.",
                    indices,
                )
                if not patch_answer:
                    patch_answer, patch_citations = _series_patch(s)
            elif (
                answer_dir
                and s.get("direction") in {"up", "down"}
                and answer_dir != s.get("direction")
            ):
                _add_check(
                    checks,
                    "trend_direction",
                    "fail",
                    "block",
                    a[:240],
                    f"The answer direction is {answer_dir}, but the computed {s.get('concept')} direction is {s.get('direction')}.",
                    indices,
                )
                if not patch_answer:
                    patch_answer, patch_citations = _series_patch(s)
            if _WINDOW_RE.search(qa):
                window = s.get("window") or {}
                _add_check(
                    checks,
                    "window_scope",
                    "info",
                    "info",
                    a[:240],
                    f"Answer/query names a strict window, but the documented {s.get('concept')} window is {window.get('start')}..{window.get('end')}.",
                    indices,
                )

    if any(c.get("id") == "date_format" and c.get("status") == "fail" for c in checks):
        if not patch_answer and len(selected) == 1:
            patch_answer, patch_citations = _series_patch(selected[0])

    for s in selected:
        for failure in _date_value_failures(a, s, selected)[:3]:
            bound_date = failure.get("date")
            claim = (
                f"value {failure['value']} to {bound_date}"
                if bound_date
                else f"value {failure['value']}"
            )
            _add_check(
                checks,
                "date_value_binding",
                "fail",
                "block",
                a[:240],
                f"The answer binds {claim}, but temporal_facts bind it to {failure.get('expected_dates') or failure.get('expected_values')}.",
                [
                    p.get("index")
                    for p in (s.get("points") or [])
                    if isinstance(p.get("index"), int)
                ],
            )
            if not patch_answer:
                patch_answer, patch_citations = _series_patch(s)

    return _gate_result(
        normalized_mode,
        _final_gate_status(checks),
        checks,
        patch_answer,
        patch_citations,
    )


_DANGLING_CITATION_RE = re.compile(r"\s*\[\s*$")
_VALID_CITATION_TOKEN_RE = re.compile(
    r"(?<![\w\[])\[\d+(?:\s*,\s*\d+)*\](?![\w\]])"
)
_GROUPED_CITATION_RE = re.compile(
    r"(?<![\w\[])\[((?:\d+\s*,\s*)+\d+)\](?![\w\]])"
)


def _canonicalize_grouped_citations(claim: str) -> Tuple[str, List[int]]:
    source_indices: List[int] = []

    def replacement(match: re.Match) -> str:
        indices: List[int] = []
        for value in re.findall(r"\d+", match.group(1)):
            index = int(value)
            if index not in indices:
                indices.append(index)
            if index not in source_indices:
                source_indices.append(index)
        return "".join(f"[{index}]" for index in indices)

    return _GROUPED_CITATION_RE.sub(replacement, claim or ""), source_indices


def canonicalize_citations(claim: str) -> Tuple[str, List[int]]:
    """Canonicalize only complete, standalone numeric citation groups."""
    return _canonicalize_grouped_citations(claim)


def canonicalize_indepth_citations(claim: str) -> Tuple[str, List[int]]:
    """Backward-compatible In-Depth entry point for grouped citation canonicalization."""
    return canonicalize_citations(claim)


def _has_malformed_citation_syntax(claim: str) -> bool:
    remainder = _VALID_CITATION_TOKEN_RE.sub("", claim or "")
    return "[" in remainder or "]" in remainder


def _repair_dangling_indepth_citation(
    claim: str, temporal_facts: Optional[Dict[str, Any]]
) -> Optional[Tuple[str, int, str]]:
    """Repair one truncated trailing citation only when evidence binding is unique."""
    if not claim or not _DANGLING_CITATION_RE.search(claim):
        return None
    existing = [int(value) for value in re.findall(r"\[(\d+)]", claim)]
    if existing:
        return None
    cleaned = _DANGLING_CITATION_RE.sub("", claim).rstrip()
    if not temporal_facts:
        return None

    dates = set(_ISO_TOKEN_RE.findall(claim))
    if not dates:
        return None
    without_dates = list(claim)
    for match in _ISO_TOKEN_RE.finditer(claim):
        without_dates[match.start() : match.end()] = " " * len(match.group())
    value_text = "".join(without_dates)

    matching_indices: set[int] = set()
    for series in _selected_series("", claim, temporal_facts):
        claimed_values = _series_value_candidates(value_text, series)
        if not claimed_values:
            continue
        for point in series.get("points") or []:
            index = point.get("index")
            try:
                point_value = float(point.get("value"))
            except (TypeError, ValueError):
                continue
            point_unit = unicodedata.normalize(
                "NFKC", str(point.get("unit") or "").strip()
            )
            value_matches = False
            for value_match, claimed_value in claimed_values:
                if point_value != claimed_value:
                    continue
                if point_unit:
                    suffix = unicodedata.normalize(
                        "NFKC", value_text[value_match.end() : value_match.end() + 40]
                    )
                    if not _has_exact_unit_suffix(suffix.lstrip(), point_unit):
                        continue
                value_matches = True
                break
            if (
                isinstance(index, int)
                and str(point.get("date")) in dates
                and value_matches
            ):
                matching_indices.add(index)
    if len(matching_indices) != 1:
        return None

    source_index = next(iter(matching_indices))
    punctuation = cleaned[-1] if cleaned[-1:] in {".", "!", "?"} else ""
    stem = cleaned[:-1].rstrip() if punctuation else cleaned
    return (
        f"{stem} [{source_index}]{punctuation}",
        source_index,
        "A truncated trailing citation uniquely matched one dated numeric record.",
    )


_ENDPOINT_RE = re.compile(
    r"\b(?P<first>earliest|first|oldest|initial)\b|\b(?P<last>latest|most recent|newest|last|final)\b",
    re.I,
)
_WINDOW_MONTHS_RE = re.compile(
    r"\b(?:past|last|previous)[\s-]+(?:(?P<year>year)|(?P<n>\d+)[\s-]+months?)\b", re.I
)


def _endpoint_window_start(question: str, facts: Dict[str, Any]) -> Optional[str]:
    """The first date a "past year" or "last N months" question admits, from the reference date."""
    match = _WINDOW_MONTHS_RE.search(question or "")
    reference = _parse_iso_date(facts.get("reference_date"))
    if not match or not reference:
        return None
    months = 12 if match.group("year") else int(match.group("n"))
    return _shift_months(reference, -months).isoformat()


def verified_series_endpoints(
    question: str, answer: str, temporal_facts: Optional[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Earliest and latest statements in an answer that the dated chart series confirm.

    A clause that names the earliest (or latest) measurement passes when its one date is the
    first (or last) dated point of a series the answer discusses, within the question's window,
    and the clause states that point's value. Only confirmations are returned, as passing checks;
    a clause that does not match is left to the other checks.
    """
    if not temporal_facts or not answer:
        return []
    selected = _selected_series(question, answer, temporal_facts)
    if not selected:
        return []
    window_start = _endpoint_window_start(question, temporal_facts)
    reference = str(temporal_facts.get("reference_date") or "")
    checks: List[Dict[str, Any]] = []
    for sentence in _SENTENCE_RE.split(answer):
        marks = list(_ENDPOINT_RE.finditer(sentence))
        for position, mark in enumerate(marks):
            end = marks[position + 1].start() if position + 1 < len(marks) else len(sentence)
            clause = sentence[mark.start() : end]
            clean = re.sub(r"\[\d+\]", "", clause)
            dates = list(_ISO_TOKEN_RE.finditer(clean))
            if len(dates) != 1:
                continue
            stated_date = dates[0].group()
            value_text = (
                clean[: dates[0].start()] + " " * len(stated_date) + clean[dates[0].end() :]
            )
            for series in selected:
                points = [
                    point
                    for point in series.get("points") or []
                    if point.get("date")
                    and (not window_start or str(point["date"]) >= window_start)
                    and (not reference or str(point["date"]) <= reference)
                ]
                if not points:
                    continue
                dates_in_window = sorted(str(point["date"]) for point in points)
                endpoint = dates_in_window[0] if mark.group("first") else dates_in_window[-1]
                if stated_date != endpoint:
                    continue
                stated = _claim_local_series_values(value_text, series, selected)
                stated_values = {value for _match, value in stated}
                matched = [
                    point
                    for point in points
                    if str(point["date"]) == endpoint
                    and isinstance(point.get("value"), (int, float))
                    and float(point["value"]) in stated_values
                ]
                if not matched:
                    continue
                which = "earliest" if mark.group("first") else "latest"
                # The check confirms the endpoint's date and value only, so its claim ends at whichever
                # of the two comes last: another assertion later in the clause is not confirmed.
                value = float(matched[0]["value"])
                fact_end = max(
                    [dates[0].end()] + [match.end() for match, stated_value in stated if stated_value == value]
                )
                _add_check(
                    checks,
                    "series_endpoint",
                    "pass",
                    "info",
                    clean[:fact_end].strip(" ,;"),
                    f"The {which} dated {series.get('concept')} point"
                    + (f" since {window_start}" if window_start else "")
                    + f" is {matched[0]['value']} on {endpoint}.",
                    [point["index"] for point in matched if isinstance(point.get("index"), int)],
                )
                break
    return checks


_TREND_CHECK_IDS = {"single_point_trend", "trend_direction"}
_NO_TREND_CLAIM_RE = re.compile(
    r"\b(?:insufficient|not enough|cannot|can't|unable|too few)\b[^.;!?]{0,60}\btrend\b|"
    r"\btrend\b[^.;!?]{0,40}\b(?:cannot|can't|unable|not\s+(?:established|shown|supported|clear|demonstrated|evident|possible|determined|assessable))\b|"
    r"\bno\s+(?:clear\s+|established\s+|specific\s+(?:[a-z0-9]+\s+){0,4})?trend\b",
    re.I,
)
_NO_OTHER_VALUES_RE = re.compile(
    r"\bno other\b[^.;!?]{0,40}\b(?:values?|counts?|measurements?|readings?|results?|points?)\b",
    re.I,
)
_TREND_CLAUSE_SPLIT_RE = re.compile(
    r"[.;!?]+|,\s*(?=\b(?:while|whereas|but|although|though)\b)|\b(?:while|whereas|but|although|though)\b",
    re.I,
)


def _series_refuses_trend(
    answer: str,
    item: Dict[str, Any],
    selected: List[Dict[str, Any]],
    answer_dir: Optional[str],
) -> bool:
    """True when ``answer`` explicitly refuses a trend for ``item`` without asserting one."""
    if answer_dir is not None:
        return False
    item_indices = {
        p.get("index")
        for p in (item.get("points") or [])
        if isinstance(p.get("index"), int)
    }
    other_items = [other for other in selected if other is not item]
    other_indices = {
        p.get("index")
        for other in other_items
        for p in (other.get("points") or [])
        if isinstance(p.get("index"), int)
    }
    clauses = [
        clause.strip()
        for sentence in _SENTENCE_RE.split(answer or "")
        for clause in _TREND_CLAUSE_SPLIT_RE.split(sentence)
        if clause.strip()
    ]
    has_scoped_refusal = False
    for clause in clauses:
        clause_cites = {int(v) for v in re.findall(r"\[(\d+)\]", clause)}
        mentions_item = bool(_series_mention_spans(clause, item)) or bool(
            clause_cites & item_indices
        )
        mentions_other = any(
            bool(_series_mention_spans(clause, other)) for other in other_items
        ) or bool(clause_cites & other_indices)
        clause_refuses = bool(_NO_TREND_CLAIM_RE.search(clause)) or bool(
            _NO_OTHER_VALUES_RE.search(clause)
        )
        if mentions_item and not clause_refuses:
            if _answer_direction(clause) is not None or re.search(
                r"\b(?:shows?|demonstrates?|exhibits?|indicates?)\s+(?:a|an)\s+(?:\w+\s+)?trend\b|"
                r"\b(?:stable|unchanged|flat|plateau(?:ed|ing)?)\b",
                clause,
                re.I,
            ):
                return False
        if clause_refuses:
            if _answer_direction_for_series(clause, item, selected) is not None or re.search(
                r"\b(?:stable|unchanged|flat|plateau(?:ed|ing)?)\b",
                clause,
                re.I,
            ):
                continue
            if mentions_item or (
                not mentions_other and len(_named_series(answer, selected)) == 1
            ):
                has_scoped_refusal = True
    return has_scoped_refusal
_NON_SERIES_TREND_PHRASE_RE = re.compile(
    r"\b(?:increas(?:e|es|ed|ing)|decreas(?:e|es|ed|ing)|reduc(?:e|es|ed|ing)|"
    r"improv(?:e|es|ed|ing)|worsen(?:s|ed|ing)?|growing|rising|falling|higher|lower)\s+"
    r"(?:(?:the|a|an|overall|long-term|short-term|clinical|health|patient|future|further)\s+)*"
    r"(?:risks?|outcomes?|susceptibility|vulnerability|mortality|morbidity|survival|"
    r"efficacy|effectiveness|adherence|tolerance|quality\s+of\s+life|underlying\s+condition)\b",
    re.I,
)


def _check_series_concept(check: Dict[str, Any]) -> str:
    reason = str(check.get("reason") or "")
    match = re.match(r"^(.+?) has fewer than two dated points\b", reason) or re.search(
        r"\bcomputed (.+?) direction\b", reason
    )
    return match.group(1).strip() if match else ""


def _series_trend_asserted_in_claim(
    claim: str, citations: List[int], check: Dict[str, Any]
) -> bool:
    cited_for_series = set(citations) & set(check.get("source_indices") or [])
    if not cited_for_series:
        return False
    concept = _check_series_concept(check)
    clauses = [c for c in _TREND_CLAUSE_SPLIT_RE.split(claim or "") if c.strip()]
    if not clauses:
        return False
    pertaining: List[str] = []
    for clause in clauses:
        clause_citations = {int(value) for value in re.findall(r"\[(\d+)\]", clause)}
        if clause_citations & cited_for_series:
            pertaining.append(clause)
            continue
        if clause_citations:
            continue
        if concept and _series_mention_spans(clause, {"concept": concept}):
            pertaining.append(clause)
    if not pertaining:
        pertaining = clauses
    if any(_NO_TREND_CLAIM_RE.search(clause) for clause in pertaining):
        return False
    return any(
        _TREND_RE.search(_NON_SERIES_TREND_PHRASE_RE.sub("", clause))
        for clause in pertaining
    )


def _scope_indepth_trend_checks(
    claim: str, citations: List[int], gate: Dict[str, Any]
) -> Dict[str, Any]:
    """Keep a trend check only for a claim that states the patient's own trend.

    In-Depth prose uses change words about risks and outcomes ("increasing the risk", "to
    improve outcomes", "rapid CD4 decline" as a general warning) and says when a trend cannot
    be shown. A trend check applies when the claim cites a record of the measured series and
    the series' own clause asserts a change rather than denying a trend.
    """
    checks = list(gate.get("checks") or [])
    kept = [
        check
        for check in checks
        if check.get("id") not in _TREND_CHECK_IDS
        or (
            set(citations) & set(check.get("source_indices") or [])
            and _series_trend_asserted_in_claim(claim, citations, check)
            and not (
                len(_TREND_CLAUSE_SPLIT_RE.split(claim or "")) <= 1
                and _NO_TREND_CLAIM_RE.search(claim)
            )
        )
    ]
    if len(kept) == len(checks):
        return gate
    return {
        **gate,
        "status": _final_gate_status(kept) if kept else "not_applicable",
        "checks": kept,
        "patch_answer": None,
        "patch_citations": [],
    }


def gate_indepth_claims(
    claims: List[str],
    temporal_facts: Optional[Dict[str, Any]],
    *,
    mode: str = "enforce",
) -> Dict[str, Any]:
    """Run non-destructive temporal and syntax checks over In-Depth claims.

    Grouped bracket lists (e.g. ``[1, 2]``) are losslessly canonicalized into ``[1][2]``
    tokens without marking claims as substantively edited. Deterministic temporal checks are
    recorded as non-blocking ``warn``/``info`` notes without rewriting or flagging claim prose;
    only malformed bracket syntax (e.g. ``[12`` or ``[N]``) flags ``needs_review``.
    """
    normalized_mode = (mode or "enforce").strip().lower()
    if normalized_mode not in {"off", "warn", "enforce"}:
        normalized_mode = "enforce"
    kept: List[str] = []
    flagged: List[int] = []
    checks: List[Dict[str, Any]] = []
    if not claims:
        return {
            "schema_version": "indepth_temporal_gate.v1",
            "mode": normalized_mode,
            "status": "needs_review",
            "claims": [],
            "flagged": [],
            "checks": [],
        }
    for index, claim in enumerate(claims or [], 1):
        original_claim = claim
        canonicalized_indices: List[int] = []
        if normalized_mode != "off":
            claim, canonicalized_indices = _canonicalize_grouped_citations(claim or "")
        citations = [int(value) for value in re.findall(r"\[(\d+)]", claim or "")]
        raw_gate = _scope_indepth_trend_checks(
            claim or "",
            citations,
            run_temporal_gate("", claim or "", citations, temporal_facts, normalized_mode),
        )
        downgraded_checks: List[Dict[str, Any]] = []
        for raw_check in raw_gate.get("checks") or []:
            if not isinstance(raw_check, dict):
                continue
            item = dict(raw_check)
            if item.get("status") == "fail":
                item["status"] = "warn"
            if item.get("severity") == "block":
                item["severity"] = "warn"
            downgraded_checks.append(item)
        gate = dict(raw_gate)
        gate["checks"] = downgraded_checks
        gate["status"] = _final_gate_status(downgraded_checks)
        gate["patch_answer"] = None
        gate["patch_citations"] = []
        if normalized_mode != "off" and _has_malformed_citation_syntax(claim or ""):
            gate_checks = list(gate.get("checks") or [])
            _add_check(
                gate_checks,
                "citation_format",
                "fail",
                "block",
                (original_claim or "")[:240],
                "The claim contains malformed, attached, nested, or incomplete evidence citation syntax.",
                citations,
            )
            gate.update(
                {
                    "status": "fail",
                    "checks": gate_checks,
                    "patch_answer": None,
                    "patch_citations": [],
                }
            )
        check = {"claim_index": index, "claim": original_claim, "gate": gate}
        if canonicalized_indices:
            check["evaluated_claim"] = claim
            check["citation_canonicalization"] = {
                "status": "canonicalized",
                "source_indices": canonicalized_indices,
            }
        checks.append(check)
        kept.append(claim)
        if gate.get("status") == "fail":
            flagged.append(index)

    status = "needs_review" if flagged else "checked"
    return {
        "schema_version": "indepth_temporal_gate.v1",
        "mode": normalized_mode,
        "status": status,
        "claims": kept,
        "flagged": flagged,
        "checks": checks,
    }
