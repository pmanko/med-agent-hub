"""FHIR R4 REST-hook Subscription receiver for fast lab-result triage and MedLog v0.1 tracing."""

from __future__ import annotations

import hmac
import json
import logging
import os
import re
import time
import uuid
from collections import deque
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple

from fastapi import APIRouter, HTTPException, Query, Request, Response

from . import medlog_trace
from . import team as stages
from .config import shr_config
from .context_sources import ContextRequest, ContextSourceError, ShrFhirSource
from .shr_client import ShrFhirClient

logger = logging.getLogger(__name__)
router = APIRouter()

_VIRAL_LOAD_LOINC = frozenset({"25836-8", "20447-9", "29541-0", "5017-9"})
_VIRAL_LOAD_CIEL = frozenset({"856"})
_CRAG_LOINC = frozenset({"70910-5"})

_MAX_ALERTS = 500
_ALERTS: Deque[Dict[str, Any]] = deque(maxlen=_MAX_ALERTS)
_ALERT_FILE_NAME = "lab-alerts.jsonl"


def _alerts_path() -> str:
    return os.path.join(stages._TRACE_DIR, _ALERT_FILE_NAME)


def _persist_alert(alert: Dict[str, Any]) -> None:
    _ALERTS.append(alert)
    try:
        os.makedirs(stages._TRACE_DIR, exist_ok=True)
        with open(_alerts_path(), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(alert, ensure_ascii=False) + "\n")
    except OSError as exc:  # pragma: no cover - best-effort persistence
        logger.warning("Failed to append lab alert receipt: %s", exc)


def _load_recent_alerts() -> List[Dict[str, Any]]:
    seen: Dict[str, Dict[str, Any]] = {}
    for row in _ALERTS:
        aid = str(row.get("alert_id") or "")
        if aid:
            seen[aid] = row
    path = _alerts_path()
    if os.path.isfile(path):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        parsed = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(parsed, dict):
                        aid = str(parsed.get("alert_id") or "")
                        if aid and aid not in seen:
                            seen[aid] = parsed
        except OSError:
            pass
    rows = list(seen.values())
    rows.sort(key=lambda item: str(item.get("received_at") or ""), reverse=True)
    return rows


def _extract_codes(observation: Mapping[str, Any]) -> Tuple[set[str], set[str], str]:
    code_obj = observation.get("code") or {}
    if not isinstance(code_obj, Mapping):
        return set(), set(), ""
    loinc: set[str] = set()
    ciel: set[str] = set()
    text_parts: List[str] = []
    if code_obj.get("text"):
        text_parts.append(str(code_obj["text"]))
    for coding in code_obj.get("coding") or []:
        if not isinstance(coding, Mapping):
            continue
        code = str(coding.get("code") or "").strip()
        system = str(coding.get("system") or "").lower()
        display = str(coding.get("display") or "").strip()
        if display:
            text_parts.append(display)
        if code:
            if "loinc" in system:
                loinc.add(code)
            elif "ciel" in system or "openmrs" in system:
                ciel.add(code)
            else:
                loinc.add(code)
    return loinc, ciel, " ".join(text_parts)


def _extract_numeric_value(observation: Mapping[str, Any]) -> Tuple[Optional[float], str]:
    vq = observation.get("valueQuantity")
    if isinstance(vq, Mapping) and vq.get("value") is not None:
        try:
            return float(vq["value"]), str(vq.get("unit") or vq.get("code") or "").strip()
        except (TypeError, ValueError):
            pass
    val_str = observation.get("valueString")
    if isinstance(val_str, str):
        match = re.search(r"(-?\d+(?:\.\d+)?)", val_str.replace(",", ""))
        if match and "<" not in val_str:
            try:
                return float(match.group(1)), ""
            except ValueError:
                pass
    return None, ""


def _extract_text_value(observation: Mapping[str, Any]) -> str:
    vcc = observation.get("valueCodeableConcept")
    if isinstance(vcc, Mapping):
        if vcc.get("text"):
            return str(vcc["text"]).strip()
        for coding in vcc.get("coding") or []:
            if isinstance(coding, Mapping) and coding.get("display"):
                return str(coding["display"]).strip()
    if observation.get("valueString") is not None:
        return str(observation["valueString"]).strip()
    return ""


def _extract_patient_id(observation: Mapping[str, Any]) -> Optional[str]:
    subject = observation.get("subject") or {}
    if not isinstance(subject, Mapping):
        return None
    ref = str(subject.get("reference") or "").strip()
    if not ref:
        return None
    if ref.startswith("Patient/"):
        return ref.split("Patient/", 1)[1].split("/", 1)[0].strip() or None
    if "/Patient/" in ref:
        return ref.split("/Patient/", 1)[1].split("/", 1)[0].strip() or None
    return None


def classify_lab_observation(observation: Mapping[str, Any]) -> Dict[str, Any]:
    """Deterministic sub-millisecond threshold screening for newly released HIV labs."""
    loinc, ciel, text = _extract_codes(observation)
    lower_text = text.lower()
    num_val, unit = _extract_numeric_value(observation)
    text_val = _extract_text_value(observation)
    lower_val = text_val.lower()

    is_vl = (
        bool(loinc & _VIRAL_LOAD_LOINC)
        or bool(ciel & _VIRAL_LOAD_CIEL)
        or "viral load" in lower_text
        or "hiv 1 rna" in lower_text
        or "hiv-1 rna" in lower_text
    )
    is_crag = (
        bool(loinc & _CRAG_LOINC)
        or "crag" in lower_text
        or "cryptococ" in lower_text
    )

    if is_vl:
        code_display = text or "HIV-1 viral load"
        if num_val is not None:
            if num_val >= 1000.0:
                return {
                    "classification": "virologic_failure_suspect",
                    "severity": "high",
                    "code": code_display,
                    "value": int(num_val) if num_val.is_integer() else num_val,
                    "unit": unit or "copies/mL",
                    "recommended_action": (
                        "Schedule urgent Enhanced Adherence Counseling (EAC) and repeat "
                        "HIV-1 viral load in 3 months per WHO consolidated HIV guidelines."
                    ),
                }
            if num_val >= 200.0:
                return {
                    "classification": "low_level_viremia",
                    "severity": "moderate",
                    "code": code_display,
                    "value": int(num_val) if num_val.is_integer() else num_val,
                    "unit": unit or "copies/mL",
                    "recommended_action": (
                        "Reinforce ART adherence and repeat HIV-1 viral load per WHO "
                        "low-level viremia pathway."
                    ),
                }
            return {
                "classification": "viral_suppression",
                "severity": "normal",
                "code": code_display,
                "value": int(num_val) if num_val.is_integer() else num_val,
                "unit": unit or "copies/mL",
                "recommended_action": "Continue current ART regimen and routine monitoring.",
            }
        if any(tok in lower_val for tok in ("undetect", "ldl", "not detected", "<")):
            return {
                "classification": "viral_suppression",
                "severity": "normal",
                "code": code_display,
                "value": text_val or "undetectable",
                "unit": unit or "copies/mL",
                "recommended_action": "Continue current ART regimen and routine monitoring.",
            }

    if is_crag:
        code_display = text or "Cryptococcal antigen (CrAg)"
        if any(tok in lower_val for tok in ("positive", "reactive", "detected")) and "non-reactive" not in lower_val and "not detected" not in lower_val:
            return {
                "classification": "crag_positive_urgent",
                "severity": "critical",
                "code": code_display,
                "value": text_val or "positive",
                "unit": unit,
                "recommended_action": (
                    "Urgent clinical evaluation and lumbar puncture screen for "
                    "cryptococcal meningitis."
                ),
            }

    return {
        "classification": "lab_result_released",
        "severity": "info",
        "code": text or "Laboratory result",
        "value": (
            (int(num_val) if num_val.is_integer() else num_val)
            if num_val is not None
            else (text_val or "final")
        ),
        "unit": unit,
        "recommended_action": "Review newly released laboratory result.",
    }


def _verify_subscription_token(request: Request) -> None:
    expected = (os.getenv("HUB_SUBSCRIPTION_TOKEN") or "").strip()
    if not expected:
        return
    header_tok = (request.headers.get("x-hub-subscription-token") or "").strip()
    auth = (request.headers.get("authorization") or "").strip()
    prefix, _, bearer = auth.partition(" ")
    provided = header_tok or (bearer.strip() if prefix.lower() == "bearer" else "")
    if not provided or not hmac.compare_digest(provided, expected):
        raise HTTPException(
            status_code=401,
            detail={
                "code": "unauthorized",
                "message": "Valid subscription token required.",
            },
        )


async def _resolve_observation(
    payload: Optional[Mapping[str, Any]],
    resource_type: Optional[str],
    resource_id: Optional[str],
) -> Optional[Dict[str, Any]]:
    body = dict(payload or {})
    rt = str(body.get("resourceType") or resource_type or "").strip()
    if rt == "Observation":
        if resource_id and not body.get("id"):
            body["id"] = resource_id
        return body
    if rt == "DiagnosticReport" and shr_config.enabled:
        client = ShrFhirClient(shr_config.base_url, timeout=shr_config.timeout_seconds)
        for item in body.get("result") or []:
            if not isinstance(item, Mapping):
                continue
            ref = str(item.get("reference") or "").strip()
            if ref.startswith("Observation/"):
                obs = await client.fetch_resource(ref)
                if obs and obs.get("resourceType") == "Observation":
                    return obs
    if resource_type == "Observation" and resource_id and shr_config.enabled:
        client = ShrFhirClient(shr_config.base_url, timeout=shr_config.timeout_seconds)
        obs = await client.fetch_resource(f"Observation/{resource_id}")
        if obs and obs.get("resourceType") == "Observation":
            return obs
    return None


async def _handle_lab_triage(
    request: Request,
    response: Response,
    resource_type: Optional[str] = None,
    resource_id: Optional[str] = None,
) -> Dict[str, Any]:
    _verify_subscription_token(request)
    started_iso = medlog_trace._utc_now_iso()
    started_perf = time.perf_counter()

    raw_body = await request.body()
    payload: Optional[Dict[str, Any]] = None
    if raw_body.strip():
        try:
            decoded = json.loads(raw_body.decode("utf-8"))
            if isinstance(decoded, dict):
                payload = decoded
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "invalid_fhir_payload", "message": str(exc)},
            ) from exc

    observation = await _resolve_observation(payload, resource_type, resource_id)
    if observation is None:
        return {"status": "handshake_ok", "processed": False}

    obs_id = str(observation.get("id") or resource_id or "").strip() or str(uuid.uuid4())
    status = str(observation.get("status") or "").strip().lower()
    patient_id = _extract_patient_id(observation)

    screening = classify_lab_observation(observation)
    ended_iso = medlog_trace._utc_now_iso()
    latency_ms = round((time.perf_counter() - started_perf) * 1000, 3)

    receipt = medlog_trace.mint_turn_receipt(traceparent=request.headers.get("traceparent"))
    response.headers["traceparent"] = receipt["traceparent"]

    val_str = f"{screening['value']} {screening['unit']}".strip()
    summary_text = (
        f"[{screening['severity'].upper()}] {screening['classification']}: "
        f"{screening['code']} = {val_str}. {screening['recommended_action']}"
    )
    alert_id = str(uuid.uuid4())
    alert = {
        "alert_id": alert_id,
        "received_at": ended_iso,
        "patient_id": patient_id,
        "observation_id": obs_id,
        "observation_status": status or "final",
        "code": screening["code"],
        "value": screening["value"],
        "unit": screening["unit"],
        "classification": screening["classification"],
        "severity": screening["severity"],
        "recommended_action": screening["recommended_action"],
        "screening_latency_ms": latency_ms,
        "medlog": dict(receipt),
    }

    stages._write_trace(
        "lab-threshold-subscription-triage",
        [{"role": "user", "content": f"FHIR Subscription lab triage for Observation/{obs_id}"}],
        orchestrator=None,
        expert=None,
        synthesizer="deterministic-lab-threshold-v1",
        validator=None,
        steps=[
            {
                "role": "deterministic_triage",
                "model": "deterministic-lab-threshold-v1",
                "verdict": screening["classification"],
                "status": screening["severity"],
                "elapsed_ms": latency_ms,
            }
        ],
        answer_confidence={"level": "green", "note": "deterministic_lab_triage"},
        indepth_confidence={},
        answer_text=summary_text,
        context_summary={
            "source": "shr_subscription",
            "observation_id": obs_id,
            "classification": screening["classification"],
            "severity": screening["severity"],
        },
        request_context={
            "caller_type": "service",
            "caller_id": "shr-hapi-subscription",
            "patient": patient_id,
            "medlog_ids": dict(receipt),
            "started_at": started_iso,
            "ended_at": ended_iso,
            "latency_ms": max(0, round(latency_ms)),
        },
        final_references=[{"resourceType": "Observation", "resourceUuid": obs_id}],
    )
    _persist_alert(alert)
    return {"status": "triaged", "processed": True, "alert": alert}


@router.post("/v1/fhir/subscriptions/lab-triage")
async def receive_lab_triage_post(request: Request, response: Response) -> Dict[str, Any]:
    return await _handle_lab_triage(request, response)


@router.put("/v1/fhir/subscriptions/lab-triage/{resource_type}/{resource_id}")
async def receive_lab_triage_put_typed(
    resource_type: str,
    resource_id: str,
    request: Request,
    response: Response,
) -> Dict[str, Any]:
    return await _handle_lab_triage(
        request, response, resource_type=resource_type, resource_id=resource_id
    )


@router.post("/v1/fhir/subscriptions/lab-triage/{resource_type}/{resource_id}")
async def receive_lab_triage_post_typed(
    resource_type: str,
    resource_id: str,
    request: Request,
    response: Response,
) -> Dict[str, Any]:
    return await _handle_lab_triage(
        request, response, resource_type=resource_type, resource_id=resource_id
    )


@router.get("/v1/fhir/alerts")
def list_lab_alerts(
    patient: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=_MAX_ALERTS),
) -> Dict[str, Any]:
    rows = _load_recent_alerts()
    if patient and patient.strip():
        target = patient.strip()
        rows = [row for row in rows if row.get("patient_id") == target]
    sliced = rows[:limit]
    return {"object": "list", "count": len(sliced), "data": sliced}


@router.get("/v1/fhir/shr/patients/{patient_id}/context")
async def inspect_shr_patient_context(
    patient_id: str,
    cql_plan_definition: Optional[str] = Query(default=None),
) -> Dict[str, Any]:
    if not shr_config.enabled:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "shr_not_configured",
                "message": "SHR_FHIR_BASE_URL is not configured on this hub.",
            },
        )
    source = ShrFhirSource(
        ShrFhirClient(shr_config.base_url, timeout=shr_config.timeout_seconds),
        default_plan_definition=shr_config.default_plan_definition,
    )
    try:
        ledger = await source.fetch(
            ContextRequest(
                messages=(),
                patient=patient_id,
                sources=("shr",),
                cql_plan_definition=cql_plan_definition,
            )
        )
    except ContextSourceError as error:
        raise HTTPException(
            status_code=503,
            detail={"code": error.code, "source": error.source, "message": str(error)},
        ) from error
    return {
        "patient_id": patient_id,
        "metadata": dict(ledger.source_metadata.get("shr") or {}),
        "records": ledger.mappings(),
    }
