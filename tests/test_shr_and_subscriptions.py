"""Tests for Central SHR context source, REST-hook lab triage, and MedLog v0.1 tracing."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Dict, List, Tuple

import httpx
import pytest
from fastapi.testclient import TestClient

from server import fhir_subscriptions, medlog_trace, team
from server.context_sources import (
    ContextRequest,
    EvidenceLedger,
    EvidenceRecord,
    ShrFhirSource,
    SourceRegistry,
)
from server.main import app
from server.shr_client import ShrFhirClient

PATIENT_ID = "11111111-1111-4111-8111-111111111111"
OBS_ID = "22222222-2222-4222-8222-222222222222"
TASK_ID = "33333333-3333-4333-8333-333333333333"
SR_ID = "44444444-4444-4444-8444-444444444444"


def _mock_shr_transport() -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fhir/Task":
            return httpx.Response(
                200,
                json={
                    "resourceType": "Bundle",
                    "type": "searchset",
                    "entry": [
                        {
                            "resource": {
                                "resourceType": "Task",
                                "id": TASK_ID,
                                "status": "in-progress",
                                "for": {"reference": f"Patient/{PATIENT_ID}"},
                                "authoredOn": "2026-06-01T08:00:00Z",
                                "focus": {"reference": f"ServiceRequest/{SR_ID}"},
                            }
                        }
                    ],
                },
            )
        if path == f"/fhir/ServiceRequest/{SR_ID}":
            return httpx.Response(
                200,
                json={
                    "resourceType": "ServiceRequest",
                    "id": SR_ID,
                    "status": "active",
                    "intent": "order",
                    "code": {
                        "coding": [
                            {
                                "system": "http://loinc.org",
                                "code": "20447-9",
                                "display": "HIV 1 RNA viral load",
                            }
                        ],
                        "text": "HIV-1 viral load",
                    },
                    "authoredOn": "2026-06-01T08:00:00Z",
                },
            )
        if path == f"/fhir/Patient/{PATIENT_ID}/$summary":
            return httpx.Response(
                200,
                json={
                    "resourceType": "Bundle",
                    "type": "document",
                    "entry": [
                        {
                            "resource": {
                                "resourceType": "Composition",
                                "id": "ips-comp-1",
                                "date": "2026-06-15T10:00:00Z",
                                "section": [{"title": "Results"}, {"title": "Medications"}],
                            }
                        },
                        {
                            "resource": {
                                "resourceType": "Organization",
                                "id": "org-outside-referring-ccc",
                                "name": "Outside Referring CCC Facility",
                            }
                        },
                        {
                            "resource": {
                                "resourceType": "Observation",
                                "id": "outside-vl-1",
                                "status": "final",
                                "code": {
                                    "coding": [{"system": "http://loinc.org", "code": "20447-9"}],
                                    "text": "HIV-1 viral load",
                                },
                                "effectiveDateTime": "2025-11-12",
                                "valueQuantity": {"value": 14200, "unit": "copies/mL"},
                                "performer": [{"reference": "Organization/org-outside-referring-ccc"}],
                                "note": [
                                    {
                                        "text": "Historical outside-facility baseline viral load reconciled on transfer-in."
                                    }
                                ],
                            }
                        },
                    ],
                },
            )
        if path == "/fhir/PlanDefinition/who-smart-hiv-viral-load-l3/$apply":
            return httpx.Response(
                200,
                json={
                    "resourceType": "CarePlan",
                    "id": "cp-1",
                    "status": "draft",
                    "intent": "plan",
                    "created": "2026-06-15T10:00:00Z",
                    "contained": [
                        {
                            "resourceType": "RequestGroup",
                            "id": "rg-1",
                            "status": "draft",
                            "intent": "plan",
                            "action": [
                                {
                                    "title": "WHO HIV L3 Alert: Unsuppressed Viral Load",
                                    "description": "Initiate Enhanced Adherence Counseling (EAC) and repeat VL in 3 months.",
                                }
                            ],
                        }
                    ],
                    "activity": [{"reference": {"reference": "#rg-1"}}],
                },
            )
        return httpx.Response(404, json={"resourceType": "OperationOutcome"})

    return httpx.MockTransport(handler)


class _FakeQueryStoreSource:
    name = "querystore"
    priority = 100
    supports_patient = True

    async def fetch(self, _request: ContextRequest) -> EvidenceLedger:
        return EvidenceLedger(
            (
                EvidenceRecord(
                    stable_id="querystore:Observation:local-1",
                    source="querystore",
                    source_priority=100,
                    resource_type="Observation",
                    resource_uuid="local-1",
                    date="2026-06-10",
                    text="(2026-06-10) Weight: 68 kg",
                ),
            )
        )


def test_shr_source_fetches_tasks_ips_outside_records_and_cql():
    client = ShrFhirClient("http://shr-hapi:8080/fhir", transport=_mock_shr_transport())
    source = ShrFhirSource(client)
    ledger = asyncio.run(
        source.fetch(
            ContextRequest(
                messages=(),
                patient=PATIENT_ID,
                sources=("querystore", "shr"),
                cql_plan_definition="who-smart-hiv-viral-load-l3",
            )
        )
    )
    meta = ledger.source_metadata["shr"]
    assert meta["task_count"] == 1
    assert meta["pending_task_count"] == 1
    assert meta["outside_transfer_record_count"] == 1
    assert meta["cql_status"] == "evaluated"
    assert meta["cql_recommendation_count"] == 1

    ids = {rec.stable_id for rec in ledger.records}
    assert f"shr:Task:{TASK_ID}" in ids
    assert "shr:ips:Composition:ips-comp-1" in ids
    assert "shr:ips:Observation:outside-vl-1" in ids
    assert "shr:CarePlan:who-smart-hiv-viral-load-l3:1" in ids

    task_rec = next(rec for rec in ledger.records if rec.stable_id == f"shr:Task:{TASK_ID}")
    assert task_rec.mandatory is True
    assert "in-progress" in task_rec.text
    assert "HIV-1 viral load" in task_rec.text
    assert all(rec.slice_tier is None for rec in ledger.records)


def test_source_registry_defaults_to_querystore_and_merges_with_shr():
    client = ShrFhirClient("http://shr-hapi:8080/fhir", transport=_mock_shr_transport())
    registry = SourceRegistry([_FakeQueryStoreSource(), ShrFhirSource(client)])

    # Loop A: omitting sources keeps QueryStore as the sole patient source.
    loop_a = asyncio.run(
        registry.build_ledger(ContextRequest(messages=(), patient=PATIENT_ID))
    )
    assert loop_a.source_names == ("querystore",)

    # Loop B: explicit sources=("querystore", "shr") merges both with no duplicate IDs.
    loop_b = asyncio.run(
        registry.build_ledger(
            ContextRequest(
                messages=(),
                patient=PATIENT_ID,
                sources=("querystore", "shr"),
                cql_plan_definition="who-smart-hiv-viral-load-l3",
            )
        )
    )
    assert set(loop_b.source_names) == {"querystore", "shr"}
    assert "querystore:Observation:local-1" in {rec.stable_id for rec in loop_b.records}
    assert f"shr:Task:{TASK_ID}" in {rec.stable_id for rec in loop_b.records}


def test_subscription_lab_triage_screens_fast_and_emits_medlog_trace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    emitted: List[Tuple[str, Dict[str, Any]]] = []

    class _CaptureSink:
        def __init__(self, content_mode: str = "full") -> None:
            self.content_mode = content_mode

        def emit(self, trace: medlog_trace.TurnTrace) -> None:
            emitted.extend(trace.to_medlog_events(content_mode=self.content_mode))

    monkeypatch.setattr(team, "_TRACE_DIR", str(tmp_path))
    monkeypatch.setattr(
        medlog_trace.MedLogHttpSink,
        "from_env",
        classmethod(lambda _cls: _CaptureSink(content_mode="full")),
    )
    fhir_subscriptions._ALERTS.clear()

    obs = {
        "resourceType": "Observation",
        "id": OBS_ID,
        "status": "final",
        "code": {
            "coding": [
                {
                    "system": "http://loinc.org",
                    "code": "20447-9",
                    "display": "HIV 1 RNA viral load",
                }
            ],
            "text": "HIV-1 viral load",
        },
        "subject": {"reference": f"Patient/{PATIENT_ID}"},
        "valueQuantity": {"value": 18500, "unit": "copies/mL"},
    }

    with TestClient(app) as client:
        put_resp = client.put(
            f"/v1/fhir/subscriptions/lab-triage/Observation/{OBS_ID}",
            json=obs,
        )
        assert put_resp.status_code == 200
        body = put_resp.json()
        assert body["processed"] is True
        alert = body["alert"]
        assert alert["patient_id"] == PATIENT_ID
        assert alert["observation_id"] == OBS_ID
        assert alert["classification"] == "virologic_failure_suspect"
        assert alert["severity"] == "high"
        assert alert["screening_latency_ms"] < 30
        run_id = alert["medlog"]["run_id"]
        assert run_id

        # Query alerts endpoint
        alerts_resp = client.get(f"/v1/fhir/alerts?patient={PATIENT_ID}")
        assert alerts_resp.status_code == 200
        alerts_data = alerts_resp.json()
        assert alerts_data["count"] == 1
        assert alerts_data["data"][0]["medlog"]["run_id"] == run_id

        # Handshake / empty ping succeeds cleanly
        ping_resp = client.post("/v1/fhir/subscriptions/lab-triage")
        assert ping_resp.status_code == 200
        assert ping_resp.json()["processed"] is False

    trace_lines = (tmp_path / "trace.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(trace_lines) == 1
    row = json.loads(trace_lines[0])
    assert row["level_id"] == "lab-threshold-subscription-triage"
    assert row["medlog"]["run_id"] == run_id
    assert row["final_references"] == [
        {"resourceType": "Observation", "resourceUuid": OBS_ID}
    ]

    paths = [path for path, _payload in emitted]
    assert "/event/inference-start" in paths
    assert "/event/internal-artifact" in paths
    assert "/event/human-output" in paths
    start_payload = next(p for path, p in emitted if path == "/event/inference-start")
    start_refs = start_payload["semantic_context"]["fhir"]["references"]
    assert {"role": "target", "reference": f"Patient/{PATIENT_ID}"} in start_refs

    out_payload = next(p for path, p in emitted if path == "/event/human-output")
    out_refs = out_payload["semantic_context"]["fhir"]["references"]
    assert {"role": "target", "reference": f"Patient/{PATIENT_ID}"} in out_refs
    assert {"role": "input", "reference": f"Observation/{OBS_ID}"} in out_refs


def test_subscription_lab_triage_redacts_under_redacted_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    emitted: List[Tuple[str, Dict[str, Any]]] = []

    class _RedactedSink:
        def emit(self, trace: medlog_trace.TurnTrace) -> None:
            emitted.extend(trace.to_medlog_events(content_mode="redacted"))

    monkeypatch.setattr(team, "_TRACE_DIR", str(tmp_path))
    monkeypatch.setattr(
        medlog_trace.MedLogHttpSink,
        "from_env",
        classmethod(lambda _cls: _RedactedSink()),
    )
    fhir_subscriptions._ALERTS.clear()

    obs = {
        "resourceType": "Observation",
        "id": OBS_ID,
        "status": "final",
        "code": {"coding": [{"system": "http://loinc.org", "code": "70910-5", "display": "CrAg"}]},
        "subject": {"reference": f"Patient/{PATIENT_ID}"},
        "valueCodeableConcept": {"text": "Positive"},
    }
    with TestClient(app) as client:
        resp = client.post("/v1/fhir/subscriptions/lab-triage", json=obs)
        assert resp.status_code == 200
        assert resp.json()["alert"]["classification"] == "crag_positive_urgent"
        assert resp.json()["alert"]["severity"] == "critical"

    output_payload = next(p for path, p in emitted if path == "/event/human-output")
    assert "crag_positive_urgent" not in json.dumps(output_payload)
    assert "[redacted:sha256:" in json.dumps(output_payload)
