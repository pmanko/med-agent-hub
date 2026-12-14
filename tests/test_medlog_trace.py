"""Unit and concurrency tests for TurnTrace and MedLogHttpSink."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Dict, List

import httpx

from server import engine, medlog_trace, team
from server.main import app


def _sample_turn_trace(
    *,
    patient: str = "patient-42",
    lineage_run_id: str = "33333333-3333-4333-8333-333333333333",
    original_answer: str = "Draft CD4 was 120 [1].",
    shipped_answer: str = "CD4 count was 120 cells/mm3 on 2026-05-01 [1].",
) -> medlog_trace.TurnTrace:
    receipt = medlog_trace.mint_turn_receipt()
    return medlog_trace.build_turn_trace(
        level_id="single-12b-checked",
        messages=[
            {"role": "system", "content": "You are a HIV clinical decision support assistant."},
            {"role": "user", "content": "What is the latest CD4 count?"},
        ],
        orchestrator=None,
        expert=None,
        synthesizer="gemma-4-12b",
        validator="qwen-3.5-9b",
        steps=[
            {"role": "context", "selection_mode": "full", "ledger_records": 3},
            {"role": "answer_synth", "model": "gemma-4-12b", "citations": [1]},
            {"role": "answer_review", "status": "edited", "issues": []},
        ],
        answer_confidence={"level": "green", "note": "Verified against observation."},
        indepth_confidence={},
        answer_text=shipped_answer,
        original_answer_text=original_answer,
        temporal_gate={"status": "pass", "applied": "none"},
        context_summary={
            "selection_mode": "full",
            "included_ids": ["obs-cd4-001", "obs-vl-002"],
        },
        request_context={
            "session": "sess-1",
            "request_id": "req-1",
            "caller_type": "service",
            "caller_id": "clinical-ai-validation-harness",
            "user": "eval-doctor",
            "lineage_run_id": lineage_run_id,
            "patient": patient,
            "started_at": "2026-12-14T10:00:00Z",
            "ended_at": "2026-12-14T10:00:02Z",
            "latency_ms": 2000,
            "medlog_ids": receipt,
        },
        final_references=[
            {
                "index": 1,
                "resourceType": "Observation",
                "resourceUuid": "11111111-2222-4333-8444-555555555555",
            }
        ],
        hub_revision="abc123def456",
    )


def test_medlog_http_sink_disabled_when_env_unset(monkeypatch):
    monkeypatch.delenv("MEDLOG_ENDPOINT", raising=False)
    monkeypatch.delenv("MEDLOG_API_KEY", raising=False)
    called: List[str] = []
    monkeypatch.setattr(
        medlog_trace,
        "_post_medlog_events_sync",
        lambda *_a, **_k: called.append("sync"),
    )

    sink = medlog_trace.MedLogHttpSink.from_env()
    assert not sink.enabled
    sink.emit(_sample_turn_trace())
    assert called == []


def test_turn_trace_projects_medlog_events_with_gate_rewrite_and_jsonl(tmp_path):
    trace = _sample_turn_trace()
    sink = medlog_trace.JsonlTraceSink(str(tmp_path))
    sink.emit(trace)

    lines = (tmp_path / "trace.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1
    row = json.loads(lines[0])
    assert row["medlog"]["run_id"] == trace.medlog_run_id
    assert row["medlog"]["output_event_id"] == trace.output_event_id
    assert row["original_answer_text"] == "Draft CD4 was 120 [1]."
    assert row["answer_text"] == "CD4 count was 120 cells/mm3 on 2026-05-01 [1]."

    events = trace.to_medlog_events()
    assert events[0][0] == "/event/inference-start"
    assert events[-1][0] == "/event/human-output"
    artifact_events = [(p, ev) for p, ev in events if p == "/event/internal-artifact"]
    assert len(artifact_events) >= 4
    descriptions = [ev["artifact"]["description"] for _, ev in artifact_events]
    assert any(d.startswith("hub_step:context") for d in descriptions)
    assert any(d.startswith("hub_step:temporal_gate") for d in descriptions)
    assert any(d.startswith("hub_step:pre_gate_draft") for d in descriptions)

    start_ev = events[0][1]
    assert start_ev["run_id"] == trace.medlog_run_id
    assert start_ev["model_instance"]["model_id"] == "gemma-4-12b"
    assert start_ev["user_identity"] == {
        "caller_type": "service",
        "caller_id": "clinical-ai-validation-harness",
    }
    assert start_ev["target_identity"] == {
        "target_type": "patient",
        "target_id": "patient-42",
    }
    assert start_ev["semantic_context"]["system_instructions"] == [
        {"type": "text", "content": "You are a HIV clinical decision support assistant."}
    ]
    assert start_ev["semantic_context"]["input_messages"] == [
        {"role": "user", "parts": [{"type": "text", "content": "What is the latest CD4 count?"}]}
    ]
    assert start_ev["semantic_context"]["lineage"]["run_id"] == "33333333-3333-4333-8333-333333333333"

    ctx_ev = next(ev for _, ev in artifact_events if ev["artifact"]["description"].startswith("hub_step:context"))
    assert ctx_ev["parent_event_id"] == trace.start_event_id
    assert ctx_ev["semantic_context"]["retrieval_documents"] == [
        {"id": "obs-cd4-001", "score": 1.0},
        {"id": "obs-vl-002", "score": 1.0},
    ]

    out_ev = events[-1][1]
    assert out_ev["event_id"] == trace.output_event_id
    assert out_ev["parent_event_id"] == trace.start_event_id
    assert out_ev["semantic_context"]["output_messages"][0]["finish_reason"] == "stop"
    fhir_refs = out_ev["semantic_context"]["fhir"]["references"]
    assert {"role": "target", "reference": "Patient/patient-42"} in fhir_refs
    assert {
        "role": "input",
        "reference": "Observation/11111111-2222-4333-8444-555555555555",
    } in fhir_refs


def test_write_trace_concurrent_turns_preserve_exact_run_id_and_parent_tree(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(team, "_TRACE_DIR", str(tmp_path))
    monkeypatch.setenv("MEDLOG_ENDPOINT", "http://medlog-receiver.test:5000")
    monkeypatch.setenv("MEDLOG_API_KEY", "test-key")

    received: List[Dict[str, Any]] = []

    async def fake_post(
        endpoint: str,
        api_key: str,
        events: List[Any],
        *,
        timeout_s: float = 5.0,
    ) -> None:
        await asyncio.sleep(0.01)
        for path, payload in events:
            received.append({"path": path, "payload": payload})

    monkeypatch.setattr(medlog_trace, "_post_medlog_events_async", fake_post)

    async def fake_drain(execution: engine.ExecutionRequest) -> str:
        await asyncio.sleep(0.01)
        idx = execution.messages[-1]["content"]
        answer = f"Answer for {idx} [1]."
        team._write_trace(
            execution.profile.id,
            [dict(m) for m in execution.messages],
            orchestrator=None,
            expert=None,
            synthesizer="gemma-4-12b",
            validator=None,
            steps=[
                {"role": "context", "selection_mode": "full"},
                {"role": "answer_synth", "model": "gemma-4-12b"},
            ],
            answer_confidence={"level": "green"},
            indepth_confidence={},
            answer_text=answer,
            original_answer_text=f"Draft for {idx}",
            request_context=execution.context,
            final_references=[],
        )
        return json.dumps({"answer": answer, "citations": [1], "blocks": []})

    monkeypatch.setattr("server.openai_compat.drain_profile", fake_drain)

    async def run_concurrent() -> List[httpx.Response]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            tasks = [
                client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gemma-4-12b",
                        "execution": {
                            "mode": "verified",
                            "verifier_model": "qwen3.5-9b",
                            "preset_id": "verified",
                        },
                        "patient": f"patient-{i}",
                        "user": f"clinician-{i}",
                        "messages": [{"role": "user", "content": f"question-{i}"}],
                        "context": {
                            "session": f"sess-{i}",
                            "request_id": f"req-{i}",
                            "caller_type": "service",
                            "caller_id": "concurrency-test",
                            "lineage_run_id": "exp-concurrency-test",
                        },
                    },
                )
                for i in range(12)
            ]
            responses = await asyncio.gather(*tasks)
        await medlog_trace.drain_pending_medlog_tasks()
        return responses

    responses = asyncio.run(run_concurrent())
    assert len(responses) == 12

    run_ids = set()
    for resp in responses:
        assert resp.status_code == 200
        assert resp.headers.get("traceparent")
        body = resp.json()
        x_medlog = body["x_medlog"]
        assert x_medlog["traceparent"] == resp.headers["traceparent"]
        run_ids.add(x_medlog["run_id"])

    assert len(run_ids) == 12

    by_run: Dict[str, List[Dict[str, Any]]] = {rid: [] for rid in run_ids}
    for item in received:
        rid = item["payload"]["run_id"]
        by_run[rid].append(item)

    jsonl_rows = [
        json.loads(line)
        for line in (tmp_path / "trace.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(jsonl_rows) == 12
    assert {r["medlog"]["run_id"] for r in jsonl_rows} == run_ids

    for rid, items in by_run.items():
        paths = [it["path"] for it in items]
        assert paths[0] == "/event/inference-start"
        assert paths[-1] == "/event/human-output"
        assert paths.count("/event/internal-artifact") >= 3
        start_id = items[0]["payload"]["event_id"]
        for child in items[1:]:
            assert child["payload"]["parent_event_id"] == start_id
        prompt_text = items[0]["payload"]["inputs"]["prompt"]
        target_id = items[0]["payload"]["target_identity"]["target_id"]
        out_summary = items[-1]["payload"]["output"]["summary"]
        idx = prompt_text.split("-")[1]
        assert target_id == f"patient-{idx}"
        assert f"question-{idx}" in out_summary
