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
        traceparent: Any = None,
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


def test_medlog_redacted_mode_strips_all_clinical_prose_while_preserving_jsonl(tmp_path):
    secret_system = "CONFIDENTIAL_SYS_INSTRUCTION_9921"
    secret_question = "Does patient Jane Doe have viral load 48210 copies/mL?"
    secret_draft = "Draft: Jane Doe viral load is 48210 copies/mL [1]."
    secret_shipped = "Jane Doe had HIV-1 viral load 48210 copies/mL on 2026-05-01 [1]."

    receipt = medlog_trace.mint_turn_receipt()
    trace = medlog_trace.build_turn_trace(
        level_id="verified",
        messages=[
            {"role": "system", "content": secret_system},
            {"role": "user", "content": secret_question},
        ],
        orchestrator=None,
        expert=None,
        synthesizer="gemma-4-12b",
        validator="qwen3.5-9b",
        steps=[
            {"role": "context", "selection_mode": "full", "ledger_records": 4},
            {
                "role": "answer_review",
                "status": "needs_review",
                "note": "Check Jane Doe viral load 48210 date.",
                "issues": [{"wrong": secret_draft, "chart": secret_shipped}],
            },
        ],
        answer_confidence={"level": "yellow", "note": secret_shipped},
        indepth_confidence={},
        answer_text=secret_shipped,
        original_answer_text=secret_draft,
        temporal_gate={"status": "pass", "applied": "none"},
        context_summary={
            "selection_mode": "full",
            "included_ids": ["obs-vl-999"],
        },
        request_context={
            "session": "sess-redacted",
            "caller_type": "clinician",
            "caller_id": "openmrs-chartsearchai",
            "patient": "uuid-patient-jane",
            "medlog_ids": receipt,
        },
        final_references=[
            {
                "index": 1,
                "resourceType": "Observation",
                "resourceUuid": "11111111-2222-4333-8444-555555555555",
            }
        ],
        hub_revision="deadbeef1234",
    )

    # Local trace.jsonl retains full diagnostic text
    medlog_trace.JsonlTraceSink(str(tmp_path)).emit(trace)
    jsonl_row = json.loads((tmp_path / "trace.jsonl").read_text(encoding="utf-8").strip())
    assert jsonl_row["answer_text"] == secret_shipped

    # Redacted MedLog payloads contain zero clinical text substrings
    redacted_events = trace.to_medlog_events(content_mode="redacted")
    serialized = json.dumps(redacted_events)
    for forbidden in (
        secret_system,
        secret_question,
        secret_draft,
        secret_shipped,
        "Jane Doe",
        "48210",
    ):
        assert forbidden not in serialized, f"Leaked {forbidden!r} in redacted MedLog payload"

    start_ev = redacted_events[0][1]
    assert start_ev["inputs"]["prompt"].startswith("[redacted:sha256:")
    assert "input_messages" not in start_ev["semantic_context"]
    assert "system_instructions" not in start_ev["semantic_context"]

    out_ev = redacted_events[-1][1]
    assert out_ev["output"]["summary"].startswith("[redacted:sha256:")
    assert ":refs=1]" in out_ev["output"]["summary"]
    assert "output_messages" not in out_ev["semantic_context"]
    assert {
        "role": "input",
        "reference": "Observation/11111111-2222-4333-8444-555555555555",
    } in out_ev["semantic_context"]["fhir"]["references"]


def test_streaming_sse_and_clinician_feedback_relay(monkeypatch):
    monkeypatch.setenv("MEDLOG_ENDPOINT", "http://medlog-receiver.test:5000")
    monkeypatch.setenv("MEDLOG_API_KEY", "test-key")
    monkeypatch.setenv("MEDLOG_CONTENT_MODE", "redacted")
    monkeypatch.setenv("HUB_API_KEY", "secret-hub-token")

    received: List[Dict[str, Any]] = []
    sent_headers: List[Dict[str, str]] = []

    async def fake_post(
        endpoint: str,
        api_key: str,
        events: List[Any],
        *,
        timeout_s: float = 5.0,
        traceparent: Any = None,
    ) -> None:
        sent_headers.append({"traceparent": str(traceparent or "")})
        for path, payload in events:
            received.append({"path": path, "payload": payload})

    monkeypatch.setattr(medlog_trace, "_post_medlog_events_async", fake_post)

    async def fake_execute_profile(execution: engine.ExecutionRequest):
        state = engine._State(messages=list(execution.messages))
        state.answer_text = "Streamed clinical answer [1]."
        state.references = [{"index": 1, "resourceType": "Observation", "resourceUuid": "obs-1"}]
        yield "answer_done", engine._stream_payload(
            state, execution, in_depth={"status": "complete", "answer": ""}
        )
        yield "done", engine._stream_payload(
            state, execution, in_depth={"status": "complete", "answer": ""}
        )

    monkeypatch.setattr("server.openai_compat.execute_profile", fake_execute_profile)

    async def exercise() -> None:
        transport = httpx.ASGITransport(app=app)
        auth = {"Authorization": "Bearer secret-hub-token"}
        incoming_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        async with httpx.AsyncClient(transport=transport, base_url="http://hub.test") as client:
            # Unauthorized feedback call rejected with 401
            unauth = await client.post(
                "/v1/medlog/feedback",
                json={
                    "medlog_run_id": "11111111-1111-4111-8111-111111111111",
                    "output_event_id": "22222222-2222-4222-8222-222222222222",
                    "rating": "positive",
                },
            )
            assert unauth.status_code == 401

            # Named product SSE stream includes traceparent header + x_medlog in done event
            sse_resp = await client.post(
                "/v1/chat/completions",
                headers={**auth, "traceparent": incoming_tp},
                json={
                    "model": "gemma-4-12b",
                    "stream": True,
                    "execution": {"mode": "quick", "preset_id": "quick"},
                    "messages": [{"role": "user", "content": "Latest VL?"}],
                },
            )
            assert sse_resp.status_code == 200
            assert sse_resp.headers.get("traceparent") == incoming_tp
            done_data = None
            current_event = None
            for line in sse_resp.text.splitlines():
                if line.startswith("event: "):
                    current_event = line.split("event: ", 1)[1].strip()
                elif line.startswith("data: ") and current_event == "done":
                    done_data = json.loads(line.split("data: ", 1)[1])
            assert done_data is not None
            x_medlog = done_data["x_medlog"]
            assert x_medlog["traceparent"] == incoming_tp

            # Relay clinician feedback using IDs from SSE x_medlog
            fb_resp = await client.post(
                "/v1/medlog/feedback",
                headers=auth,
                json={
                    "medlog_run_id": x_medlog["run_id"],
                    "output_event_id": x_medlog["output_event_id"],
                    "rating": "positive",
                    "comment": "Patient Jane Doe viral load date was accurate.",
                    "caller_id": "openmrs-chartsearchai",
                    "user_id": "clinician-7",
                    "session": "conv-99",
                    "patient": "pat-uuid-1",
                    "audit_log_id": "42",
                    "traceparent": x_medlog["traceparent"],
                },
            )
            assert fb_resp.status_code == 202
            fb_body = fb_resp.json()
            assert fb_body["status"] == "accepted"
            assert fb_body["content_mode"] == "redacted"
            assert len(fb_body["event_ids"]) == 2

            # Invalid rating rejected with 400
            bad_resp = await client.post(
                "/v1/medlog/feedback",
                headers=auth,
                json={
                    "medlog_run_id": x_medlog["run_id"],
                    "output_event_id": x_medlog["output_event_id"],
                    "rating": "neutral",
                },
            )
            assert bad_resp.status_code == 400

        await medlog_trace.drain_pending_medlog_tasks()

    asyncio.run(exercise())
    assert len(received) == 2
    assert received[0]["path"] == "/event/user-feedback"
    assert received[0]["payload"]["feedback"] == {"feedback_type": "thumbs", "value": "up"}
    assert received[1]["payload"]["feedback"]["feedback_type"] == "text"
    assert received[1]["payload"]["feedback"]["text"].startswith("[redacted:sha256:")
    assert "Jane Doe" not in json.dumps(received)
    assert sent_headers[-1]["traceparent"] == "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
