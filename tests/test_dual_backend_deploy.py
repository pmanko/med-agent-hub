"""Tests for dual-backend (llama-router + remote OpenAI/OpenRouter) deployment features."""

from __future__ import annotations

import asyncio

import httpx
from fastapi.testclient import TestClient

from server import (
    config,
    context_sources,
    engine,
    levels_loader,
    main,
    model_provisioner,
    openai_compat,
    team,
)


def _set_llm_config(monkeypatch, cfg: config.LLMConfig) -> None:
    for mod in (config, context_sources, engine, main, openai_compat, team):
        monkeypatch.setattr(mod, "llm_config", cfg)


def test_default_mode_uses_offline_exact_tokenizer_and_router_mode_opts_in(monkeypatch):
    monkeypatch.delenv("LLM_TOKENIZER_MODE", raising=False)
    monkeypatch.delenv("MED_AGENT_LLM_TOKENIZER_MODE", raising=False)
    _set_llm_config(monkeypatch, config.LLMConfig(tokenizer_mode="local"))
    assert config.llm_config.use_local_tokenizer is True
    assert isinstance(
        engine._default_token_counter(), context_sources.LocalDeterministicTokenCounter
    )
    assert isinstance(
        context_sources.default_token_counter(),
        context_sources.LocalDeterministicTokenCounter,
    )

    router_cfg = config.LLMConfig(tokenizer_mode="router", provider="openai-compatible")
    _set_llm_config(monkeypatch, router_cfg)
    assert router_cfg.use_local_tokenizer is False
    assert isinstance(engine._default_token_counter(), context_sources.RouterTokenCounter)
    assert isinstance(
        context_sources.default_token_counter(), context_sources.RouterTokenCounter
    )


def test_openrouter_mode_models_endpoint_and_local_tokenizer(monkeypatch):
    cfg = config.LLMConfig(
        provider="openrouter",
        openrouter_base_url="https://openrouter.example/api/v1",
        openrouter_api_key="or-test-key",
        model_map_raw="gemma-e4b=google/gemini-2.5-flash",
    )
    _set_llm_config(monkeypatch, cfg)
    assert cfg.is_openrouter is True
    assert cfg.is_remote_openai is True
    assert cfg.use_local_tokenizer is True
    assert isinstance(
        engine._default_token_counter(), context_sources.LocalDeterministicTokenCounter
    )

    def fail_if_called(*_args, **_kwargs):
        raise AssertionError("OpenRouter product catalog should not probe /v1/models")

    monkeypatch.setattr(openai_compat.httpx, "get", fail_if_called)

    client = TestClient(main.app)
    resp = client.get("/v1/models")
    assert resp.status_code == 200
    body = resp.json()
    by_id = {item["id"]: item for item in body["data"]}
    e4b = by_id["gemma-e4b"]
    assert e4b["available"] is True
    assert e4b["resolved_backend_model"] == "google/gemini-2.5-flash"
    assert by_id["gemma-4-12b"]["available"] is True
    assert {m["id"] for m in body["execution_modes"]} >= {
        "quick",
        "standard",
        "verified",
    }
    assert levels_loader.resolve_backend_model(
        "gemma-e4b", provider=cfg.provider, model_map_raw=cfg.model_map_raw
    ) == "google/gemini-2.5-flash"


def test_openrouter_chat_strips_llama_params_and_normalizes_v1_url(monkeypatch):
    cfg = config.LLMConfig(
        provider="openrouter",
        openrouter_base_url="https://openrouter.example/api/v1",
        openrouter_api_key="or-test-key",
        model_map_raw='{"gemma-e4b": "google/gemini-2.5-flash"}',
    )
    _set_llm_config(monkeypatch, cfg)

    captured = {}

    class FakeClient:
        async def post(self, url, *, json=None, headers=None, timeout=None):
            captured["url"] = url
            captured["json"] = json
            captured["headers"] = headers
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {"message": {"role": "assistant", "content": '{"answer":"ok"}'}}
                    ]
                },
                request=httpx.Request("POST", url),
            )

    counter = context_sources.LocalDeterministicTokenCounter()
    policy = team.ChatBudgetPolicy(
        counter=counter, context_window=24576, reserved_output_tokens=4096
    )
    token = team.activate_chat_budget(policy)
    try:
        msg = asyncio.run(
            team._chat(
                FakeClient(),
                "gemma-e4b",
                [{"role": "user", "content": "Hello"}],
                repeat_penalty=1.15,
                dry_multiplier=0.8,
            )
        )
    finally:
        team.reset_chat_budget(token)

    assert msg["content"] == '{"answer":"ok"}'
    assert captured["url"] == "https://openrouter.example/api/v1/chat/completions"
    assert captured["json"]["model"] == "google/gemini-2.5-flash"
    assert "dry_multiplier" not in captured["json"]
    assert "repeat_penalty" not in captured["json"]
    assert captured["headers"]["Authorization"] == "Bearer or-test-key"
    assert counter.stats()["chat_count_mode"] == "local_deterministic"


def test_optional_hub_api_key_protects_api_but_keeps_health_public(monkeypatch):
    monkeypatch.setenv("HUB_API_KEY", "hub-secret-token")
    _set_llm_config(
        monkeypatch,
        config.LLMConfig(
            provider="openrouter",
            openrouter_api_key="or-test-key",
            hub_api_key="hub-secret-token",
        ),
    )

    client = TestClient(main.app)
    assert client.get("/health").status_code == 200
    assert client.get("/v1/models").status_code == 401
    assert (
        client.get(
            "/v1/models", headers={"Authorization": "Bearer wrong-token"}
        ).status_code
        == 401
    )
    ok = client.get(
        "/v1/models", headers={"Authorization": "Bearer hub-secret-token"}
    )
    assert ok.status_code == 200


def test_model_provisioner_falls_back_to_bundled_manifest(monkeypatch, tmp_path):
    monkeypatch.delenv("LLAMA_MODELS_MANIFEST", raising=False)
    monkeypatch.setenv("LLAMA_MODEL_DIR", str(tmp_path))

    path = model_provisioner._manifest_path()
    assert path is not None
    assert path.name == "llama-router.models.tsv"
    records = model_provisioner.load_pinned_manifest()
    assert "gemma-e4b" in records
    assert model_provisioner.parse_preload_models("gemma-e4b, gemma-e2b, gemma-e4b") == [
        "gemma-e4b",
        "gemma-e2b",
    ]


def test_openrouter_open_weight_presets_resolve_to_live_openrouter_slugs():
    expected = {
        "gemma-26b": "google/gemma-4-26b-a4b-it",
        "gemma-4-26b": "google/gemma-4-26b-a4b-it",
        "gemma-31b": "google/gemma-4-31b-it",
        "gemma-4-31b": "google/gemma-4-31b-it",
        "qwen3.5-9b": "qwen/qwen3.5-9b",
        "qwen-3.5-9b": "qwen/qwen3.5-9b",
        "qwen3-14b": "qwen/qwen3-14b",
        "qwen3.6-35b": "qwen/qwen3.6-35b-a3b",
        "qwen4-35b": "qwen/qwen4-35b-a3b",
        "qwen-4-35b": "qwen/qwen4-35b-a3b",
        "medgemma-2-26b": "google/medgemma-2-26b-a4b-it",
        "medgemma-2-e4b": "google/medgemma-2-e4b-it",
    }
    for alias, slug in expected.items():
        assert levels_loader.resolve_openrouter_model(alias) == slug
        assert (
            levels_loader.resolve_backend_model(alias, provider="openrouter") == slug
        )


def test_router_token_counter_falls_back_cleanly_on_openai_only_litellm_v1_backend():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        return httpx.Response(404, json={"detail": "Not Found"}, request=request)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        counter = context_sources.RouterTokenCounter(
            base_url="https://litellm.example/v1",
            client=client,
        )
        n1 = asyncio.run(counter.count("ollama/gemma4:12b", "Weight: 74 kg on 2025-10-13"))
        n2 = asyncio.run(
            counter.count_chat(
                "ollama/gemma4:12b",
                {"messages": [{"role": "system", "content": "Chart"}, {"role": "user", "content": "Q1"}]},
            )
        )
        assert n1 > 0
        assert n2 > 0
        # /v1 was stripped cleanly rather than producing /v1/tokenize, and 404 cached local fallback
        assert calls == ["https://litellm.example/tokenize"]
        assert counter.stats()["chat_count_mode"] == "local_fallback"
    finally:
        asyncio.run(client.aclose())


def test_ollama_upstream_model_sets_reasoning_effort_none_and_omits_llama_penalties(
    monkeypatch,
):
    cfg = config.LLMConfig(
        base_url="https://litellm.example/v1",
        provider="openai-compatible",
        api_key="test-key",
        tokenizer_mode="local",
        model_map_raw="gemma-4-12b=ollama/gemma4:12b",
    )
    _set_llm_config(monkeypatch, cfg)
    captured = {}

    class FakeClient:
        async def post(self, url, *, json=None, headers=None, timeout=None):
            captured["json"] = json
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {"message": {"role": "assistant", "content": '{"answer":"ok"}'}}
                    ]
                },
                request=httpx.Request("POST", url),
            )

    asyncio.run(
        team._chat(
            FakeClient(),
            "gemma-4-12b",
            [{"role": "system", "content": "Chart"}, {"role": "user", "content": "Q1"}],
            repeat_penalty=1.15,
            dry_multiplier=0.8,
        )
    )
    assert captured["json"]["model"] == "ollama/gemma4:12b"
    assert captured["json"]["reasoning_effort"] == "none"
    assert captured["json"]["num_ctx"] == 65536
    assert captured["json"]["repeat_penalty"] == 1.15
    assert "dry_multiplier" not in captured["json"]


def test_offline_gemma4_tokenizer_prevents_punctuation_inflation_on_large_charts():
    # Simulates a 490-record multi-program HIV chart (like Godwil Kogo, ~36k chars)
    lines = [
        f"[{i}] (2021-02-21) Drug order: Tenofovir/lamivudine/dolutegravir (TLD) 300/300/50 mg tablet. Dose: 1 Tablet Oral Once daily. Quantity: 30 Tablet. Action: NEW"
        if i % 15 == 0
        else f"[{i}] (2024-03-{(i % 28) + 1:02d}) Finding — HIV viral load: Not detected (LDL < 50 copies/mL)"
        for i in range(1, 491)
    ]
    chart_text = "\n".join(lines) + "\n"
    counter = context_sources.LocalDeterministicTokenCounter()
    exact_tokens = asyncio.run(counter.count("gemma-4-12b", chart_text))
    # Old regex chunker inflated 36k-45k char charts past 28k-32k tokens; exact Gemma 4 is ~15k-20k
    assert 10000 <= exact_tokens <= 22000

    records = tuple(
        context_sources.EvidenceRecord(
            stable_id=f"godwil:{i}",
            source="querystore",
            source_priority=50,
            resource_type="Observation",
            resource_uuid=f"uuid-{i}",
            date="2024-03-15",
            text=lines[i - 1].split("] ", 1)[1],
        )
        for i in range(1, 491)
    )
    ledger = context_sources.EvidenceLedger(records, original_text=chart_text)
    budget = context_sources.ContextBudget(
        context_window=49152, reserved_output_tokens=4096
    )
    view = asyncio.run(
        context_sources.select_context(
            ledger,
            question="What was his most recent HIV viral load result?",
            model="gemma-4-12b",
            budget=budget,
            counter=counter,
        )
    )
    assert view.patient_complete is True
    assert len(view.records) == 490

    # Qwen4 35B via tiktoken o200k_base also preserves 100% full-chart invariance (0 excluded records)
    qwen_view = asyncio.run(
        context_sources.select_context(
            ledger,
            question="What was his most recent HIV viral load result?",
            model="qwen/qwen4-35b-a3b",
            budget=budget,
            counter=counter,
        )
    )
    assert qwen_view.patient_complete is True
    assert len(qwen_view.records) == 490


def test_medgemma2_gguf_manifest_and_gemma4_tokenizer_mapping(monkeypatch, tmp_path):
    from server import tokenizers_registry

    monkeypatch.delenv("LLAMA_MODELS_MANIFEST", raising=False)
    monkeypatch.setenv("LLAMA_MODEL_DIR", str(tmp_path))
    records = model_provisioner.load_pinned_manifest()
    assert "medgemma-2-e4b" in records
    assert "medgemma-2-26b" in records
    assert "ggml-org/medgemma-2-E4B-it-GGUF" in records["medgemma-2-e4b"].source_url
    assert "ggml-org/medgemma-2-26B-A4B-it-GGUF" in records["medgemma-2-26b"].source_url
    assert tokenizers_registry.infer_tokenizer_family("medgemma-2-26b") == "gemma4"
    assert tokenizers_registry.infer_tokenizer_family("medgemma-2-e4b") == "gemma4"
    assert tokenizers_registry.infer_tokenizer_family("qwen/qwen4-35b-a3b") == "o200k_base"


def test_openrouter_qwen4_sets_reasoning_effort_none_by_default(monkeypatch):
    cfg = config.LLMConfig(
        provider="openrouter",
        openrouter_base_url="https://openrouter.example/api/v1",
        openrouter_api_key="or-test-key",
    )
    _set_llm_config(monkeypatch, cfg)
    captured = {}

    class FakeClient:
        async def post(self, url, *, json=None, headers=None, timeout=None):
            captured["json"] = json
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {"message": {"role": "assistant", "content": '{"answer":"ok"}'}}
                    ]
                },
                request=httpx.Request("POST", url),
            )

    asyncio.run(
        team._chat(
            FakeClient(),
            "qwen4-35b",
            [{"role": "system", "content": "Chart"}, {"role": "user", "content": "Q1"}],
        )
    )
    assert captured["json"]["model"] == "qwen/qwen4-35b-a3b"
    assert captured["json"]["reasoning_effort"] == "none"


def test_grata_house_1_provider_readiness(monkeypatch):
    unconfigured = config.LLMConfig(
        provider="grata",
        grata_base_url="https://api.grata.example/v1",
        grata_api_key="",
        hub_api_key="",
    )
    _set_llm_config(monkeypatch, unconfigured)
    assert unconfigured.is_grata is True
    assert unconfigured.is_remote_openai is True
    assert unconfigured.use_local_tokenizer is True

    client = TestClient(main.app)
    resp_unauth = client.get("/v1/models")
    assert resp_unauth.status_code == 200
    body_unauth = resp_unauth.json()
    by_id_unauth = {item["id"]: item for item in body_unauth["data"]}
    assert by_id_unauth["grata-house-1-pro"]["available"] is False
    assert by_id_unauth["grata-house-1-pro"]["unavailable_reasons"] == [
        "grata_api_key_not_configured"
    ]
    assert (
        by_id_unauth["grata-house-1-pro"]["resolved_backend_model"] == "house-1.0-pro"
    )
    assert (
        by_id_unauth["grata-house-1-flash"]["resolved_backend_model"]
        == "house-1.0-flash"
    )

    configured = config.LLMConfig(
        provider="grata",
        grata_base_url="https://api.grata.example/v1",
        grata_api_key="grata-test-key",
        hub_api_key="",
    )
    _set_llm_config(monkeypatch, configured)
    resp_ok = client.get("/v1/models")
    assert resp_ok.status_code == 200
    by_id_ok = {item["id"]: item for item in resp_ok.json()["data"]}
    assert by_id_ok["grata-house-1-pro"]["available"] is True
    assert by_id_ok["grata-house-1-flash"]["available"] is True

    captured = {}

    class FakeGrataClient:
        async def post(self, url, *, json=None, headers=None, timeout=None):
            captured["url"] = url
            captured["json"] = json
            captured["headers"] = headers
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {"message": {"role": "assistant", "content": '{"answer":"ok"}'}}
                    ]
                },
                request=httpx.Request("POST", url),
            )

    msg = asyncio.run(
        team._chat(
            FakeGrataClient(),
            "grata-house-1-pro",
            [{"role": "user", "content": "Hello"}],
        )
    )
    assert msg["content"] == '{"answer":"ok"}'
    assert captured["url"] == "https://api.grata.example/v1/chat/completions"
    assert captured["json"]["model"] == "house-1.0-pro"
    assert captured["headers"]["Authorization"] == "Bearer grata-test-key"


def test_medgemma15_unused94_and_think_blocks_stripped_in_streaming_and_envelope():
    import json as _json

    raw = (
        '<unused94>thought\nThe user wants {"answer": "draft"} checked.\n<unused95>\n'
        '{"answer": "Weight was 64 kg [1].", "citations": [], "blocks": []}'
    )
    extractor = team._AnswerJsonDeltaExtractor()
    chunks = [raw[:18], raw[18:55], raw[55:85], raw[85:]]
    streamed = "".join(extractor.feed(c) for c in chunks)
    assert streamed == "Weight was 64 kg [1]."

    normalized = _json.loads(team._normalize_envelope(raw))
    assert normalized["answer"] == "Weight was 64 kg [1]."
    assert normalized["citations"] == [1]
    assert (
        team._message_text({"content": "<unused94>thought\nplan<unused95>Clean text"})
        == "Clean text"
    )


def test_normalize_envelope_salvages_completed_answer_when_blocks_truncate():
    import json as _json

    truncated_blocks = (
        '{"answer": "Weight increased from 58 kg [12] to 64 kg [45].", '
        '"citations": [12, 45, 99], '
        '"blocks": [{"kind": "table", "title": "Weights", "columns": [], "rows": [{"cells": {"v": {"text": "58'
    )
    salvaged = _json.loads(team._normalize_envelope(truncated_blocks))
    assert salvaged["answer"] == "Weight increased from 58 kg [12] to 64 kg [45]."
    assert salvaged["citations"] == [12, 45, 99]
    assert salvaged["blocks"] == []

    # Never salvage an unclosed/truncated answer string
    truncated_answer = '{"answer": "Weight increased from 58 kg [12] to '
    assert team._normalize_envelope(truncated_answer) == truncated_answer
    assert team._answer_fields(team._normalize_envelope(truncated_answer)) == ("", [], [])


def test_openrouter_mandatory_reasoning_models_clamp_none_to_minimal(monkeypatch):
    cfg = config.LLMConfig(
        provider="openrouter",
        openrouter_base_url="https://openrouter.example/api/v1",
        openrouter_api_key="or-test-key",
    )
    _set_llm_config(monkeypatch, cfg)
    seen = []

    class FakeClient:
        async def post(self, url, *, json=None, headers=None, timeout=None):
            seen.append((json["model"], json.get("reasoning_effort")))
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {"message": {"role": "assistant", "content": '{"answer":"ok"}'}}
                    ]
                },
                request=httpx.Request("POST", url),
            )

    for alias in ("claude-sonnet-5.5", "claude-opus-5.5", "gemini-4-hydrogen"):
        asyncio.run(
            team._chat(
                FakeClient(),
                alias,
                [{"role": "user", "content": "Q1"}],
            )
        )
    assert seen == [
        ("anthropic/claude-sonnet-5.5", "minimal"),
        ("anthropic/claude-opus-5.5", "minimal"),
        ("google/gemini-4-hydrogen", "minimal"),
    ]


