from __future__ import annotations

import hashlib
from dataclasses import replace

import pytest
import rfc8785

from server.levels_loader import (
    ModelNotFoundError,
    Profile,
    catalyst_query_profile_evidence,
    catalyst_query_profile_ids,
    catalyst_query_profile_metadata,
    compile_execution_spec,
    compile_profile,
    execution_modes_metadata,
    get_catalyst_query_profile,
    get_profile,
    profile_ids,
    profile_metadata,
    resolve_temporal_policy,
    validate_catalyst_query_profiles,
    validate_profiles,
)
from server.prompt_loader import load_prompt


def test_configured_catalog_contains_only_current_product_eval_and_debug_profiles():
    assert profile_ids() == []
    assert {mode["id"] for mode in execution_modes_metadata()} == {
        "quick",
        "fast_checked",
        "standard",
        "verified",
        "agree",
        "team",
        "bare_eval",
    }
    with pytest.raises(ModelNotFoundError):
        get_profile("single-12b-checked")


def test_default_product_profile_is_human_readable_single_12b():
    profile = compile_execution_spec("gemma-4-12b", {"mode": "standard", "preset_id": "standard"})

    assert profile.id == "standard"
    assert profile.workflow == "clinical_answer"
    assert profile.topology == "single"
    assert "orchestrator" not in profile.models
    assert set(profile.models.values()) == {"gemma-4-12b"}
    assert profile.supplemental_sources == ("knowledge-base",)
    assert profile.stages == (
        "context",
        "answer",
        "gate",
        "resolve_refs",
        "final_resolve_refs",
        "indepth",
        "indepth_gate",
    )


def test_experimental_e2b_profile_changes_only_the_fast_answer_writer():
    base = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    profile = compile_execution_spec(
        "gemma-e2b",
        {
            "mode": "verified",
            "verifier_model": "gemma-e4b",
            "grounding_model": "gemma-e4b",
            "indepth_model": "gemma-e4b",
        },
    )

    assert profile.topology == "single"
    assert "orchestrator" not in profile.models
    assert profile.models == {
        "answer": "gemma-e2b",
        "review": "gemma-e4b",
        "grounding": "gemma-e4b",
        "indepth": "gemma-e4b",
    }
    assert profile.stages == base.stages
    assert profile.policies == base.policies
    assert profile.context_window == 49152
    assert profile.reserved_output_tokens == 4096
    assert profile.exact_tokenizer is True
    assert profile.supplemental_sources == ("knowledge-base",)
    assert profile.knobs["answer"]["temperature"] == 0


def test_product_profiles_temporal_cannot_weaken_enforce():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})

    assert profile.context_window > profile.reserved_output_tokens > 0
    assert profile.exact_tokenizer is True
    assert profile.policies["temporal_gate"] == "enforce"
    assert profile.policies["temporal_render"] == "compact"
    explicit_full = compile_execution_spec(
        "gemma-e4b", {"mode": "verified", "checks": {"temporal_render": "full"}}
    )
    assert explicit_full.policies["temporal_render"] == "full"
    assert resolve_temporal_policy(
        profile, {"temporal": False, "temporal_gate": "off"}
    ) == (True, "enforce")


@pytest.mark.parametrize(
    ("model", "temporal_gate"),
    [
        ("gemma-e4b", "off"),
        ("gemma-e4b", "enforce"),
        ("gemma-4-12b", "off"),
        ("gemma-4-12b", "enforce"),
    ],
)
def test_answer_path_evaluation_profiles_have_matched_exact_context(
    model: str, temporal_gate: str
):
    profile = compile_execution_spec(
        model, {"mode": "bare_eval", "checks": {"temporal": temporal_gate}}
    )

    assert profile.visibility == "evaluation"
    assert profile.default is False
    assert profile.topology == "single"
    assert profile.stages == ("context", "answer", "gate")
    assert profile.models == {"answer": model}
    assert profile.prompts == {"answer": "synthesis-answer"}
    assert profile.policies["output"] == "bare"
    assert profile.policies["answer_contract"] == "chart_answer"
    assert profile.policies["temporal_gate"] == temporal_gate
    assert profile.policies["temporal_render"] == "compact"
    assert profile.context_window == 49152
    assert profile.reserved_output_tokens == 4096
    assert profile.exact_tokenizer is True
    assert profile.supplemental_sources == ("knowledge-base",)
    assert profile.knobs["answer"]["temperature"] == 0


def test_non_advertised_product_envelope_temporal_cannot_weaken_enforce():
    profile = replace(compile_execution_spec("gemma-31b", {"mode": "team"}), visibility="debug")

    assert profile.visibility != "product"
    assert profile.output_mode == "product"
    assert resolve_temporal_policy(
        profile, {"temporal": False, "temporal_gate": "off"}
    ) == (True, "enforce")


def test_product_envelope_requires_exact_budget_even_when_not_advertised():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    experimental = replace(
        profile,
        visibility="experimental",
        exact_tokenizer=False,
        context_window=0,
        reserved_output_tokens=0,
    )

    with pytest.raises(ValueError, match="product-envelope.*exact context budget"):
        compile_profile(experimental)


def test_low_level_answer_leg_remains_minimal_and_experimental():
    profile = get_profile(
        "answer:gemma-4-12b@synthesis-date-output-contract~warn~temp0"
    )

    assert profile.low_level_leg is True
    assert profile.stages == ("context", "answer", "gate")
    assert "answer_contract" not in profile.policies
    assert profile.policies["temporal_gate"] == "warn"
    assert profile.knobs["answer"]["temperature"] == 0.0
    assert resolve_temporal_policy(
        profile, {"temporal": False, "temporal_gate": "off"}
    ) == (False, "off")


def test_invalid_answer_contract_is_rejected_at_compile_time():
    profile = compile_execution_spec("gemma-e4b", {"mode": "bare_eval"})
    bad = replace(profile, policies={**profile.policies, "answer_contract": "typo"})

    with pytest.raises(ValueError, match="invalid answer contract"):
        compile_profile(bad)


def test_invalid_grounding_order_is_rejected_at_compile_time():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    bad = replace(
        profile,
        stages=(
            "context",
            "answer",
            "gate",
            "resolve_refs",
            "final_resolve_refs",
            "ground_verdicts",
            "review",
            "gate",
            "indepth",
            "indepth_gate",
        ),
    )

    with pytest.raises(ValueError, match="ground_verdicts.*review"):
        compile_profile(bad)


def test_final_reference_resolution_before_review_is_rejected_at_compile_time():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    bad = replace(
        profile,
        stages=(
            "context",
            "answer",
            "gate",
            "resolve_refs",
            "final_resolve_refs",
            "review",
            "gate",
            "ground_verdicts",
            "indepth",
            "indepth_gate",
        ),
    )

    with pytest.raises(ValueError, match="final_resolve_refs.*review"):
        compile_profile(bad)


def test_answer_without_immediate_gate_is_rejected_at_compile_time():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    bad = replace(
        profile,
        stages=(
            "context",
            "answer",
            "resolve_refs",
            "gate",
            "review",
            "gate",
            "final_resolve_refs",
            "ground_verdicts",
            "indepth",
            "indepth_gate",
        ),
    )

    with pytest.raises(ValueError, match="answer must be followed by gate"):
        compile_profile(bad)


def test_unknown_model_is_a_structured_error_not_backend_passthrough():
    with pytest.raises(ModelNotFoundError) as caught:
        get_profile("definitely-not-configured")

    assert caught.value.code == "model_not_found"
    assert "definitely-not-configured" in str(caught.value)


def test_discovery_metadata_is_authoritative_and_dynamic_legs_are_not_advertised():
    mode_ids = [mode["id"] for mode in execution_modes_metadata()]
    assert "verified" in mode_ids
    assert all(not mode_id.startswith("answer:") for mode_id in mode_ids)

    compiled = compile_execution_spec("gemma-e4b", {"mode": "verified", "preset_id": "verified-e4b"})
    metadata = profile_metadata(compiled, available=True)
    configuration_digest = metadata.pop("profile_configuration_digest")
    prompt_digests = metadata.pop("role_prompt_digests")
    assert metadata == {
        "id": "verified-e4b",
        "label": "verified-e4b",
        "workflow": "clinical_answer",
        "staged": True,
        "validation": True,
        "temporal_enforcement": "enforce",
        "available": True,
        "default": False,
        "selection_priority": 100,
        "topology": "single",
        "visibility": "product",
        "stages": list(compiled.stages),
        "required_models": ["gemma-e4b"],
        "role_models": {
            "answer": "gemma-e4b",
            "review": "gemma-e4b",
            "grounding": "gemma-e4b",
            "indepth": "gemma-e4b",
        },
        "role_knobs": {"answer": {"temperature": 0}},
        "context_window": 24576,
        "exact_tokenizer": True,
        "unavailable_reasons": [],
    }
    assert configuration_digest.startswith("sha256:")
    assert len(configuration_digest) == len("sha256:") + 64
    answer_digest = (
        "sha256:"
        + hashlib.sha256(load_prompt("synthesis-answer").encode("utf-8")).hexdigest()
    )
    assert prompt_digests["answer"] == {
        "configured_prompt": "synthesis-answer",
        "system_prompt_sha256": {"synthesis-answer": answer_digest},
    }
    assert set(prompt_digests["review"]["system_prompt_sha256"]) == {
        "validation-label-answer",
        "validation-label-indepth",
    }


def test_profile_and_prompt_digests_are_deterministic_and_separate():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})

    first = profile_metadata(profile, available=True)
    second = profile_metadata(profile, available=False)
    renamed = profile_metadata(replace(profile, label="Changed label"), available=True)
    reprioritized = profile_metadata(
        replace(profile, selection_priority=profile.selection_priority + 1),
        available=True,
    )
    with_different_sources = profile_metadata(
        replace(profile, supplemental_sources=("different-source",)),
        available=True,
    )

    assert (
        first["profile_configuration_digest"] == second["profile_configuration_digest"]
    )
    assert first["role_prompt_digests"] == second["role_prompt_digests"]
    assert (
        first["profile_configuration_digest"] != renamed["profile_configuration_digest"]
    )
    assert (
        first["profile_configuration_digest"]
        != reprioritized["profile_configuration_digest"]
    )
    assert (
        first["profile_configuration_digest"]
        != with_different_sources["profile_configuration_digest"]
    )
    assert first["role_prompt_digests"] == renamed["role_prompt_digests"]


def test_stage_plan_derives_discovery_capabilities_without_manual_flags():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    metadata = profile_metadata(profile, available=True)

    assert metadata["staged"] is True
    assert metadata["validation"] is True


def test_unconsumed_legacy_staged_profiles_are_removed():
    assert "med-agent-team-staged-12b" not in profile_ids()
    assert "med-agent-team-staged-12b-validated" not in profile_ids()


def test_only_one_configured_profile_is_default():
    assert profile_ids() == []


def test_all_configured_profiles_and_prompts_validate_at_startup():
    profiles = validate_profiles()
    assert len(profiles) == len(execution_modes_metadata()) + 1


def test_catalyst_uses_the_same_profile_schema_with_caller_owned_orchestration():
    assert catalyst_query_profile_ids() == [
        "catalyst-query-e4b-qwen14b",
        "catalyst-query-gemma-4-e4b",
        "catalyst-query-gemma-4-12b",
        "catalyst-query-gemma-4-12b-qwen2.5-14b-checked",
        "catalyst-query-gemma-4-12b-q4-checked",
        "catalyst-query-qwen-coder-1.5b",
    ]
    profile = get_catalyst_query_profile("catalyst-query-e4b-qwen14b")

    assert isinstance(profile, Profile)
    assert profile.workflow == "catalyst_query"
    assert profile.topology == "caller"
    assert profile.policies["orchestration_owner"] == "catalyst"
    assert profile.models == {
        "query_generate": "gemma-e4b",
        "query_review": "qwen2.5-14b",
    }
    assert profile.stages == (
        "context",
        "query_generate",
        "query_lint",
        "query_review",
        "query_finalize",
    )
    assert profile.output_contracts == ("catalyst.query.v1",)
    for profile_id in catalyst_query_profile_ids():
        configured = get_catalyst_query_profile(profile_id)
        assert all(role_knobs["maxTokens"] == 2048 for role_knobs in configured.knobs.values())
    fast_writer = get_catalyst_query_profile("catalyst-query-gemma-4-e4b")
    assert fast_writer.label == "Faster question preparation"
    assert fast_writer.models == {"query_generate": "gemma-e4b"}
    assert fast_writer.stages == (
        "context",
        "query_generate",
        "query_lint",
        "query_finalize",
    )
    assert fast_writer.policies["collaborative_review"] is False
    unavailable = catalyst_query_profile_metadata(
        fast_writer, backend_models={"gemma-4-12b-q4"}
    )
    assert unavailable["available"] is False
    assert unavailable["unavailable_reasons"] == [
        "model_not_advertised:gemma-e4b"
    ]
    available = catalyst_query_profile_metadata(
        fast_writer, backend_models={"gemma-e4b"}
    )
    assert available["available"] is True
    assert available["unavailable_reasons"] == []

    writer_only = get_catalyst_query_profile("catalyst-query-gemma-4-12b")
    assert writer_only.label == "Standard question preparation"
    assert writer_only.models == {"query_generate": "gemma-4-12b-q4"}
    assert writer_only.stages == (
        "context",
        "query_generate",
        "query_lint",
        "query_finalize",
    )
    assert writer_only.policies["collaborative_review"] is False
    validated = validate_catalyst_query_profiles()
    assert len(validated) == len(catalyst_query_profile_ids())
    assert validated[:3] == (profile, fast_writer, writer_only)


def test_catalyst_query_models_are_llama_server_aliases():
    """Every Catalyst role model must name a llama-server (GGUF) alias.

    The MVP stack routes Hub through the llama.cpp router, so a provider-prefixed
    or MLX-suffixed id (an LM Studio alias) is never advertised by the backend and
    silently strands the profile as `model_not_advertised`.
    """
    for profile_id in catalyst_query_profile_ids():
        profile = get_catalyst_query_profile(profile_id)
        for role, model in profile.models.items():
            assert "/" not in model, f"{profile_id}.{role} is provider-prefixed: {model}"
            assert not model.endswith("-mlx"), (
                f"{profile_id}.{role} is an MLX alias: {model}"
            )

        # Clinical execution/discovery cannot accidentally run a caller-owned SQL
        # profile through the ChartSearchAI stage engine.
        assert profile.id not in profile_ids()
        with pytest.raises(ModelNotFoundError):
            get_profile(profile.id)


def test_catalyst_prompt_evidence_uses_workbench_sha256_contract():
    profile = get_catalyst_query_profile("catalyst-query-e4b-qwen14b")
    evidence = catalyst_query_profile_evidence(profile)

    for public_role, profile_role in (
        ("writer", "query_generate"),
        ("reviewer", "query_review"),
    ):
        prompt_name = profile.prompts[profile_role]
        expected = hashlib.sha256(load_prompt(prompt_name).encode("utf-8")).hexdigest()
        assert evidence[public_role]["systemPrompt"]["promptDigest"] == expected
        assert len(expected) == 64
        assert not expected.startswith("sha256:")

    assert len(evidence["profileDigest"]) == 64
    compact = {
        **evidence,
        "writer": {
            **evidence["writer"],
            "systemPrompt": {
                key: value
                for key, value in evidence["writer"]["systemPrompt"].items()
                if key != "text"
            },
        },
        "reviewer": {
            **evidence["reviewer"],
            "systemPrompt": {
                key: value
                for key, value in evidence["reviewer"]["systemPrompt"].items()
                if key != "text"
            },
        },
    }
    compact.pop("profileDigest")
    assert (
        evidence["profileDigest"] == hashlib.sha256(rfc8785.dumps(compact)).hexdigest()
    )


def test_compiled_profile_configuration_is_immutable():
    profile = compile_execution_spec("gemma-e4b", {"mode": "verified"})
    with pytest.raises(TypeError):
        profile.models["answer"] = "different"
    with pytest.raises(TypeError):
        profile.knobs["answer"]["temperature"] = 0.5


@pytest.mark.parametrize(
    ("writer", "execution", "models", "grounding", "review_prompt", "review_temperature"),
    [
        (
            "gemma-4-12b",
            {
                "mode": "verified",
                "verifier_model": "qwen3.5-9b",
                "checks": {"grounding": "folded"},
            },
            {
                "answer": "gemma-4-12b",
                "review": "qwen3.5-9b",
                "grounding": "gemma-4-12b",
                "indepth": "gemma-4-12b",
            },
            "folded",
            "validation-verify",
            0,
        ),
        (
            "gemma-31b",
            {
                "mode": "verified",
                "verifier_model": "qwen3.5-9b",
                "grounding_model": "qwen3.5-9b",
                "checks": {"grounding": "separate"},
                "knobs": {"review": {"temperature": 0.7}},
            },
            {
                "answer": "gemma-31b",
                "review": "qwen3.5-9b",
                "grounding": "qwen3.5-9b",
                "indepth": "gemma-31b",
            },
            "separate",
            "validation-verify",
            0.7,
        ),
    ],
)
def test_checked_answer_arms_change_only_their_declared_choice(
    writer, execution, models, grounding, review_prompt, review_temperature
):
    default = compile_execution_spec(writer, {"mode": "verified"})
    arm = compile_execution_spec(writer, execution)

    assert arm.visibility == "product"
    assert not arm.default
    assert arm.stages == default.stages
    # The verifier arms ask verification questions; every other prompt is the default's.
    assert {role: prompt for role, prompt in arm.prompts.items() if role != "review"} == {
        role: prompt for role, prompt in default.prompts.items() if role != "review"
    }
    assert arm.prompts["review"] == review_prompt
    assert arm.supplemental_sources == default.supplemental_sources
    assert (arm.context_window, arm.reserved_output_tokens, arm.exact_tokenizer) == (
        default.context_window,
        default.reserved_output_tokens,
        default.exact_tokenizer,
    )
    assert dict(arm.models) == (models or dict(default.models))
    assert arm.policies["review"] == {
        **default.policies["review"],
        "grounding": grounding,
    }
    assert {k: v for k, v in arm.policies.items() if k != "review"} == {
        k: v for k, v in default.policies.items() if k != "review"
    }
    expected_knobs = {
        role: dict(role_knobs) for role, role_knobs in default.knobs.items()
    }
    if review_temperature is not None:
        expected_knobs["review"] = {"temperature": review_temperature}
    assert {
        role: dict(role_knobs) for role, role_knobs in arm.knobs.items()
    } == expected_knobs


@pytest.mark.parametrize(
    ("writer", "execution", "expected_model", "expected_temp"),
    [
        (
            "gemma-4-12b",
            {
                "mode": "verified",
                "verifier_model": "qwen3.5-9b",
                "checks": {"grounding": "folded"},
            },
            "gemma-4-12b",
            0.0,
        ),
        (
            "gemma-31b",
            {
                "mode": "verified",
                "verifier_model": "qwen3.5-9b",
                "grounding_model": "qwen3.5-9b",
                "checks": {"grounding": "separate"},
                "knobs": {"review": {"temperature": 0.7}},
            },
            "qwen3.5-9b",
            0.7,
        ),
    ],
)
def test_cross_family_checked_answer_arms_pass_checker_temperature_to_grounding(
    writer: str,
    execution: dict,
    expected_model: str,
    expected_temp: float,
    monkeypatch: pytest.MonkeyPatch,
):
    import asyncio
    from server import engine, team

    profile = compile_execution_spec(writer, execution)
    default_sampling = engine._sampling(
        engine.ExecutionRequest(
            profile=compile_execution_spec("gemma-4-12b", {"mode": "verified"}),
            messages=[{"role": "user", "content": "What was the weight?"}],
        )
    )
    assert default_sampling["grounding_temperature"] is None
    sampling = engine._sampling(
        engine.ExecutionRequest(
            profile=profile,
            messages=[{"role": "user", "content": "What was the weight?"}],
        )
    )
    assert sampling["review_temperature"] == expected_temp
    assert sampling["grounding_temperature"] == expected_temp

    captured: list[dict] = []

    async def fake_chat(_client, model, _messages, **kwargs):
        captured.append({"model": model, **kwargs})
        return {"content": '{"pairs": [{"facts": [{"fact": "71 kg", "status": "found"}]}]}'}

    monkeypatch.setattr(team, "_chat", fake_chat)

    verdicts = asyncio.run(
        team._entailment_verdicts(
            None,
            profile.models.get("grounding") or profile.models["review"],
            [("2026-01-01 Weight: 71 kg", "Weight was 71 kg.")],
            temperature=sampling["grounding_temperature"],
        )
    )
    assert verdicts[0]["support"] == "supported"
    assert captured[-1]["model"] == expected_model
    assert captured[-1]["temperature"] == expected_temp


def test_verifier_answer_review_retains_checked_questions_and_findings(
    monkeypatch: pytest.MonkeyPatch,
):
    import asyncio
    from server import team

    async def fake_chat(_client, _model, _messages, **_kwargs):
        return {
            "content": (
                '{"answer_ok": true, "errors": [], '
                '"checked": [{"question": "Was weight 71 kg?", "chart": "[1] 2026-01-26 Weight: 71 kg"}]}'
            )
        }

    monkeypatch.setattr(team, "_chat", fake_chat)
    steps: list[dict] = []
    _content, _conf, _ans, _val, _gate, _orig = asyncio.run(
        team._review_existing_answer(
            None,
            messages=[{"role": "user", "content": "What was the weight?"}],
            gathered="",
            chart="[1] 2026-01-26 Weight: 71 kg",
            temporal_facts=None,
            temporal_gate_mode="off",
            reviewer_model="qwen3.6-35b",
            reviewer_prompt="validation-verify",
            validator_temperature=0.7,
            validator_repeat_penalty=None,
            validator_dry=0.0,
            max_tokens=256,
            steps=steps,
            payload_override={
                "schema_version": "answer_to_review.v1",
                "original_question": "What was the weight?",
                "answer": "Weight was 71 kg [1].",
                "citations": [1],
                "blocks": [],
            },
        )
    )
    review_step = next(step for step in steps if step.get("role") == "answer_review")
    assert review_step["checked"] == [
        {"question": "Was weight 71 kg?", "chart": "[1] 2026-01-26 Weight: 71 kg"}
    ]


def test_quick_mode_defaults_to_single_llm_call_with_findings_and_deterministic_checks():
    profile = compile_execution_spec("gemma-4-12b", {"mode": "quick", "preset_id": "gemma-4-12b"})

    assert profile.id == "gemma-4-12b"
    assert profile.stages == (
        "context",
        "answer",
        "gate",
        "resolve_refs",
        "final_resolve_refs",
    )
    assert list(profile.models.keys()) == ["answer"]
    assert profile.policies["output"] == "product"
    assert profile.policies["temporal_gate"] == "enforce"
    assert profile.policies["drug_safety"] is True
    assert profile.policies["confidence"] == "findings"

    explicit_levels = compile_execution_spec(
        "gemma-4-12b", {"mode": "quick", "checks": {"confidence": "levels"}}
    )
    assert explicit_levels.policies["confidence"] == "levels"


def test_compile_execution_spec_rejects_unknown_roles_and_non_positive_budgets():
    with pytest.raises(ValueError, match="execution.roles has unknown keys"):
        compile_execution_spec(
            "gemma-4-12b", {"mode": "quick", "roles": {"answr": "qwen3.5-9b"}}
        )

    for field in ("context_window", "reserved_output_tokens"):
        for bad_value in (0, -100, True):
            with pytest.raises(ValueError, match="positive integer"):
                compile_execution_spec(
                    "gemma-4-12b", {"mode": "bare_eval", field: bad_value}
                )

    with pytest.raises(ValueError, match="must exceed"):
        compile_execution_spec(
            "gemma-4-12b",
            {"mode": "bare_eval", "context_window": 4096, "reserved_output_tokens": 4096},
        )
