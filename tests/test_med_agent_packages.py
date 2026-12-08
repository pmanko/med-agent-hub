"""Tests verifying pure-stdlib `med_agent_core`, `med_agent_runtime`, and package hygiene."""

from __future__ import annotations

import asyncio
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PACKAGES_DIR = ROOT / "packages"

_FORBIDDEN_HEX = (
    "6f70656e636c696e6169",
    "77616873",
    "636174616c797374",
    "6c617961",
    "646973736572746174696f6e",
    "706864",
)


def test_med_agent_core_imports_under_python_dash_s_without_site() -> None:
    core_src = PACKAGES_DIR / "med-agent-core" / "src"
    cmd = [
        sys.executable,
        "-S",
        "-c",
        (
            f"import sys; sys.path.insert(0, {str(core_src)!r}); "
            "import med_agent_core; "
            "assert 'site' not in sys.modules; "
            "assert 'httpx' not in sys.modules; "
            "assert 'med_agent_runtime' not in sys.modules; "
            "print(med_agent_core.__version__)"
        ),
    ]
    proc = subprocess.run(cmd, cwd=str(ROOT), capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert proc.stdout.strip() == "0.1.0"


def test_packages_contain_zero_umbrella_tokens() -> None:
    words = [bytes.fromhex(h).decode("ascii") for h in _FORBIDDEN_HEX]
    pat = re.compile(r"\b(" + "|".join(re.escape(w) for w in words) + r")\b", re.IGNORECASE)
    hits: list[str] = []
    for path in sorted(PACKAGES_DIR.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(ROOT).as_posix()
        if "__pycache__" in rel or ".egg-info" in rel or rel.endswith((".gz", ".pyc", ".whl")):
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        for match in pat.finditer(text):
            hits.append(f"{rel}: {match.group(0)}")
    assert not hits, "Forbidden tokens found in packages/:\n" + "\n".join(hits)


def test_med_agent_core_context_selection_and_table_blocks() -> None:
    from med_agent_core import (
        CHART_MARKER,
        drop_oldest_completed_turns,
        enforce_product_citation_contract,
        normalize_product_blocks,
        split_chart_for_prefix,
        strip_citation_tokens,
    )

    chart = (
        f"{CHART_MARKER}\n"
        "[1] (2026-10-01) Allergy: Sulfonamides\n"
        "[2] (2026-11-01) Observation: Hemoglobin 11.4 g/dL\n"
        "[3] KnowledgeReference (source: knowledge-base): WHO HIV guideline\n"
    )
    prefix, turn = split_chart_for_prefix(chart, has_prefix_context=True)
    assert "[1] (2026-10-01) Allergy: Sulfonamides" in prefix
    assert "[2] (2026-11-01) Observation: Hemoglobin 11.4 g/dL" in prefix
    assert "KnowledgeReference" in turn and "KnowledgeReference" not in prefix

    blocks, b_issues = normalize_product_blocks(
        [
            {
                "kind": "table",
                "title": "Labs",
                "columns": [{"key": "lab", "label": "Lab"}],
                "rows": [{"cells": {"lab": {"text": "Hb 11.4 [2]", "refs": []}}}],
            }
        ]
    )
    assert not b_issues
    fixed, cits, c_issues = enforce_product_citation_contract("Hb is 11.4 [2].", [], blocks)
    assert not c_issues
    assert cits == [2]
    stripped = strip_citation_tokens(fixed)
    assert "11.4" in stripped and "[2]" not in stripped
    kept = drop_oldest_completed_turns(
        [
            {"role": "user", "content": "q1"},
            {"role": "assistant", "content": "a1"},
            {"role": "user", "content": "q2"},
            {"role": "assistant", "content": "a2"},
            {"role": "user", "content": "q3"},
        ],
        1,
    )
    assert [m["content"] for m in kept] == ["q2", "a2", "q3"]


def test_med_agent_runtime_components() -> None:
    from med_agent_core.ports import InconsistentSnapshotError
    from med_agent_runtime.model_provisioner import parse_preload_models
    from med_agent_runtime.patient_ledger_cache import PatientLedgerCache
    from med_agent_runtime.southbound import (
        AnswerJsonDeltaExtractor,
        normalize_envelope_json,
        strip_inline_thought_blocks,
    )
    from med_agent_runtime.tokenizers import count_chat_messages_tokens

    assert parse_preload_models("gemma-4-12b, gemma-e4b, gemma-4-12b") == [
        "gemma-4-12b",
        "gemma-e4b",
    ]
    assert count_chat_messages_tokens([{"role": "user", "content": "Latest creatinine?"}]) > 0
    assert strip_inline_thought_blocks("<think>hidden</think>Visible [1]") == "Visible [1]"

    ext = AnswerJsonDeltaExtractor()
    decoded = ext.feed('{"answer":"Hello \\nworld","citations":[1],"blocks":[]}')
    assert decoded == "Hello \nworld"
    normalized = normalize_envelope_json('```json\n{"answer":"See [1, 2].","citations":[1,2],"blocks":[]}\n```')
    assert "[1][2]" in normalized

    cache = PatientLedgerCache(max_entries=2)
    attempts = 0

    class _FetchRes:
        def __init__(self, records=None, snapshot_id=None, etag=None, not_modified=False):
            self.records = records
            self.snapshot_id = snapshot_id
            self.etag = etag
            self.projection_complete = True
            self.not_modified = not_modified

    async def _run():
        nonlocal attempts

        async def fetch(etag):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise InconsistentSnapshotError("race")
            if etag == "e1":
                return _FetchRes(not_modified=True)
            return _FetchRes(records=[{"id": 1}], snapshot_id="s1", etag="e1")

        first = await cache.get_ledger("pat-1", fetch)
        second = await cache.get_ledger("pat-1", fetch)
        assert first.snapshot_id == "s1"
        assert second.snapshot_version == "s1"
        assert cache.size == 1

    asyncio.run(_run())


def test_openmrs_wire_safety_warnings_temporal_gate_and_needs_review() -> None:
    from dataclasses import dataclass, field
    import json

    from med_agent_core.ports import SafetyCheckOutcome, SafetyWarningItem
    from med_agent_runtime.pipeline import execute_clinical_turn
    from med_agent_runtime.profiles import CompiledExecutionPlan

    @dataclass
    class _Turn:
        question: str
        messages: list
        mappings: list
        temporal_facts: dict
        safety_status: str
        safety_wire: dict
        patient_uuid: str = "pat-1"
        reference_date: str = "2026-11-26"
        chart_text: str = "[1] Drug order: Rifampicin and TLD"
        compact_temporal_text: str = ""
        selected_records: list = field(default_factory=list)
        excluded_record_count: int = 0
        knowledge_lines: list = field(default_factory=list)

    warn = SafetyWarningItem(
        severity="major",
        category="drug_drug",
        summary="Rifampicin + Dolutegravir (Major interaction): Decreases DTG exposure.",
        substances=("dolutegravir", "rifampicin"),
        reference_ids=("ddi-reference:DDInter1590:DDInter582",),
    )
    allergy = SafetyWarningItem(
        severity="major",
        category="drug_allergy",
        summary="Sulfamethoxazole conflicts with documented allergy 'Sulfonamides'.",
        substances=("sulfamethoxazole",),
    )
    outcome = SafetyCheckOutcome(
        status="checked",
        package_id="openmrs-ddinter2-ciel",
        package_version="1.5",
        warnings=(warn, allergy),
    )
    wire = outcome.to_wire_dict()
    assert wire["schema_version"] == "drug_safety.v1"
    assert wire["warnings"][0]["type"] == "interaction"
    assert wire["warnings"][0]["drug"] == "Rifampicin + Dolutegravir"
    assert wire["warnings"][0]["detail"] == warn.summary
    assert wire["warnings"][0]["severity"] == "Major"
    assert wire["warnings"][1]["type"] == "contraindication"
    assert wire["warnings"][1]["drug"] == "Sulfamethoxazole"

    class _FakeSouthbound:
        async def stream_chunks(self, **_kwargs):
            yield (
                "content",
                json.dumps(
                    {
                        "answer": "Patient is taking Rifampicin and Dolutegravir [1].",
                        "citations": [1],
                        "blocks": [],
                    }
                ),
            )

        async def complete(self, **_kwargs) -> str:
            return json.dumps(
                {
                    "answer_ok": False,
                    "errors": [{"wrong": "missed dose adjustment", "chart": "50mg BID"}],
                }
            )

    assembled = _Turn(
        question="What HIV and TB meds is the patient taking?",
        messages=[{"role": "user", "content": "What HIV and TB meds is the patient taking?"}],
        mappings=[
            {
                "index": 1,
                "resourceType": "drug_order",
                "resourceUuid": "ord-1",
                "date": "2026-11-01",
                "text": "Rifampicin and TLD",
            }
        ],
        temporal_facts={"reference_date": "2026-11-26", "date_ledger": ["2026-11-01"]},
        safety_status="checked",
        safety_wire=wire,
    )
    plan = CompiledExecutionPlan(
        model_alias="gemma-4-12b",
        resolved_backend_model="gemma-4-12b",
        mode="fast_checked",
        staged=True,
        indepth=False,
        review_pass=True,
        temporal_check="enforce",
    )

    async def _run_turn():
        events = []
        async for ev_name, payload in execute_clinical_turn(
            model_name="gemma-4-12b",
            plan=plan,
            assembled=assembled,
            southbound=_FakeSouthbound(),  # type: ignore[arg-type]
            prompt_loader_fn=lambda _n: "Review prompt",
        ):
            events.append((ev_name, payload))
        return events

    events = asyncio.run(_run_turn())
    by_name = {name: payload for name, payload in events}
    assert by_name["answer_done"]["safetyWarnings"] == wire["warnings"]
    assert "temporalGate" in by_name["answer_done"]
    assert by_name["done"]["safetyWarnings"] == wire["warnings"]
    assert "temporalGate" in by_name["done"]
    assert by_name["done"]["answerValidation"]["status"] == "needs_review"

    # Non-blocking temporal gate downgrades date mismatch to warn without triggering needs_review
    class _DateMismatchSouthbound:
        async def stream_chunks(self, **_kwargs):
            yield (
                "content",
                json.dumps(
                    {
                        "answer": "Last visit was 2026-06-01 [1].",
                        "citations": [1],
                        "blocks": [],
                    }
                ),
            )

        async def complete(self, **_kwargs) -> str:
            return json.dumps({"answer_ok": True, "errors": []})

    nonblocking_events = asyncio.run(
        (
            lambda: _collect(
                execute_clinical_turn(
                    model_name="gemma-4-12b",
                    plan=CompiledExecutionPlan(
                        model_alias="gemma-4-12b",
                        resolved_backend_model="gemma-4-12b",
                        mode="fast",
                        staged=False,
                        indepth=False,
                        review_pass=False,
                        temporal_check="enforce",
                    ),
                    assembled=_Turn(
                        question="When was the last visit?",
                        messages=[{"role": "user", "content": "When was the last visit?"}],
                        mappings=assembled.mappings,
                        temporal_facts={
                            "reference_date": "2026-11-26",
                            "date_ledger": ["2026-11-01"],
                            "last_visit": "2026-11-01",
                        },
                        safety_status="checked",
                        safety_wire=wire,
                    ),
                    southbound=_DateMismatchSouthbound(),  # type: ignore[arg-type]
                )
            )
        )()
    )
    nb_by_name = {name: payload for name, payload in nonblocking_events}
    assert nb_by_name["done"]["temporalGate"]["status"] == "warn"
    assert nb_by_name["done"]["temporalGate"]["applied"] == "none"
    assert nb_by_name["done"]["answerValidation"]["status"] == "checked"
    assert any(
        i.get("status") == "warn" for i in nb_by_name["done"]["answerValidation"]["issues"]
    )


async def _collect(gen):
    out = []
    async for item in gen:
        out.append(item)
    return out
