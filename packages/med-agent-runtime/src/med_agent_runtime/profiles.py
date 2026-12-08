"""Declarative execution-mode and model-alias registry."""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

import yaml

_ALIAS_SHORTCUTS: Dict[str, str] = {
    "gemma-e2b": "gemma-4-e2b",
    "gemma-e4b": "gemma-4-e4b",
    "gemma-e4b-q8": "gemma-4-e4b",
    "gemma-26b": "gemma-4-26b",
    "gemma-26b-a4b": "gemma-4-26b",
    "gemma-4-26b-a4b": "gemma-4-26b",
    "gemma-31b": "gemma-4-31b",
    "qwen3-4b": "qwen-3-4b",
    "qwen3-8b": "qwen-3-8b",
    "qwen3.5-9b": "qwen-3.5-9b",
    "qwen3-14b": "qwen-3-14b",
    "qwen4-35b": "qwen-4-35b",
    "qwen4-35b-a3b": "qwen-4-35b",
    "qwen-4-35b-a3b": "qwen-4-35b",
    "gemini-hydrogen": "gemini-4-hydrogen",
}


@dataclass(frozen=True)
class CompiledExecutionPlan:
    model_alias: str
    resolved_backend_model: str
    mode: str
    staged: bool
    indepth: bool
    review_pass: bool
    temporal_check: str
    context_window: int = 49152
    reserved_output_tokens: int = 4096
    answer_prompt: str = "synthesis-answer"
    review_prompt: str = "validation-label-answer"
    indepth_prompt: str = "synthesis-indepth"


def load_catalog(path: Path) -> Dict[str, Any]:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return dict(data or {})


def parse_model_map(raw: str) -> Dict[str, str]:
    """Parse JSON object or ``k=v`` CSV model overrides."""
    text = str(raw or "").strip()
    if not text:
        return {}
    if text.startswith("{"):
        parsed = json.loads(text)
        if not isinstance(parsed, Mapping):
            raise ValueError("LLM_MODEL_MAP JSON must be an object mapping model ids")
        return {
            str(k).strip(): str(v).strip()
            for k, v in parsed.items()
            if str(k).strip() and str(v).strip()
        }
    out: Dict[str, str] = {}
    for pair in text.split(","):
        part = pair.strip()
        if not part or "=" not in part:
            continue
        k, v = part.split("=", 1)
        if k.strip() and v.strip():
            out[k.strip()] = v.strip()
    return out


def resolve_backend_model(
    model_alias: str,
    *,
    provider: str,
    model_map_raw: str = "",
    catalog: Mapping[str, Any] | None = None,
    catalog_path: Optional[Path] = None,
) -> str:
    clean = str(model_alias or "").strip()
    overrides = parse_model_map(model_map_raw)
    if clean in overrides:
        return overrides[clean]
    canonical = _ALIAS_SHORTCUTS.get(clean, clean)
    if canonical in overrides:
        return overrides[canonical]
    cat = catalog if catalog is not None else (load_catalog(catalog_path) if catalog_path else {})
    models = cat.get("models") or {}
    entry = models.get(canonical) or models.get(clean) or {}
    key = "llamacpp" if provider == "openai-compatible" else provider
    return str(entry.get(key) or entry.get("llamacpp") or clean)


def compile_execution_plan(
    model_alias: str,
    execution: Mapping[str, Any] | None,
    *,
    provider: str,
    model_map_raw: str = "",
    catalog: Mapping[str, Any] | None = None,
    catalog_path: Optional[Path] = None,
) -> CompiledExecutionPlan:
    cat = catalog if catalog is not None else (load_catalog(catalog_path) if catalog_path else {})
    modes = cat.get("execution_modes") or {}
    default_mode = str(cat.get("default_mode") or "quick")

    clean_alias = str(model_alias or "").strip()
    inferred_mode: str | None = None
    if ":" in clean_alias:
        base_part, _, suffix_part = clean_alias.rpartition(":")
        suffix_mode = suffix_part.strip().lower()
        if base_part.strip() and suffix_mode in modes:
            clean_alias = base_part.strip()
            inferred_mode = suffix_mode

    exec_obj = dict(execution or {})
    mode = str(exec_obj.get("mode") or inferred_mode or default_mode).strip()
    if mode not in modes:
        raise ValueError(f"Unsupported execution mode '{mode}'. Supported: {sorted(modes)}")
    spec = modes[mode]
    indepth = (
        bool(exec_obj["indepth"])
        if "indepth" in exec_obj and exec_obj["indepth"] is not None
        else bool(spec.get("indepth_default", False))
    )
    resolved = resolve_backend_model(
        clean_alias, provider=provider, model_map_raw=model_map_raw, catalog=cat
    )
    canonical = _ALIAS_SHORTCUTS.get(clean_alias, clean_alias)
    model_entry = (cat.get("models") or {}).get(canonical) or {}
    context_window = int(
        exec_obj.get("context_window") or model_entry.get("context_window") or 49152
    )
    reserved_output_tokens = int(
        exec_obj.get("reserved_output_tokens")
        or model_entry.get("reserved_output_tokens")
        or 4096
    )
    return CompiledExecutionPlan(
        model_alias=clean_alias,
        resolved_backend_model=resolved,
        mode=mode,
        staged=bool(spec.get("staged", True)),
        indepth=indepth,
        review_pass=bool(spec.get("review_pass", False)),
        temporal_check=str(spec.get("temporal_check", "deterministic")),
        context_window=context_window,
        reserved_output_tokens=reserved_output_tokens,
        answer_prompt=str(spec.get("answer_prompt") or "synthesis-answer"),
        review_prompt=str(spec.get("review_prompt") or "validation-label-answer"),
        indepth_prompt=str(spec.get("indepth_prompt") or "synthesis-indepth"),
    )
