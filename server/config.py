"""Runtime configuration for the med-agent-hub service."""

from __future__ import annotations

import os
import re
import subprocess
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(dotenv_path=os.getenv("UVICORN_ENV_FILE", ".env"))


@dataclass(frozen=True)
class LLMConfig:
    """OpenAI-compatible backend used by hub stages."""

    base_url: str = (
        os.getenv("LLM_BASE_URL")
        or os.getenv("MED_AGENT_LLM_BASE_URL")
        or "http://localhost:8077"
    )
    provider: str = (
        os.getenv("LLM_PROVIDER")
        or os.getenv("MED_AGENT_LLM_PROVIDER")
        or "openai-compatible"
    )
    api_key: str = os.getenv("LLM_API_KEY") or os.getenv("MED_AGENT_LLM_API_KEY", "")
    openrouter_base_url: str = os.getenv(
        "OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1"
    )
    openrouter_api_key: str = os.getenv("OPENROUTER_API_KEY") or os.getenv(
        "MED_AGENT_OPENROUTER_API_KEY", ""
    )
    grata_base_url: str = os.getenv(
        "GRATA_BASE_URL", "https://api.grata.ai/v1"
    )
    grata_api_key: str = os.getenv("GRATA_API_KEY") or os.getenv(
        "MED_AGENT_GRATA_API_KEY", ""
    )
    tokenizer_mode: str = (
        os.getenv("LLM_TOKENIZER_MODE")
        or os.getenv("MED_AGENT_LLM_TOKENIZER_MODE")
        or "local"
    )
    model_map_raw: str = os.getenv("LLM_MODEL_MAP") or os.getenv(
        "MED_AGENT_LLM_MODEL_MAP", ""
    )
    hub_api_key: str = os.getenv("HUB_API_KEY", "")
    ollama_num_ctx: int = int(
        os.getenv("LLM_OLLAMA_NUM_CTX")
        or os.getenv("MED_AGENT_OLLAMA_NUM_CTX")
        or "65536"
    )
    reasoning_effort: str = os.getenv("LLM_REASONING_EFFORT", "none")
    temperature: float = float(os.getenv("LLM_TEMPERATURE", "0.2"))
    max_tokens: int = int(os.getenv("LLM_MAX_TOKENS", "2000"))
    request_timeout_seconds: float = float(
        os.getenv("LLM_REQUEST_TIMEOUT_SECONDS", "600")
    )

    @property
    def is_openrouter(self) -> bool:
        return (self.provider or "").strip().lower() == "openrouter"

    @property
    def is_grata(self) -> bool:
        return (self.provider or "").strip().lower() == "grata"

    @property
    def is_remote_openai(self) -> bool:
        return (self.provider or "").strip().lower() in {
            "openrouter",
            "grata",
            "openai",
            "remote",
            "litellm",
            "ollama",
            "vllm",
        }

    @property
    def effective_base_url(self) -> str:
        if self.is_openrouter:
            return self.openrouter_base_url
        if self.is_grata:
            return self.grata_base_url
        return self.base_url

    @property
    def effective_api_key(self) -> str:
        if self.is_openrouter:
            return (self.openrouter_api_key or self.api_key or "").strip()
        if self.is_grata:
            return (self.grata_api_key or self.api_key or "").strip()
        return (self.api_key or "").strip()

    @property
    def use_local_tokenizer(self) -> bool:
        mode = (self.tokenizer_mode or "local").strip().lower()
        if mode in {"local", "exact"}:
            return True
        if mode == "auto":
            return True
        return (self.provider or "").strip().lower() in {
            "openrouter",
            "grata",
            "litellm",
            "ollama",
            "vllm",
        }


@dataclass(frozen=True)
class QueryStoreConfig:
    """Optional patient-record source; inline context works without it."""

    base_url: str = os.getenv("QUERYSTORE_BASE_URL", "")
    username: str = os.getenv("QUERYSTORE_USERNAME", "")
    password: str = os.getenv("QUERYSTORE_PASSWORD", "")

    @property
    def enabled(self) -> bool:
        return all((self.base_url.strip(), self.username.strip(), self.password))

    @property
    def partially_configured(self) -> bool:
        values = (self.base_url.strip(), self.username.strip(), self.password)
        return any(values) and not all(values)


@dataclass(frozen=True)
class ShrConfig:
    """Optional Central HAPI FHIR v8 Shared Health Record (SHR) source."""

    base_url: str = os.getenv("SHR_FHIR_BASE_URL", "")
    default_plan_definition: str = os.getenv(
        "SHR_DEFAULT_CQL_PLAN_DEFINITION", "who-smart-hiv-viral-load-l3"
    )
    timeout_seconds: float = float(os.getenv("SHR_FHIR_TIMEOUT_SECONDS", "30"))

    @property
    def enabled(self) -> bool:
        return bool(self.base_url.strip())


llm_config = LLMConfig()
querystore_config = QueryStoreConfig()
shr_config = ShrConfig()


SYNTH_REPEAT_PENALTY = float(os.getenv("SYNTH_REPEAT_PENALTY", "1.15"))
ORCHESTRATOR_DRY_MULTIPLIER = float(os.getenv("ORCHESTRATOR_DRY_MULTIPLIER", "0.0"))
EXPERT_DRY_MULTIPLIER = float(os.getenv("EXPERT_DRY_MULTIPLIER", "0.8"))
# Off by default: with DRY on the writer garbled copied dates (2026-01_26) and scored the same
# without it (run 8dacd7b1, 27 October 2026).
SYNTH_DRY_MULTIPLIER = float(os.getenv("SYNTH_DRY_MULTIPLIER", "0.0"))

_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def resolve_hub_build_revision() -> str:
    """Return the exact source commit or an empty string when provenance is unavailable."""
    configured = os.getenv("HUB_BUILD_REVISION", "").strip().lower()
    if configured:
        return configured if _COMMIT_SHA_RE.fullmatch(configured) else ""
    try:
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=Path(__file__).resolve().parents[1],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip().lower()
    except (OSError, subprocess.CalledProcessError):
        return ""
    return revision if _COMMIT_SHA_RE.fullmatch(revision) else ""


def validate_config() -> None:
    if (llm_config.tokenizer_mode or "local").strip().lower() not in {
        "router",
        "local",
        "exact",
        "auto",
    }:
        raise ValueError(
            "LLM_TOKENIZER_MODE must be one of 'router', 'local', 'exact', or 'auto'."
        )
    if llm_config.is_openrouter:
        if not (llm_config.openrouter_base_url or "").strip():
            raise ValueError(
                "OPENROUTER_BASE_URL must identify the OpenRouter API endpoint."
            )
    elif llm_config.is_grata:
        if not (llm_config.grata_base_url or "").strip():
            raise ValueError(
                "GRATA_BASE_URL must identify the Grata House API endpoint."
            )
    elif not llm_config.base_url:
        raise ValueError(
            "LLM_BASE_URL must identify the OpenAI-compatible model router."
        )
    if llm_config.request_timeout_seconds <= 0:
        raise ValueError(
            "LLM_REQUEST_TIMEOUT_SECONDS must be a positive number of seconds."
        )
    if not resolve_hub_build_revision():
        raise ValueError(
            "HUB_BUILD_REVISION must be the 40-character Git commit for packaged deployments."
        )
    if querystore_config.partially_configured:
        raise ValueError(
            "QUERYSTORE_BASE_URL, QUERYSTORE_USERNAME, and QUERYSTORE_PASSWORD "
            "must be set together; leave all three empty to disable Querystore."
        )
    if shr_config.timeout_seconds <= 0:
        raise ValueError(
            "SHR_FHIR_TIMEOUT_SECONDS must be a positive number of seconds."
        )
