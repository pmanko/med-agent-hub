"""Unified southbound OpenAI-compatible inference adapter (Ollama, llama.cpp, OpenRouter, Grata)."""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any, AsyncIterator, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple, runtime_checkable

import httpx

from .model_provisioner import ensure_local_model_provisioned
from .tokenizers import count_chat_messages_tokens, infer_tokenizer_family

logger = logging.getLogger(__name__)

# Measured GGUF weights (MiB) for local llama-router LRU VRAM budget management.
PINNED_GGUF_WEIGHT_MIB: Dict[str, int] = {
    "gemma-4-e2b": 2963,
    "gemma-e2b": 2963,
    "gemma-4-e4b": 4747,
    "gemma-e4b": 4747,
    "gemma-4-12b": 12083,
    "gemma-4-12b-q4": 6792,
    "gemma-4-26b": 16162,
    "gemma-26b": 16162,
    "gemma-4-31b": 17475,
    "gemma-31b": 17475,
    "medgemma-1.5-4b": 3939,
    "medgemma-2-e4b": 7800,
    "medgemma-2-26b": 17500,
    "qwen-3-4b": 2382,
    "qwen3-4b": 2382,
    "qwen-3-8b": 5100,
    "qwen3-8b": 5100,
    "qwen-3.5-9b": 9086,
    "qwen3.5-9b": 9086,
    "qwen-3-14b": 8585,
    "qwen3-14b": 8585,
    "qwen-4-35b": 21109,
    "qwen4-35b": 21109,
}

_OPENROUTER_MANDATORY_REASONING_PREFIXES: Tuple[str, ...] = (
    "anthropic/claude-",
    "google/gemini-4-",
    "google/gemini-3",
    "openai/o",
    "openai/gpt-5",
    "openai/gpt-6",
)

_INLINE_THOUGHT_BLOCK_RE = re.compile(
    r"(?:<unused94>.*?<unused95>|<think>.*?</think>)\s*",
    re.DOTALL | re.IGNORECASE,
)
_COMPACT_CITATIONS_RE = re.compile(r"\[(\d+(?:\s*[,/]\s*\d+)+)\]")
_CITATIONS_ARRAY_PREFIX_RE = re.compile(r'"citations"\s*:\s*\[([^\]]*)\]')


@runtime_checkable
class SouthboundConfig(Protocol):
    southbound_provider: str
    llm_base_url: str
    llm_api_key: str
    temperature: float
    reasoning_effort: str
    router_vram_budget_mib: int
    request_timeout_seconds: float


class RouterVramTracker:
    """Best-effort LRU VRAM budget tracker for local ``llama-router`` instances."""

    def __init__(self) -> None:
        self._last_used: Dict[str, float] = {}

    def touch(self, model_id: str) -> None:
        self._last_used[model_id] = time.monotonic()

    def _loaded_model_ids(self, payload: Any) -> List[str]:
        rows = (payload or {}).get("data") or []
        loaded: List[str] = []
        for item in rows:
            if not isinstance(item, Mapping):
                continue
            status = item.get("status") or {}
            state = (
                status.get("value") if isinstance(status, Mapping) else status
            ) or item.get("state") or ""
            if str(state).lower() == "loaded" and item.get("id"):
                loaded.append(str(item["id"]))
        return loaded

    def _model_mib(self, model_id: str) -> int:
        return PINNED_GGUF_WEIGHT_MIB.get(model_id, 6144)

    async def ensure_capacity(
        self,
        client: httpx.AsyncClient,
        *,
        models_url: str,
        unload_url: str,
        headers: Dict[str, str],
        target_model: str,
        budget_mib: int,
    ) -> List[str]:
        """Unload least-recently-used loaded models when ``budget_mib`` would be exceeded."""
        if budget_mib <= 0:
            self.touch(target_model)
            return []
        try:
            resp = await client.get(models_url, headers=headers, timeout=3.0)
            resp.raise_for_status()
            loaded = self._loaded_model_ids(resp.json())
        except Exception:
            self.touch(target_model)
            return []

        if target_model in loaded:
            self.touch(target_model)
            return []

        target_mib = self._model_mib(target_model)
        used_mib = sum(self._model_mib(m) for m in loaded)
        evicted: List[str] = []
        lru_candidates = sorted(loaded, key=lambda m: self._last_used.get(m, 0.0))
        for victim in lru_candidates:
            if used_mib + target_mib <= budget_mib:
                break
            try:
                u_resp = await client.post(
                    unload_url, headers=headers, json={"model": victim}, timeout=10.0
                )
                u_resp.raise_for_status()
                used_mib -= self._model_mib(victim)
                evicted.append(victim)
                self._last_used.pop(victim, None)
            except Exception as exc:
                logger.warning("llama-router failed to unload %s: %s", victim, exc)
        self.touch(target_model)
        return evicted


def strip_inline_thought_blocks(text: str) -> str:
    """Strip Gemma 3 / MedGemma 1.5 ``<unused94>...<unused95>`` and ``<think>...</think>`` blocks."""
    if not text:
        return ""
    lower = text.lower()
    if "<unused94>" not in lower and "<think>" not in lower:
        return text
    cleaned = _INLINE_THOUGHT_BLOCK_RE.sub("", text)
    for open_tag in ("<unused94>", "<think>"):
        idx = cleaned.lower().find(open_tag)
        if idx >= 0:
            brace = cleaned.find("{", idx)
            if brace > idx:
                cleaned = cleaned[:idx] + cleaned[brace:]
    return cleaned


class AnswerJsonDeltaExtractor:
    """Incrementally extract decoded characters of the top-level JSON ``"answer"`` string field."""

    def __init__(self) -> None:
        self._state = "seek_key"
        self._depth = 0
        self._expect_key = False
        self._in_string = False
        self._escape = False
        self._unicode_remaining = 0
        self._unicode_buf = ""
        self._current_string = ""
        self._last_key: Optional[str] = None
        self._pre_json_buf = ""

    def _decode_char(self, ch: str) -> Optional[str]:
        if self._unicode_remaining > 0:
            self._unicode_buf += ch
            self._unicode_remaining -= 1
            if self._unicode_remaining == 0:
                try:
                    code = int(self._unicode_buf, 16)
                except ValueError:
                    code = 0xFFFD
                self._unicode_buf = ""
                return chr(code)
            return None
        if self._escape:
            self._escape = False
            if ch == "n":
                return "\n"
            if ch == "r":
                return "\r"
            if ch == "t":
                return "\t"
            if ch == "u":
                self._unicode_remaining = 4
                self._unicode_buf = ""
                return None
            return ch
        if ch == "\\":
            self._escape = True
            return None
        return ch

    def feed(self, chunk: str) -> str:
        if self._state == "done" or not chunk:
            return ""
        if self._depth == 0 and not self._in_string:
            combined = self._pre_json_buf + chunk
            cleaned = strip_inline_thought_blocks(combined)
            lead = cleaned.lstrip()
            if not lead.startswith("{"):
                low_lead = lead.lower()
                if any(
                    tag.startswith(low_lead) or low_lead.startswith(tag)
                    for tag in ("<unused94>", "<think>")
                ):
                    self._pre_json_buf = cleaned
                    return ""
                brace_idx = cleaned.find("{")
                if brace_idx < 0:
                    self._pre_json_buf = cleaned
                    return ""
                chunk = cleaned[brace_idx:]
                self._pre_json_buf = ""
            else:
                self._pre_json_buf = ""
                chunk = combined
        out: List[str] = []
        for ch in chunk:
            if self._state == "in_answer":
                if not self._escape and self._unicode_remaining == 0 and ch == '"':
                    self._state = "done"
                    break
                decoded = self._decode_char(ch)
                if decoded:
                    out.append(decoded)
                continue
            if self._in_string:
                if not self._escape and self._unicode_remaining == 0 and ch == '"':
                    self._in_string = False
                    if self._depth == 1 and self._expect_key and self._state == "seek_key":
                        self._last_key = self._current_string
                        self._state = "after_key"
                    self._current_string = ""
                    continue
                decoded = self._decode_char(ch)
                if (
                    decoded is not None
                    and self._depth == 1
                    and self._expect_key
                    and self._state == "seek_key"
                ):
                    self._current_string += decoded
                continue
            if ch in " \t\r\n":
                continue
            if self._state == "after_key":
                if ch == ":":
                    self._expect_key = False
                    self._state = "seek_value" if self._last_key == "answer" else "seek_key"
                    self._last_key = None
                else:
                    self._state = "seek_key"
                    self._last_key = None
                continue
            if self._state == "seek_value":
                if ch == '"':
                    self._state = "in_answer"
                    self._escape = False
                    self._unicode_remaining = 0
                    self._unicode_buf = ""
                else:
                    self._state = "done"
                continue
            if ch == '"':
                self._in_string = True
                self._current_string = ""
            elif ch == "{":
                self._depth += 1
                if self._depth == 1:
                    self._expect_key = True
            elif ch == "[":
                self._depth += 1
            elif ch in "}]":
                self._depth = max(0, self._depth - 1)
            elif ch == "," and self._depth == 1:
                self._expect_key = True
                self._state = "seek_key"
        return "".join(out)


def _is_substantive_answer(text: Optional[str]) -> bool:
    ans = (text or "").strip()
    if not ans or not any(ch.isalnum() for ch in ans):
        return False
    return "could not produce a complete answer" not in ans


def _salvage_truncated_answer_envelope(cleaned_raw: str) -> Optional[Dict[str, Any]]:
    """Salvage a completed top-level ``"answer"`` string when trailing ``blocks`` truncate at max_tokens."""
    if not cleaned_raw:
        return None
    extractor = AnswerJsonDeltaExtractor()
    answer = extractor.feed(cleaned_raw)
    if extractor._state != "done" or not _is_substantive_answer(answer):
        return None
    citations: List[int] = []
    cit_match = _CITATIONS_ARRAY_PREFIX_RE.search(cleaned_raw)
    if cit_match:
        for num in re.findall(r"\b\d+\b", cit_match.group(1)):
            val = int(num)
            if val not in citations:
                citations.append(val)
    return {"answer": answer, "citations": citations, "blocks": []}


def normalize_envelope_json(raw: str) -> str:
    """Normalize JSON envelope, strip thought tags, salvage truncated blocks, and expand compact citations."""
    cleaned_raw = strip_inline_thought_blocks(str(raw or "")).strip()
    if cleaned_raw.startswith("```"):
        fence_match = re.search(r"```(?:json)?\s*(\{.*\})\s*```", cleaned_raw, re.S)
        if fence_match:
            cleaned_raw = fence_match.group(1).strip()
    if not cleaned_raw.startswith("{"):
        first_brace = cleaned_raw.find("{")
        last_brace = cleaned_raw.rfind("}")
        if 0 <= first_brace < last_brace:
            cleaned_raw = cleaned_raw[first_brace : last_brace + 1]
    try:
        env = json.loads(cleaned_raw)
    except (json.JSONDecodeError, TypeError):
        salvaged = _salvage_truncated_answer_envelope(cleaned_raw)
        if salvaged is None:
            return raw
        env = salvaged
    if not isinstance(env, dict):
        return raw
    ans = env.get("answer")
    if isinstance(ans, str):
        ans = strip_inline_thought_blocks(ans)
        ans = re.sub(r"\\{2,}\s*:?\s*", "\n", ans)
        ans = ans.replace("\\n", "\n")
        ans = re.sub(r"\n{3,}", "\n\n", ans).strip()
        existing = [c for c in (env.get("citations") or []) if isinstance(c, int)]
        existing_set = set(existing)
        if existing_set:

            def _expand_group(match: re.Match[str]) -> str:
                nums = [int(part.strip()) for part in re.split(r"[,/]", match.group(1))]
                if all(n in existing_set for n in nums):
                    return "".join(f"[{n}]" for n in nums)
                return match.group(0)

            ans = _COMPACT_CITATIONS_RE.sub(_expand_group, ans)
        env["answer"] = ans
        inline = sorted({int(m) for m in re.findall(r"\[(\d+)\]", ans)})
        if inline:
            env["citations"] = sorted(existing_set | set(inline))
    return json.dumps(env)


def _without_json_schema_payload(payload: Mapping[str, Any]) -> Optional[Dict[str, Any]]:
    fmt = payload.get("response_format")
    if not isinstance(fmt, Mapping) or fmt.get("type") != "json_schema":
        return None
    schema_obj = (fmt.get("json_schema") or {}).get("schema")
    retry_payload = dict(payload)
    retry_payload.pop("response_format", None)
    schema_note = (
        "\n\nReturn ONLY a single raw JSON object (no markdown fences) matching this JSON schema:\n"
        + json.dumps(schema_obj, ensure_ascii=False)
        if schema_obj is not None
        else "\n\nReturn ONLY a single raw JSON object (no markdown fences)."
    )
    messages = [dict(m) for m in (payload.get("messages") or [])]
    if messages and str(messages[0].get("role") or "") == "system":
        messages[0]["content"] = str(messages[0].get("content") or "") + schema_note
    else:
        messages.insert(0, {"role": "system", "content": schema_note.strip()})
    retry_payload["messages"] = messages
    return retry_payload


def _fallback_remote_payload(
    payload: Mapping[str, Any], error_body: str
) -> Optional[Dict[str, Any]]:
    err_lower = error_body[:400].lower()
    if "reasoning" in err_lower and "reasoning_effort" in payload:
        return {k: v for k, v in payload.items() if k != "reasoning_effort"}
    retry_payload = _without_json_schema_payload(payload)
    if retry_payload is None and "reasoning_effort" in payload:
        return {k: v for k, v in payload.items() if k != "reasoning_effort"}
    return retry_payload


class SouthboundModelAdapter:
    """Unified OpenAI-compatible southbound transport across local and hosted runtimes."""

    def __init__(
        self,
        config: SouthboundConfig,
        *,
        timeout_seconds: float | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._timeout = (
            timeout_seconds if timeout_seconds is not None else config.request_timeout_seconds
        )
        self._transport = transport
        self.vram_tracker = RouterVramTracker()

    @property
    def _v1_root(self) -> str:
        clean = self.config.llm_base_url.rstrip("/")
        return clean if clean.endswith("/v1") else f"{clean}/v1"

    @property
    def _base_root(self) -> str:
        clean = self.config.llm_base_url.rstrip("/")
        return clean[:-3] if clean.endswith("/v1") else clean

    @property
    def models_url(self) -> str:
        return f"{self._v1_root}/models"

    @property
    def chat_completions_url(self) -> str:
        return f"{self._v1_root}/chat/completions"

    def _async_client(self) -> httpx.AsyncClient:
        kwargs: Dict[str, Any] = {"timeout": self._timeout}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    def _headers(self) -> Dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self.config.llm_api_key:
            headers["Authorization"] = f"Bearer {self.config.llm_api_key}"
        if self.config.southbound_provider == "openrouter":
            headers["X-Title"] = "OpenMRS AI Engine"
        return headers

    def build_chat_payload(
        self,
        *,
        backend_model: str,
        messages: Sequence[Mapping[str, Any]],
        temperature: float | None = None,
        max_tokens: int | None = None,
        response_format: Optional[Dict[str, Any]] = None,
        stream: bool = False,
        repeat_penalty: float | None = 1.15,
        dry_multiplier: float | None = 0.0,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "model": backend_model,
            "messages": [dict(m) for m in messages],
            "stream": stream,
            "temperature": self.config.temperature if temperature is None else temperature,
        }
        if max_tokens is not None:
            payload["max_tokens"] = max_tokens
        if response_format is not None:
            payload["response_format"] = response_format

        prov = self.config.southbound_provider
        is_ollama = prov == "ollama" or str(backend_model).startswith("ollama/")
        is_local_llamacpp = prov in {"llamacpp", "openai-compatible"} and not is_ollama
        if (is_local_llamacpp or is_ollama) and repeat_penalty is not None:
            payload["repeat_penalty"] = repeat_penalty
        if is_local_llamacpp and dry_multiplier is not None:
            payload["dry_multiplier"] = dry_multiplier

        effort = (self.config.reasoning_effort or "none").strip().lower()
        if (prov == "openrouter" or is_ollama) and effort and effort not in {"auto", "default"}:
            if (
                prov == "openrouter"
                and effort == "none"
                and str(backend_model).strip().lower().startswith(_OPENROUTER_MANDATORY_REASONING_PREFIXES)
            ):
                effort = "minimal"
            payload["reasoning_effort"] = effort
        return payload

    def probe_advertised_models(
        self, timeout_seconds: float = 2.5
    ) -> Optional[Dict[str, Dict[str, Any]]]:
        if self.config.southbound_provider in {"openrouter", "grata"}:
            return {} if self.config.llm_api_key else None
        try:
            resp = httpx.get(
                self.models_url, headers=self._headers(), timeout=timeout_seconds
            )
            resp.raise_for_status()
            out: Dict[str, Dict[str, Any]] = {}
            for item in resp.json().get("data") or []:
                if isinstance(item, Mapping) and item.get("id"):
                    out[str(item["id"])] = dict(item)
            return out
        except Exception:
            return None

    async def count_chat_tokens(
        self, backend_model: str, messages: Sequence[Mapping[str, Any]]
    ) -> int:
        """Count chat prompt tokens using the fast deterministic local tokenizer."""
        return count_chat_messages_tokens(
            messages, tokenizer_family=infer_tokenizer_family(backend_model)
        )

    async def preload_model(self, backend_model: str) -> bool:
        """Warm/preload a local Ollama or llama.cpp model into memory."""
        if not backend_model:
            return False
        prov = self.config.southbound_provider
        if prov in {"llamacpp", "openai-compatible"}:
            await ensure_local_model_provisioned(backend_model)
        try:
            async with self._async_client() as client:
                if prov == "ollama":
                    resp = await client.post(
                        f"{self._base_root}/api/generate",
                        headers=self._headers(),
                        json={"model": backend_model, "keep_alive": "15m"},
                        timeout=30.0,
                    )
                    return resp.status_code < 400
                if prov == "llamacpp":
                    await self.vram_tracker.ensure_capacity(
                        client,
                        models_url=self.models_url,
                        unload_url=f"{self._base_root}/models/unload",
                        headers=self._headers(),
                        target_model=backend_model,
                        budget_mib=self.config.router_vram_budget_mib,
                    )
                    resp = await client.post(
                        f"{self._base_root}/models/load",
                        headers=self._headers(),
                        json={"model": backend_model},
                        timeout=60.0,
                    )
                    return resp.status_code < 400
        except Exception as exc:
            logger.warning("preload_model failed for %s: %s", backend_model, exc)
            return False
        return True

    async def complete(
        self,
        *,
        backend_model: str,
        messages: List[Mapping[str, Any]],
        temperature: float | None = 0.0,
        max_tokens: int | None = None,
        response_format: Optional[Dict[str, Any]] = None,
        repeat_penalty: float | None = 1.15,
        dry_multiplier: float | None = 0.0,
    ) -> str:
        if self.config.southbound_provider in {"llamacpp", "openai-compatible"}:
            await ensure_local_model_provisioned(backend_model)
        payload = self.build_chat_payload(
            backend_model=backend_model,
            messages=messages,
            temperature=temperature,
            max_tokens=max_tokens,
            response_format=response_format,
            stream=False,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry_multiplier,
        )
        headers = self._headers()
        async with self._async_client() as client:
            if self.config.southbound_provider == "llamacpp":
                await self.vram_tracker.ensure_capacity(
                    client,
                    models_url=self.models_url,
                    unload_url=f"{self._base_root}/models/unload",
                    headers=headers,
                    target_model=backend_model,
                    budget_mib=self.config.router_vram_budget_mib,
                )
            resp = await client.post(self.chat_completions_url, headers=headers, json=payload)
            if resp.status_code == 400 and self.config.southbound_provider in {"openrouter", "grata"}:
                retry_payload = _fallback_remote_payload(payload, resp.text)
                if retry_payload is not None:
                    resp = await client.post(
                        self.chat_completions_url, headers=headers, json=retry_payload
                    )
            resp.raise_for_status()
            data = resp.json()
        choices = data.get("choices") or []
        if not choices:
            return ""
        msg = choices[0].get("message") or {}
        content = strip_inline_thought_blocks(str(msg.get("content") or "")).strip()
        if content:
            return content
        return strip_inline_thought_blocks(str(msg.get("reasoning_content") or "")).strip()

    async def stream_chunks(
        self,
        *,
        backend_model: str,
        messages: Sequence[Mapping[str, Any]],
        temperature: float | None = 0.0,
        max_tokens: int | None = None,
        response_format: Optional[Dict[str, Any]] = None,
        repeat_penalty: float | None = 1.15,
        dry_multiplier: float | None = 0.0,
    ) -> AsyncIterator[Tuple[str, str]]:
        """Stream ``("reasoning" | "content", text_piece)`` tuples from an SSE endpoint."""
        if self.config.southbound_provider in {"llamacpp", "openai-compatible"}:
            await ensure_local_model_provisioned(backend_model)
        active_payload = self.build_chat_payload(
            backend_model=backend_model,
            messages=messages,
            temperature=temperature,
            max_tokens=max_tokens,
            response_format=response_format,
            stream=True,
            repeat_penalty=repeat_penalty,
            dry_multiplier=dry_multiplier,
        )
        headers = self._headers()
        fallback_attempted = False
        async with self._async_client() as client:
            if self.config.southbound_provider == "llamacpp":
                await self.vram_tracker.ensure_capacity(
                    client,
                    models_url=self.models_url,
                    unload_url=f"{self._base_root}/models/unload",
                    headers=headers,
                    target_model=backend_model,
                    budget_mib=self.config.router_vram_budget_mib,
                )
            while True:
                async with client.stream(
                    "POST", self.chat_completions_url, headers=headers, json=active_payload
                ) as resp:
                    if resp.status_code >= 400:
                        body_str = (await resp.aread()).decode("utf-8", errors="replace")
                        if (
                            resp.status_code == 400
                            and self.config.southbound_provider in {"openrouter", "grata"}
                            and not fallback_attempted
                        ):
                            retry_payload = _fallback_remote_payload(active_payload, body_str)
                            if retry_payload is not None:
                                retry_payload["stream"] = True
                                active_payload = retry_payload
                                fallback_attempted = True
                                continue
                        resp.raise_for_status()
                    saw_content = False
                    reasoning_pieces: List[str] = []
                    async for line in resp.aiter_lines():
                        stripped = line.strip()
                        if not stripped or not stripped.startswith("data:"):
                            continue
                        data_str = stripped[5:].strip()
                        if not data_str or data_str == "[DONE]":
                            continue
                        try:
                            chunk_obj = json.loads(data_str)
                        except ValueError:
                            continue
                        choices = chunk_obj.get("choices") or []
                        if not choices:
                            continue
                        delta = choices[0].get("delta") or {}
                        r_delta = delta.get("reasoning_content") or delta.get("reasoning") or ""
                        if isinstance(r_delta, str) and r_delta:
                            reasoning_pieces.append(r_delta)
                            yield ("reasoning", r_delta)
                        c_delta = delta.get("content") or ""
                        if isinstance(c_delta, str) and c_delta:
                            saw_content = True
                            yield ("content", c_delta)
                    if not saw_content and reasoning_pieces:
                        yield ("content", "".join(reasoning_pieces))
                    break
