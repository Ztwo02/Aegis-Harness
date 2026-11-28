"""Three-layer resilient OpenAI-compatible & DeepSeek streaming gateway."""

from __future__ import annotations

import asyncio
import json
import os
import re
from collections import Counter, deque
from collections.abc import AsyncIterator, Sequence
from time import monotonic
from typing import Any, Self

import httpx
from pydantic import Field, JsonValue

from aegis_harness.core.loop import ModelDelta, StreamNotice, ToolCall
from aegis_harness.core.types import Contract, NonEmpty, Phase, TokenUsage

_TOKEN_RE = re.compile(r"[\u4e00-\u9fff]|[a-zA-Z0-9_]+|[^\s]")
_RETRYABLE_STATUS = frozenset({408, 409, 429, 500, 502, 503, 504})


class GatewayError(RuntimeError):
    """Non-recoverable or retry-exhausted LLM gateway failure."""


class StreamGuardTripped(GatewayError):
    """Mid-stream degenerate repetition triggered a circuit break."""


class MalformedToolCallError(GatewayError):
    """The streamed tool call fragments could not form valid JSON arguments."""


class EmptyStreamError(GatewayError):
    """The model stream finished without producing content or tool calls."""


class _RetryableStatusError(GatewayError):
    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}")
        self.status_code = status_code


class GatewayConfig(Contract):
    api_key: str = ""
    base_url: NonEmpty = "https://api.deepseek.com/v1"
    model: NonEmpty = "deepseek-chat"
    temperature: float = Field(default=0.0, ge=0.0, le=1.5)
    top_p: float = Field(default=1.0, gt=0.0, le=1.0)
    max_tokens: int = Field(default=2048, gt=0, le=65536)
    timeout_seconds: float = Field(default=60.0, gt=0)
    max_retries: int = Field(default=3, ge=0, le=6)
    backoff_base_seconds: float = Field(default=0.2, ge=0.0)
    ngram_size: int = Field(default=12, ge=3)
    ngram_repeat_threshold: int = Field(default=4, ge=2)
    max_char_run: int = Field(default=64, ge=8)
    seed: int | None = None

    @classmethod
    def from_env(cls) -> Self:
        api_key = os.environ.get("DEEPSEEK_API_KEY") or os.environ.get("OPENAI_API_KEY") or ""
        base_url = os.environ.get("AEGIS_LLM_BASE_URL", "https://api.deepseek.com/v1").rstrip("/")
        model = os.environ.get("AEGIS_LLM_MODEL", "deepseek-chat")
        temperature = float(os.environ.get("AEGIS_LLM_TEMPERATURE", "0.0"))
        max_tokens = int(os.environ.get("AEGIS_LLM_MAX_TOKENS", "2048"))
        return cls(
            api_key=api_key,
            base_url=base_url,
            model=model,
            temperature=temperature,
            max_tokens=max_tokens,
        )


class StreamGuard:
    """Incremental N-gram, cycle, and character-run repetition detector."""

    def __init__(
        self,
        *,
        ngram_size: int = 12,
        repeat_threshold: int = 4,
        max_char_run: int = 64,
        window_tokens: int = 512,
    ) -> None:
        if ngram_size < 3 or repeat_threshold < 2 or max_char_run < 8:
            raise ValueError("invalid StreamGuard thresholds")
        self.ngram_size = ngram_size
        self.repeat_threshold = repeat_threshold
        self.max_char_run = max_char_run
        self._tail_chars = ""
        self._tokens: deque[str] = deque(maxlen=window_tokens)
        self._ngram_counts: Counter[tuple[str, ...]] = Counter()
        self._ngram_ring: deque[tuple[str, ...]] = deque(
            maxlen=max(1, window_tokens - ngram_size + 1)
        )

    def feed(self, chunk: str) -> None:
        if not chunk:
            return
        self._check_char_runs(chunk)
        for token in _TOKEN_RE.findall(chunk):
            self._tokens.append(token)
            self._check_periodic_cycle()
            self._check_ngram_frequency()

    def _check_char_runs(self, chunk: str) -> None:
        combined = self._tail_chars + chunk
        keep = self.max_char_run * 2
        self._tail_chars = combined[-keep:]
        if len(self._tail_chars) < self.max_char_run:
            return
        segment = self._tail_chars[-self.max_char_run :]
        for width in range(1, 5):
            pattern = segment[-width:]
            expected = (pattern * ((self.max_char_run // width) + 1))[: self.max_char_run]
            if segment == expected:
                raise StreamGuardTripped(
                    f"character pattern {pattern!r} repeated for {self.max_char_run} chars"
                )

    def _check_periodic_cycle(self) -> None:
        tokens = list(self._tokens)
        max_width = min(24, len(tokens) // self.repeat_threshold)
        for width in range(1, max_width + 1):
            span = width * self.repeat_threshold
            tail = tokens[-span:]
            unit = tail[-width:]
            if tail == unit * self.repeat_threshold:
                raise StreamGuardTripped(
                    f"periodic {width}-token cycle repeated {self.repeat_threshold} times"
                )

    def _check_ngram_frequency(self) -> None:
        if len(self._tokens) < self.ngram_size:
            return
        tokens = list(self._tokens)
        gram = tuple(tokens[-self.ngram_size :])
        if len(self._ngram_ring) == self._ngram_ring.maxlen:
            evicted = self._ngram_ring[0]
            self._ngram_counts[evicted] -= 1
            if self._ngram_counts[evicted] <= 0:
                del self._ngram_counts[evicted]
        self._ngram_ring.append(gram)
        self._ngram_counts[gram] += 1
        if self._ngram_counts[gram] >= self.repeat_threshold:
            raise StreamGuardTripped(
                f"{self.ngram_size}-gram repeated {self.repeat_threshold} times in window"
            )


def _extract_usage(raw_usage: dict[str, Any], model: str, start: float, ttft_ms: float | None) -> TokenUsage:
    prompt_tokens = int(raw_usage.get("prompt_tokens") or 0)
    completion_tokens = int(raw_usage.get("completion_tokens") or 0)
    total_tokens = int(raw_usage.get("total_tokens") or (prompt_tokens + completion_tokens))
    hit = raw_usage.get("prompt_cache_hit_tokens")
    if hit is None:
        details = raw_usage.get("prompt_tokens_details")
        if isinstance(details, dict):
            hit = details.get("cached_tokens")
    hit_tokens = max(0, int(hit or 0))
    miss = raw_usage.get("prompt_cache_miss_tokens")
    miss_tokens = (
        max(0, int(miss)) if miss is not None else max(0, prompt_tokens - hit_tokens)
    )
    return TokenUsage(
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        total_tokens=total_tokens,
        prompt_cache_hit_tokens=hit_tokens,
        prompt_cache_miss_tokens=miss_tokens,
        model=model,
        latency_ms=round((monotonic() - start) * 1000.0, 2),
        ttft_ms=round(ttft_ms, 2) if ttft_ms is not None else None,
    )


def _assemble_tool_calls(buffers: dict[int, dict[str, str]]) -> list[ToolCall]:
    calls: list[ToolCall] = []
    for idx in sorted(buffers):
        buf = buffers[idx]
        call_id = buf.get("id", "").strip()
        name = buf.get("name", "").strip()
        raw_args = buf.get("arguments", "").strip()
        if not call_id or not name:
            raise MalformedToolCallError(f"incomplete tool call at index {idx}")
        if not raw_args:
            parsed: dict[str, JsonValue] = {}
        else:
            try:
                loaded = json.loads(raw_args)
            except json.JSONDecodeError as exc:
                raise MalformedToolCallError(
                    f"invalid JSON arguments for tool {name}: {exc}"
                ) from exc
            if not isinstance(loaded, dict):
                raise MalformedToolCallError(f"tool {name} arguments must decode to a JSON object")
            parsed = loaded
        calls.append(ToolCall(id=call_id, name=name, args=parsed))
    return calls


class LLMGateway:
    """OpenAI-compatible streaming client with Sampling Guard, StreamGuard & CacheBust retry."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.config = config
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(config.timeout_seconds),
            transport=transport,
        )
        self.usage_history: list[TokenUsage] = []
        self.last_usage: TokenUsage | None = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def build_payload(
        self,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
        *,
        attempt: int = 0,
        cache_bust: bool = False,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": self.config.model,
            "messages": list(messages),
            "stream": True,
            "stream_options": {"include_usage": True},
            "temperature": self.config.temperature,
            "top_p": self.config.top_p,
            "max_tokens": self.config.max_tokens,
        }
        if self.config.seed is not None:
            payload["seed"] = self.config.seed
        if attempt > 0:
            payload["seed"] = (self.config.seed or 0) + attempt * 9973
            if cache_bust:
                payload["temperature"] = min(1.0, max(0.2, self.config.temperature + 0.15 * attempt))
                payload["presence_penalty"] = min(1.0, 0.3 * attempt)
        if tools:
            payload["tools"] = [{"type": "function", "function": dict(tool)} for tool in tools]
        return payload

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json", "Accept": "text/event-stream"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        return headers

    def _endpoint(self) -> str:
        return f"{self.config.base_url.rstrip('/')}/chat/completions"

    async def stream(
        self,
        phase: Phase,
        messages: Sequence[dict[str, Any]],
        tools: Sequence[dict[str, Any]],
    ) -> AsyncIterator[ModelDelta]:
        del phase
        cache_bust = False
        for attempt in range(self.config.max_retries + 1):
            payload = self.build_payload(messages, tools, attempt=attempt, cache_bust=cache_bust)
            emitted_any = False
            try:
                async for delta in self._stream_once(payload):
                    if delta.text:
                        emitted_any = True
                    yield delta
                return
            except (
                StreamGuardTripped,
                MalformedToolCallError,
                EmptyStreamError,
                _RetryableStatusError,
                httpx.TransportError,
                httpx.TimeoutException,
            ) as exc:
                is_semantic = isinstance(
                    exc, (StreamGuardTripped, MalformedToolCallError, EmptyStreamError)
                )
                cache_bust = cache_bust or is_semantic
                if attempt >= self.config.max_retries:
                    if isinstance(exc, GatewayError):
                        raise
                    raise GatewayError(f"LLM request failed after retries: {exc}") from exc
                if isinstance(exc, StreamGuardTripped):
                    yield ModelDelta(
                        reset=emitted_any,
                        notice=StreamNotice(
                            name="llm.stream_guard",
                            data={"attempt": attempt + 1, "reason": str(exc)},
                        ),
                    )
                    emitted_any = False
                yield ModelDelta(
                    reset=emitted_any,
                    notice=StreamNotice(
                        name="llm.retry",
                        data={
                            "attempt": attempt + 1,
                            "error": type(exc).__name__,
                            "reason": str(exc),
                            "cache_bust": cache_bust,
                        },
                    ),
                )
                delay = self.config.backoff_base_seconds * (2**attempt)
                if delay > 0:
                    await asyncio.sleep(delay)

    async def _stream_once(self, payload: dict[str, Any]) -> AsyncIterator[ModelDelta]:
        start = monotonic()
        ttft_ms: float | None = None
        guard = StreamGuard(
            ngram_size=self.config.ngram_size,
            repeat_threshold=self.config.ngram_repeat_threshold,
            max_char_run=self.config.max_char_run,
        )
        tool_buffers: dict[int, dict[str, str]] = {}
        raw_usage: dict[str, Any] | None = None
        response_model = self.config.model
        saw_signal = False

        async with self._client.stream(
            "POST", self._endpoint(), headers=self._headers(), json=payload
        ) as response:
            if response.status_code >= 400:
                detail = (await response.aread()).decode("utf-8", errors="replace")[:500]
                if response.status_code in _RETRYABLE_STATUS:
                    raise _RetryableStatusError(response.status_code, detail)
                raise GatewayError(f"HTTP {response.status_code}: {detail}")

            async for raw_line in response.aiter_lines():
                line = raw_line.strip()
                if not line or line.startswith(":") or not line.startswith("data:"):
                    continue
                data_str = line[5:].strip()
                if data_str == "[DONE]":
                    break
                try:
                    chunk = json.loads(data_str)
                except json.JSONDecodeError as exc:
                    raise MalformedToolCallError(f"invalid SSE JSON chunk: {exc}") from exc
                if not isinstance(chunk, dict):
                    continue
                if isinstance(chunk.get("model"), str) and chunk["model"]:
                    response_model = chunk["model"]
                if isinstance(chunk.get("usage"), dict):
                    raw_usage = chunk["usage"]
                choices = chunk.get("choices")
                if not isinstance(choices, list) or not choices:
                    continue
                delta = choices[0].get("delta")
                if not isinstance(delta, dict):
                    continue
                content = delta.get("content")
                if isinstance(content, str) and content:
                    saw_signal = True
                    if ttft_ms is None:
                        ttft_ms = (monotonic() - start) * 1000.0
                    guard.feed(content)
                    yield ModelDelta(text=content)
                tool_calls = delta.get("tool_calls")
                if isinstance(tool_calls, list):
                    for fragment in tool_calls:
                        if not isinstance(fragment, dict):
                            continue
                        saw_signal = True
                        if ttft_ms is None:
                            ttft_ms = (monotonic() - start) * 1000.0
                        idx = int(fragment.get("index", 0))
                        entry = tool_buffers.setdefault(
                            idx, {"id": "", "name": "", "arguments": ""}
                        )
                        if isinstance(fragment.get("id"), str) and fragment["id"]:
                            entry["id"] += fragment["id"]
                        fn = fragment.get("function")
                        if isinstance(fn, dict):
                            if isinstance(fn.get("name"), str) and fn["name"]:
                                entry["name"] += fn["name"]
                            if isinstance(fn.get("arguments"), str) and fn["arguments"]:
                                entry["arguments"] += fn["arguments"]

        calls = _assemble_tool_calls(tool_buffers)
        if not saw_signal and not calls:
            raise EmptyStreamError("model stream ended without content or tool calls")
        for call in calls:
            yield ModelDelta(call=call)
        if raw_usage is not None:
            usage = _extract_usage(raw_usage, response_model, start, ttft_ms)
            self.last_usage = usage
            self.usage_history.append(usage)
            yield ModelDelta(usage=usage)
