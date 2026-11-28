import json

import httpx
import pytest

from aegis_harness.core.events import EventBus
from aegis_harness.core.loop import LoopLimits, MicroLoop
from aegis_harness.core.types import Phase
from aegis_harness.reliability.llm_gateway import (
    GatewayConfig,
    GatewayError,
    LLMGateway,
    StreamGuard,
    StreamGuardTripped,
)
from aegis_harness.tools.registry import NoArgs, ToolContext, ToolKind, ToolRegistry


def _sse_body(*chunks: dict[str, object]) -> bytes:
    lines = [f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n" for chunk in chunks]
    lines.append("data: [DONE]\n\n")
    return "".join(lines).encode("utf-8")


async def test_gateway_streams_text_tool_calls_and_deepseek_cache_telemetry():
    captured: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        body = _sse_body(
            {"model": "deepseek-chat", "choices": [{"delta": {"content": "Checking "}}]},
            {"model": "deepseek-chat", "choices": [{"delta": {"content": "stock."}}]},
            {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_1",
                                    "function": {"name": "read_", "arguments": '{"sku":'},
                                }
                            ]
                        }
                    }
                ]
            },
            {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "function": {"name": "stock", "arguments": '"SKU-100"}'},
                                }
                            ]
                        }
                    }
                ]
            },
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 1000,
                    "completion_tokens": 40,
                    "total_tokens": 1040,
                    "prompt_cache_hit_tokens": 800,
                    "prompt_cache_miss_tokens": 200,
                },
            },
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)

    config = GatewayConfig(api_key="sk-test", backoff_base_seconds=0.0)
    messages = [{"role": "system", "content": "sys"}, {"role": "user", "content": "go"}]
    tools = [{"name": "read_stock", "description": "Read", "parameters": {"type": "object"}}]

    async with LLMGateway(config, transport=httpx.MockTransport(handler)) as gateway:
        deltas = [d async for d in gateway.stream(Phase.INVESTIGATE, messages, tools)]

    assert "".join(d.text for d in deltas) == "Checking stock."
    calls = [d.call for d in deltas if d.call is not None]
    assert len(calls) == 1
    assert calls[0].id == "call_1" and calls[0].name == "read_stock"
    assert calls[0].args == {"sku": "SKU-100"}
    assert gateway.last_usage is not None
    assert gateway.last_usage.prompt_cache_hit_tokens == 800
    assert gateway.last_usage.prompt_cache_miss_tokens == 200
    assert gateway.last_usage.cache_hit_rate == pytest.approx(0.8)
    assert gateway.last_usage.ttft_ms is not None
    assert captured[0]["stream"] is True
    assert captured[0]["stream_options"] == {"include_usage": True}
    assert captured[0]["messages"] == messages


async def test_gateway_parses_openai_cached_tokens_fallback():
    def handler(request: httpx.Request) -> httpx.Response:
        body = _sse_body(
            {"choices": [{"delta": {"content": "ok"}}]},
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 500,
                    "completion_tokens": 10,
                    "prompt_tokens_details": {"cached_tokens": 350},
                },
            },
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)

    async with LLMGateway(
        GatewayConfig(backoff_base_seconds=0.0), transport=httpx.MockTransport(handler)
    ) as gateway:
        _ = [d async for d in gateway.stream(Phase.INVESTIGATE, [{"role": "user", "content": "x"}], [])]

    assert gateway.last_usage is not None
    assert gateway.last_usage.prompt_cache_hit_tokens == 350
    assert gateway.last_usage.prompt_cache_miss_tokens == 150
    assert gateway.last_usage.cache_hit_rate == pytest.approx(0.7)


@pytest.mark.parametrize(
    "chunks",
    [
        ["looping token " * 4] * 4,
        ["库存异常重复检查 "] * 5,
        ["a" * 32, "a" * 32],
    ],
)
def test_stream_guard_detects_english_cjk_and_char_run_loops(chunks):
    guard = StreamGuard(ngram_size=4, repeat_threshold=3, max_char_run=48)
    with pytest.raises(StreamGuardTripped):
        for chunk in chunks:
            guard.feed(chunk)


async def test_cache_bust_retry_recovers_in_microloop_without_mutating_prefix(tmp_path):
    payloads: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payloads.append(json.loads(request.content))
        if len(payloads) == 1:
            body = _sse_body(
                {"choices": [{"delta": {"content": "bad loop "}}]},
                {"choices": [{"delta": {"content": "repeat me " * 6}}]},
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)
        if len(payloads) == 2:
            body = _sse_body(
                {
                    "choices": [
                        {
                            "delta": {
                                "tool_calls": [
                                    {
                                        "index": 0,
                                        "id": "bad_1",
                                        "function": {"name": "inspect", "arguments": "{broken"},
                                    }
                                ]
                            }
                        }
                    ]
                }
            )
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)
        body = _sse_body(
            {"choices": [{"delta": {"content": "Clean recovery."}}]},
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 200,
                    "completion_tokens": 12,
                    "prompt_cache_hit_tokens": 150,
                    "prompt_cache_miss_tokens": 50,
                },
            },
        )
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=body)

    registry = ToolRegistry(tmp_path / "artifacts.db")

    async def inspect_tool(args: NoArgs, ctx: ToolContext) -> str:
        return "ok"

    registry.register("inspect", "Inspect", ToolKind.READ_ONLY, NoArgs, inspect_tool)
    bus = EventBus()
    config = GatewayConfig(
        temperature=0.0,
        seed=42,
        ngram_size=3,
        ngram_repeat_threshold=3,
        backoff_base_seconds=0.0,
        max_retries=3,
    )
    async with LLMGateway(config, transport=httpx.MockTransport(handler)) as gateway:
        with bus.subscribe("s1") as events:
            result = await MicroLoop(gateway, registry, bus, LoopLimits()).run(
                ToolContext("s1", Phase.INVESTIGATE, "0" * 64), "check"
            )

    assert result.text == "Clean recovery."
    assert len(payloads) == 3
    assert payloads[0]["messages"] == payloads[1]["messages"] == payloads[2]["messages"]
    assert payloads[0]["temperature"] == 0.0 and payloads[0]["seed"] == 42
    assert payloads[1]["seed"] != payloads[0]["seed"]
    assert float(payloads[1]["temperature"]) > 0.0
    assert float(payloads[2]["presence_penalty"]) > float(payloads[1]["presence_penalty"])

    names = [events.get_nowait().name for _ in range(events.qsize())]
    assert "llm.stream_guard" in names
    assert names.count("llm.retry") == 2
    assert "llm.usage" in names


async def test_gateway_retries_transient_http_and_fails_fast_on_401():
    attempts = 0

    def flaky_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(429, text="rate limited")
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=_sse_body({"choices": [{"delta": {"content": "recovered"}}]}),
        )

    async with LLMGateway(
        GatewayConfig(backoff_base_seconds=0.0), transport=httpx.MockTransport(flaky_handler)
    ) as gateway:
        deltas = [d async for d in gateway.stream(Phase.INVESTIGATE, [], [])]
    assert "".join(d.text for d in deltas) == "recovered"
    assert attempts == 2

    unauthorized_calls = 0

    def auth_error_handler(request: httpx.Request) -> httpx.Response:
        nonlocal unauthorized_calls
        unauthorized_calls += 1
        return httpx.Response(401, text="invalid api key")

    async with LLMGateway(
        GatewayConfig(backoff_base_seconds=0.0, max_retries=3),
        transport=httpx.MockTransport(auth_error_handler),
    ) as gateway:
        with pytest.raises(GatewayError, match="HTTP 401"):
            _ = [d async for d in gateway.stream(Phase.INVESTIGATE, [], [])]
    assert unauthorized_calls == 1
