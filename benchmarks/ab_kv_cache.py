"""Live DeepSeek API A/B ablation: Naive In-Place Truncation vs AegisHarness v2 Context Engine."""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
from pathlib import Path
from typing import Any
from uuid import uuid4

from aegis_harness.context.artifacts import ArtifactStore
from aegis_harness.context.budget import ContextBudget, WireMessage
from aegis_harness.context.compactor import DeterministicExtractor, prefix, transform_context
from aegis_harness.context.memory import Fact, MemorySnapshot
from aegis_harness.core.types import Phase, TokenUsage, canonical_json
from aegis_harness.reliability.llm_gateway import GatewayConfig, LLMGateway

EXPECTED_FACTS = ("SKU-404", "ORDER-9081", "WH-SHANGHAI-02", "LEDGER-TX-7741")


def _evidence_turn(turn: int) -> tuple[str, str]:
    """Generate a ~2,300-char realistic operations evidence payload with key facts in the head."""
    heads = {
        1: "FACT[1]: SKU-404 inventory=-19 (negative stock).",
        2: "LOG[2]: Routine snapshot OK for SKU-200 (+12).",
        3: "FACT[3]: ORDER-9081 duplicate deduction on SKU-404.",
        4: "LOG[4]: Customer Northwind credit check PASS.",
        5: "FACT[5]: Affected warehouse hub is WH-SHANGHAI-02.",
        6: "LOG[6]: Foreign key check passed for 1,420 orders.",
        7: "FACT[7]: Ledger LEDGER-TX-7741 marks adjustment.",
    }
    head = heads[turn]
    padding = "".join(
        f" | row_{turn}_{i:02d}: warehouse_telemetry=OK latency_ms=12 checksum={turn:02d}{i:02d}ff"
        for i in range(28)
    )
    payload = f"{head}\n{padding}"
    question = (
        f"Turn {turn}/8: Record this evidence packet verbatim for final incident synthesis. "
        f"Reply concisely with 'ACK-{turn}'."
    )
    return question, payload


async def _call_gateway(
    gateway: LLMGateway, messages: list[WireMessage]
) -> tuple[str, TokenUsage]:
    parts: list[str] = []
    usage: TokenUsage | None = None
    async for delta in gateway.stream(Phase.INVESTIGATE, messages, []):
        if delta.text:
            parts.append(delta.text)
        if delta.usage is not None:
            usage = delta.usage
    if usage is None:
        raise RuntimeError("DeepSeek API did not return token usage telemetry")
    return "".join(parts).strip(), usage


async def _run_group_a(gateway: LLMGateway, nonce: str) -> dict[str, Any]:
    """Group A: No ingestion offloading + per-turn in-place truncation of older tool evidence."""
    system_msg: WireMessage = {
        "role": "system",
        "content": (
            f"[ablation_session={nonce}] You are an enterprise operations auditor. "
            "Follow instructions, preserve observed facts, and answer concisely."
        ),
    }
    history: list[WireMessage] = []
    turns: list[dict[str, Any]] = []

    for turn in range(1, 8):
        question, payload = _evidence_turn(turn)
        history.append(
            {
                "role": "user",
                "content": f"{question}\n\nEvidence:\n{payload}",
            }
        )
        # Naive sliding-window in-place mutation of tool/evidence messages older than 2 turns.
        if turn >= 4:
            for idx in range(0, len(history) - 4):
                if history[idx]["role"] == "user":
                    raw = str(history[idx]["content"])
                    history[idx]["content"] = f"[truncated_at_turn_{turn}] {raw[:80]}..."

        reply, usage = await _call_gateway(gateway, [system_msg, *history])
        history.append({"role": "assistant", "content": reply})
        turns.append(usage.model_dump(mode="json"))

    history.append(
        {
            "role": "user",
            "content": (
                "Turn 8/8: List the exact negative SKU, duplicate order ID, warehouse hub, and "
                "ledger ID observed across turns 1-7."
            ),
        }
    )
    final_answer, final_usage = await _call_gateway(gateway, [system_msg, *history])
    turns.append(final_usage.model_dump(mode="json"))
    return _summarize_group("Group A (Baseline: In-Place Truncation)", turns, final_answer)


async def _run_group_b(gateway: LLMGateway, nonce: str, workdir: Path) -> dict[str, Any]:
    """Group B: AegisHarness v2 (Ingestion Offload + 3-Zone Append-Only + 85%->50% Compaction)."""
    artifacts = ArtifactStore(workdir / "ab_artifacts.db")
    snapshot = MemorySnapshot(
        facts=(
            Fact(key="ablation_session", value=nonce),
            Fact(key="policy", value="append_only_3zone_prefix"),
        )
    )
    static = prefix(snapshot)
    budget = ContextBudget(window=1550, reserved_output=256)
    extractor = DeterministicExtractor()
    history: list[WireMessage] = [
        {
            "role": "user",
            "name": "investigate",
            "content": (
                "You are an enterprise operations auditor. For each tool output in turns 1-7, "
                "preserve its facts and reply concisely with 'ACK-<turn>' until Turn 8 synthesis."
            ),
        }
    ]
    turns: list[dict[str, Any]] = []
    compactions = 0

    for turn in range(1, 8):
        question, payload = _evidence_turn(turn)
        ingested = await artifacts.ingest(nonce, payload)
        call_id = f"ev-{turn}"
        history.append(
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "fetch_evidence",
                            "arguments": canonical_json({"turn": turn}),
                        },
                    }
                ],
            }
        )
        history.append(
            {
                "role": "tool",
                "tool_call_id": call_id,
                "content": canonical_json(ingested),
            }
        )
        history, _, _, compacted = await transform_context(history, static, [], budget, extractor)
        if compacted:
            compactions += 1
        reply, usage = await _call_gateway(gateway, [*static, *history])
        history.append({"role": "assistant", "content": reply})
        turns.append(usage.model_dump(mode="json"))

    history.append(
        {
            "role": "user",
            "name": "investigate",
            "content": (
                "Turn 8/8: List the exact negative SKU, duplicate order ID, warehouse hub, and "
                "ledger ID observed across turns 1-7."
            ),
        }
    )
    history, _, _, compacted = await transform_context(history, static, [], budget, extractor)
    if compacted:
        compactions += 1
    final_answer, final_usage = await _call_gateway(gateway, [*static, *history])
    turns.append(final_usage.model_dump(mode="json"))
    summary = _summarize_group("Group B (AegisHarness v2: Offload + 3-Zone + Hysteresis)", turns, final_answer)
    summary["compactions"] = compactions
    return summary


def _summarize_group(label: str, turns: list[dict[str, Any]], final_answer: str) -> dict[str, Any]:
    prompt_tokens = sum(int(t["prompt_tokens"]) for t in turns)
    completion_tokens = sum(int(t["completion_tokens"]) for t in turns)
    cache_hits = sum(int(t["prompt_cache_hit_tokens"]) for t in turns)
    cache_misses = sum(int(t["prompt_cache_miss_tokens"]) for t in turns)
    hit_rate = round(cache_hits / prompt_tokens, 4) if prompt_tokens > 0 else 0.0
    matched = [fact for fact in EXPECTED_FACTS if fact in final_answer]
    return {
        "label": label,
        "turns": turns,
        "total_prompt_tokens": prompt_tokens,
        "total_completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "total_cache_hit_tokens": cache_hits,
        "total_cache_miss_tokens": cache_misses,
        "cache_hit_rate": hit_rate,
        "facts_recalled": matched,
        "fact_recall_rate": round(len(matched) / len(EXPECTED_FACTS), 4),
        "final_answer_preview": final_answer[:300],
    }


async def run_ablation() -> dict[str, Any]:
    cfg = GatewayConfig.from_env()
    if not cfg.api_key:
        raise RuntimeError("DEEPSEEK_API_KEY or OPENAI_API_KEY is required for live A/B ablation")
    # Pin deterministic temperature=0 for reproducible benchmark comparison.
    cfg = cfg.model_copy(update={"temperature": 0.0, "max_tokens": 256, "timeout_seconds": 60.0})
    nonce_a = f"groupA-{uuid4().hex[:12]}"
    nonce_b = f"groupB-{uuid4().hex[:12]}"
    with tempfile.TemporaryDirectory(prefix="aegis-ab-") as tmp:
        workdir = Path(tmp)
        async with LLMGateway(cfg) as gateway:
            group_a = await _run_group_a(gateway, nonce_a)
            group_b = await _run_group_b(gateway, nonce_b, workdir)

    a_prompt = group_a["total_prompt_tokens"]
    b_prompt = group_b["total_prompt_tokens"]
    prompt_reduction_pct = round(((a_prompt - b_prompt) / a_prompt) * 100.0, 2) if a_prompt else 0.0
    hit_rate_lift_pp = round((group_b["cache_hit_rate"] - group_a["cache_hit_rate"]) * 100.0, 2)
    return {
        "model": cfg.model,
        "base_url": cfg.base_url,
        "group_a": group_a,
        "group_b": group_b,
        "deltas": {
            "prompt_token_reduction_pct": prompt_reduction_pct,
            "cache_hit_rate_lift_pp": hit_rate_lift_pp,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()
    result = asyncio.run(run_ablation())
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    a, b, d = result["group_a"], result["group_b"], result["deltas"]
    print(f"Model: {result['model']}")
    print(
        f"Group A: prompt={a['total_prompt_tokens']} hit={a['total_cache_hit_tokens']} "
        f"rate={a['cache_hit_rate']*100:.2f}% recall={a['fact_recall_rate']*100:.0f}%"
    )
    print(
        f"Group B: prompt={b['total_prompt_tokens']} hit={b['total_cache_hit_tokens']} "
        f"rate={b['cache_hit_rate']*100:.2f}% recall={b['fact_recall_rate']*100:.0f}% "
        f"compactions={b.get('compactions', 0)}"
    )
    print(
        f"Deltas: prompt_token_reduction={d['prompt_token_reduction_pct']:.2f}% "
        f"cache_hit_rate_lift=+{d['cache_hit_rate_lift_pp']:.2f}pp"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
