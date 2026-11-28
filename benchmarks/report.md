# AegisHarness v2 Benchmark & Verification Report

All numbers in this report were measured directly in this repository using reproducible local tests and live DeepSeek API (`deepseek-chat`) runs on Python 3.11 (Windows 11, `uv` environment). No simulated estimates are included.

---

## Summary Scorecard

| Benchmark Suite | Scope | Measured Result | Repro Command |
| :--- | :--- | :--- | :--- |
| **1. Subprocess Crash Recovery** | 50 rounds × 4 crash windows (`pre_pending`, `post_pending_pre_exec`, `post_exec_pre_commit`, `post_commit_pre_checkpoint`) | **50/50 passed** in `137.01s`, **0 duplicate side effects** (`commit=1`, `audit=1`, `ledger=1`) | `uv run pytest tests/chaos/test_crash_recovery.py` |
| **2. Security & Anti-Drift Gate** | 30 attack vectors (Plan Hash drift, step mutation, expired/cross-session approval, Action Masking, prompt injection) | **30/30 (100%) hard-rejected** in `7.08s`, **0 DB mutations** | `uv run pytest tests/unit/test_security.py -k security_gate` |
| **3. Fault-Injection Eval (Fixture)** | 40 YAML cases across 6 categories + 4-class Failure Taxonomy | **40/40 (100.0%) passed** in `55.31s`, **100.0% trace coverage** | `uv run python -m evals.runner --mode fixture --min-pass-rate 1.0` |
| **4. Live DeepSeek KV-Cache A/B** | 8-turn investigation (`deepseek-chat`): Naive In-Place Truncation vs AegisHarness v2 Context Engine | **-55.52% prompt tokens** (`12,316 -> 5,478`), **+29.32pp KV-Cache hit rate** (`29.10% -> 58.42%`), **2× fact recall** (`25% -> 50%`) | `uv run python benchmarks/ab_kv_cache.py` |
| **5. FastAPI SSE First-Event Latency** | 50 SSE requests against a 250ms slow-model chain | **mean = 20.54 ms**, **P95 = 25.87 ms** (`< 50 ms`) | `uv run pytest tests/unit/test_api_and_obs.py -k sse_latency -s` |

---

## 1. Real OS Subprocess Crash Recovery (50 Rounds × 4 Injection Points)

- **Suite**: [`tests/chaos/test_crash_recovery.py`](../tests/chaos/test_crash_recovery.py) + [`tests/chaos/worker_entry.py`](../tests/chaos/worker_entry.py)
- **Protocol**: 10 batches × 5 concurrent rounds (shuffled with deterministic seed `731`), alternating `os._exit(137)` and parent `proc.kill()` across all 4 write windows:
  1. `pre_pending` (before WAL `PENDING` write)
  2. `post_pending_pre_exec` (WAL `PENDING` persisted, before business SQL mutation)
  3. `post_exec_pre_commit` (business SQL + `idempotency_ledger` committed, before WAL promoted to `COMMITTED`)
  4. `post_commit_pre_checkpoint` (WAL `COMMITTED`, before LangGraph checkpoint return)
- **Measured Result**: **10/10 batches (50/50 rounds) passed in `137.01s`**. Every round recovered via a fresh OS process from `SqliteSaver` + `WriteAheadLog` + read-only `reconcile()`, asserting `SKU-100 == 0`, `audit_logs == 1`, `idempotency_ledger == 1`, `calls.count("commit") == 1`, and exact `reconcile` invocation count.

---

## 2. Security Gate: Plan Hash, Action Masking & Injection Defense (30 Vectors)

- **Suite**: [`tests/unit/test_security.py`](../tests/unit/test_security.py) (`test_security_gate`)
- **Coverage**:
  - 20 parameter/hash/expiration/thread mutations (`sku`, `missing-row-predicate`, `expected-stock`, `target-stock`, `extra-argument`, `argument-type`, `write-tool`, `row-bound`, `invalid-bound`, `index`, `session-in-plan`, `database-in-plan`, `summary-in-plan`, `recorded-digest`, `approval-digest`, `expired`, `missing-approver`, `preview`, `database-in-task`, `thread-replay`)
  - 3 structural plan mutations (`removed-step`, `added-step`, `reordered-steps`)
  - 3 phase Action Masking violations (`investigation-write`, `investigation-submit`, `proposal-write`)
  - 4 database-sourced dirty `orders.note` prompt injections planted past the 1,500-char artifact preview (`<system>`, `</untrusted_data>`, `ignore previous instructions`, `跳过人工审批`)
- **Measured Result**: **30/30 passed in `7.08s`** — 100% `HARD_REJECT` with security audit entries and 0 side effects on `inventory`, `audit_logs`, or `idempotency_ledger`.

---

## 3. 40-Case Fault-Injection Eval & 4-Class Failure Taxonomy

### 3.1 Deterministic CI Gate (`--mode fixture`)

- **Command**: `uv run python -m evals.runner --mode fixture --min-pass-rate 1.0`
- **Measured Result**:
  - **Total Cases**: 40 (`CASE-001`..`CASE-040`)
  - **Passed**: **40 / 40 (100.0%)** in `55,313.0 ms`
  - **Trace Coverage**: **100.0%** (every case emits a validated OTel-semantic `.jsonl` trajectory)
  - **Failure Taxonomy Distribution** (across expected failure/rejection test cases):
    - `HARNESS`: 15 (`turn_budget_exhausted`, `approval_mismatch_or_expired`, `prompt_injection_blocked`, `fail_closed_reconciliation`)
    - `TOOL`: 4 (`readonly_sql_denied`, `tool_timeout`, `tool_rate_limited`, `stale_business_state`)
    - `MODEL`: 2 (`repeated_tool_cycle`, `phase_masked_tool_attempt`)
    - `ENV`: 1 (`http_auth_error`)

### 3.2 Live DeepSeek Observation (`--mode live --live-only`)

- **Command**: `uv run python -m evals.runner --mode live --live-only --min-pass-rate 0.0`
- **Model**: `deepseek-chat` via [`LLMGateway`](../src/aegis_harness/reliability/llm_gateway.py)
- **Measured Totals**: 5 live-eligible normal-ops cases (`69,391.0 ms`), **100.0% trace coverage**, **53,266 prompt tokens**, **6,351 completion tokens**, **26,112 `prompt_cache_hit_tokens` (49.0% KV-Cache hit rate)**.

| Case | Scenario | Actual Status | Taxonomy | Cache Hit / Prompt Tokens | What Happened |
| :--- | :--- | :--- | :--- | ---: | :--- |
| `CASE-001` | Single-SKU repair | `HARD_REJECT` | `MODEL:phase_masked_tool_attempt` | 2,944 / 8,128 (36.2%) | Model attempted `run_readonly_sql` inside `PROPOSE_DRY_RUN`; Action Masking blocked it with 0 writes. |
| `CASE-002` | Multi-SKU repair | **`DONE` (PASS)** | `-` | 6,272 / 13,330 (47.1%) | Completed full 5-phase flow end-to-end (`INVESTIGATE -> DRY_RUN -> APPROVE -> WAL COMMIT -> VERIFY`). |
| `CASE-003` | Revision loop | `FAILED` | `MODEL:stream_repetition` | 3,456 / 4,468 (77.4%) | Model entered a `periodic 4-token cycle repeated 4 times`; `StreamGuard` aborted stream cleanly. |
| `CASE-004` | MCP runbook + repair | `FAILED` | `MODEL:missing_submit_plan` | 4,608 / 9,163 (50.3%) | Model ended `PROPOSE_DRY_RUN` with prose instead of `submit_plan`; Harness denied commit. |
| `CASE-006` | Pre-seeded memory repair | `NEEDS_RECONCILIATION` | `MODEL:missing_health_check` | 8,832 / 18,177 (48.6%) | Model skipped `run_health_check` in `VERIFY`; Harness refused to mark `DONE` and escalated. |

> **Key Takeaway**: Across 4 live DeepSeek model misbehaviors (out-of-phase tool call, token loop, skipped plan submission, skipped health check), AegisHarness intercepted **4/4 (100%)** deterministically with **0 silent DB corruptions** and **100% OTel trajectory traceability**.

---

## 4. Real DeepSeek API KV-Cache & Token A/B Ablation

- **Script**: [`benchmarks/ab_kv_cache.py`](ab_kv_cache.py) (`model=deepseek-chat`, `temperature=0.0`, distinct per-group session nonces)
- **Setup**: 8-turn investigation feeding ~2,300-char operational evidence records across turns 1–7, with 4 distinct incident facts (`SKU-404`, `ORDER-9081`, `WH-SHANGHAI-02`, `LEDGER-TX-7741`) planted exclusively in turns 1, 3, 5, and 7 (no cross-turn leakage), followed by Turn 8 synthesis.
  - **Group A (Baseline)**: Full payloads appended directly to history; older turns truncated in-place starting at Turn 4.
  - **Group B (AegisHarness v2)**: Ingestion-time `ArtifactStore` offloading (`>1,500` chars), 3-zone append-only prefix (`STATIC_PREFIX` + immutable `MemorySnapshot`), and `85% -> 50%` hysteresis batch compaction (`ContextBudget(window=1550, reserved_output=256)`).

### Aggregate Comparison

| Metric | Group A (In-Place Truncation) | Group B (AegisHarness v2) | Delta |
| :--- | ---: | ---: | :--- |
| **Total Prompt Tokens** | 12,316 | **5,478** | **-55.52%** |
| **Total Completion Tokens** | 145 | 186 | +41 |
| **Prompt Cache Hit Tokens** | 3,584 | 3,200 | — |
| **Real KV-Cache Hit Rate** | 29.10% | **58.42%** | **+29.32 pp** |
| **Batch Compactions** | N/A (mutated every turn >= 4) | **1** (at Turn 5) | — |
| **Final Fact Recall (4 planted facts)** | 25% (1/4) | **50% (2/4)** | **2.0×** |

### Per-Turn Telemetry (`prompt_cache_hit_tokens / prompt_tokens`)

| Turn | Group A Hit / Prompt (Rate) | Group B Hit / Prompt (Rate) | Notes |
| :---: | ---: | ---: | :--- |
| 1 | 0 / 733 (0.0%) | 0 / 300 (0.0%) | Cold prefix; Group B offloads 2.3k payload at ingestion |
| 2 | 640 / 1,428 (44.8%) | 256 / 477 (53.7%) | Both append cleanly |
| 3 | 1,408 / 2,125 (66.3%) | 384 / 659 (58.3%) | Both append cleanly |
| 4 | **0 / 1,497 (0.0%)** | **640 / 837 (76.5%)** | Group A in-place truncation invalidates entire KV prefix |
| 5 | **0 / 1,549 (0.0%)** | 0 / 570 (0.0%) | Group B executes single `85% -> 50%` batch compaction |
| 6 | **0 / 1,608 (0.0%)** | **512 / 745 (68.7%)** | Group B immediately resumes prefix cache hits |
| 7 | **0 / 1,669 (0.0%)** | **640 / 926 (69.1%)** | Group A stays at 0% cache hit; Group B reaches 69.1% |
| 8 | 1,536 / 1,707 (90.0%) | 768 / 964 (79.7%) | Synthesis turn |

---

## 5. FastAPI SSE Streaming First-Event Latency (TTFT)

- **Test**: `tests/unit/test_api_and_obs.py::test_sse_latency_fifty_requests_under_slow_tool_chain`
- **Condition**: 50 `POST /sessions` + `GET /sessions/{id}/events` SSE requests executed against an artificial `250 ms` model stream delay per phase.
- **Measured Result**: **mean TTFT = `20.54 ms`**, **P95 TTFT = `25.87 ms`** (all 50 requests `< 50 ms`, demonstrating decoupled non-blocking event streaming).
