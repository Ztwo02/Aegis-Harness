# AegisHarness

[![CI & Eval Gate](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml/badge.svg)](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

**Crash-safe, approval-bound Python Agent Harness** combining **LangGraph macro phase orchestration** (`StateGraph` + `SqliteSaver` + `interrupt()`) with a **Pi-style micro execution loop**, **SQLite WAL idempotency & `reconcile()` recovery**, **KV-cache-friendly 3-zone append-only context compaction**, **official MCP stdio governance**, and a **40-case fault-injection eval CI gate**.

**面向生产级高危操作的崩溃安全 Agent Harness**：外层由真实 **LangGraph 五阶段确定性状态图** 强控阶段与审批边界，内层在只读/试运行/验证阶段运行 **类 Pi 极简微循环**，审批通过后交由 **绑定 SHA-256 `plan_hash` 与 SQLite WAL 幂等对账钩子的确定性执行器** 逐步落盘，绝不将高危写权限交回 LLM 自由发挥。

---

## Why AegisHarness? (v2 Core Engineering Decisions)

1. **Dual-Layer Hybrid Control Plane（外层 LangGraph 宏观控面 × 内层 Pi 风格微循环）**
   - `INVESTIGATE`、`PROPOSE_DRY_RUN`、`VERIFY` 在受限微循环内运行，强制按阶段执行 **Action Masking**（工具发现与实际分发共享同一阶段掩码）和四大硬熔断（轮数、工具调用数、Token 预算、超时）+ 规范化 `LoopDetector`。
   - `AWAIT_APPROVAL` 停在真实 LangGraph `interrupt()` 检查点；审批通过后进入无 LLM 自由调用的确定性 `COMMIT_EXECUTION` 执行器。
2. **Crash-Safe SQLite WAL + `reconcile()` Reconciliation（进程硬杀不重不漏）**
   - `PRAGMA journal_mode=WAL` + `synchronous=FULL` + 跨进程写锁；每步写入先落盘 `PENDING`，再在业务事务内原子提交业务变更、审计日志与 `idempotency_ledger`。
   - 进程崩溃恢复时若发现 `PENDING`，调用工具注册的只读 `reconcile()` 钩子对账（已生效则直接补记 `COMMITTED` 零重复执行；未生效才安全重试；无钩子或结果不确定则 **Fail-Closed** 挂起为 `NEEDS_RECONCILIATION`）。
3. **Canonical Plan Hash Anti-Drift（审批与执行零漂移）**
   - 人工审批绑定规范化 JSON（`sort_keys=True, separators=(",", ":"), ensure_ascii=False`）计算的 SHA-256 `plan_hash`（涵盖会话 ID、目标库指纹、试运行摘要哈希、有序步骤与行数上限）；执行前逐条校验，任何篡改立即硬拒绝并写安全审计日志。
4. **KV-Cache-Friendly 3-Zone Context Engine（入库外置 + 只追加前缀 + 85%→50% 迟滞压缩）**
   - 每次请求按严格三段式只追加顺序组装：`STATIC_PREFIX` → 会话级冻结 `MemorySnapshot` → 只追加历史。
   - 工具返回超过 `1,500` 字符在入库前即写入 SQLite `artifacts` 表（仅追加 200 字符预览与 `artifact_ref_id`，支持 `read_artifact` 分页反查）；仅当历史达到可用预算 `85%` 时整批压缩至 `<= 50%`，并在非压缩轮保持 100% 字节级前缀不变。
5. **Resilient DeepSeek Gateway, Official MCP Adapter & OTel Observability**
   - `LLMGateway` 集成 **Sampling Guard**、中英文 N-gram/周期循环实时熔断（**StreamGuard**）、**CacheBust** 退避重试及原生 `prompt_cache_hit_tokens` 埋点。
   - 基于官方 `mcp` Python SDK 挂载本地 Runbook Server（`search_runbook` / `get_runbook`），统一纳入阶段掩码、Pydantic 严格校验、注入防线（NFKC 规范化 + `untrusted_data` 信封）与 Artifact 外置。
   - 内置 FastAPI SSE 实时事件流、审批/恢复 API、OTel 语义 JSONL 轨迹记录器、单文件离线交互式 HTML Trace 瀑布图及零 SDK 依赖的可选 `LangfuseExporter`。

---

## System Architecture

```mermaid
flowchart TD
    Client["Client (Typer CLI / FastAPI SSE)"] --> LG["Outer Control Plane: LangGraph StateGraph + SqliteSaver"]

    subgraph OuterGraph["Macro Phase Graph (Action Masking per Phase)"]
        P1["1. INVESTIGATE\nREAD_ONLY tools + MCP Runbook + read_artifact"]
        P2["2. PROPOSE & DRY-RUN\nDRY_RUN + submit_plan -> SHA-256 plan_hash"]
        P3["3. AWAIT_APPROVAL\nLangGraph interrupt() Checkpoint"]
        P4["4. COMMIT_EXECUTION\nDeterministic Plan-Hash-Locked Executor"]
        P5["5. VERIFY\nREAD_ONLY run_health_check"]
    end

    LG --> P1 --> P2 --> P3
    P3 -->|"Approved (plan_hash matched)"| P4
    P3 -->|"Revision feedback"| P1
    P3 -->|"Tampered / expired / cross-session"| Reject["HARD_REJECT + Security Audit"]
    P4 -->|"All steps COMMITTED"| P5
    P4 -->|"Ambiguous PENDING / no reconcile"| Escalate["FAIL-CLOSED: NEEDS_RECONCILIATION"]
    P5 -->|"Healthy"| Done["DONE"]
    P5 -->|"Invariant failed"| Escalate

    subgraph InnerLoop["Micro Loop (P1 / P2 / P5)"]
        TC["transform_context\n(85%->50% Hysteresis)"] --> CTL["3-Zone Append-Only Prompt"]
        CTL --> GW["LLMGateway\n(StreamGuard + CacheBust + KV Telemetry)"]
        GW --> TG["ToolRegistry & MCP\n(Mask -> Pydantic -> Injection Guard -> Offload)"]
        TG --> TC
    end

    P1 -.-> InnerLoop
    P4 --> WAL["SQLite WAL (synchronous=FULL)\nPENDING -> exec -> COMMITTED | reconcile()"]
    InnerLoop --> EB["Async EventBus -> SSE / JSONL & HTML Trace / Optional Langfuse"]
    WAL --> EB
```

---

## Verified Benchmark Highlights

All metrics below are directly measured from this repository's test suites, chaos harness, and live DeepSeek API (`deepseek-chat`) runs. Full methodology and per-turn tables are in [benchmarks/report.md](benchmarks/report.md).

| Capability | Experiment / Scale | Measured Result |
| :--- | :--- | :--- |
| **Crash-Safe WAL Recovery** | 50 real OS subprocess kills (`os._exit(137)` & `kill()`) across 4 crash windows | **50/50 recovered (`137.01s`)**, **0 duplicate side effects** |
| **Security & Injection Gate** | 30 vectors (Plan Hash drift, step edits, Action Masking, NFKC/EN/ZH prompt injections) | **30/30 (100%) `HARD_REJECT`** (`7.08s`), **0 DB mutations** |
| **Fault-Injection Eval CI** | 40 YAML cases + Hard Verifier + 4-class Failure Taxonomy (`--mode fixture`) | **40/40 (100.0%) pass** (`55.31s`), **100.0% trace coverage** |
| **Live DeepSeek KV-Cache A/B** | 8-turn investigation (`deepseek-chat`): In-Place Truncation vs AegisHarness v2 | **-55.52% prompt tokens**, **+29.32pp KV-Cache hit rate** (`29.10% -> 58.42%`), **2× fact recall** |
| **FastAPI SSE First-Event TTFT** | 50 SSE requests under a 250ms slow-model chain | **mean = 20.54 ms**, **P95 = 25.87 ms** (`< 50 ms`) |

---

## 30-Second QuickStart

### 1. Install & Run Full Verification Suite

```sh
uv sync --locked
uv run ruff check src demos evals benchmarks tests
uv run mypy
uv run pytest tests/unit
uv run pytest tests/chaos/test_crash_recovery.py
```

### 2. Interactive CLI + MCP Runbooks + HTML Trace Waterfall

```powershell
# Start an incident investigation with the local stdio MCP runbook server
$run = uv run aegis demo --workdir .aegis-demo/run1 --with-mcp --json | ConvertFrom-Json
$run.plan_hash

# Approve the exact SHA-256 plan_hash and export an offline interactive HTML trace waterfall
uv run aegis approve $run.plan_hash --workdir .aegis-demo/run1 --with-mcp --trace-html .aegis-demo/run1/trace.html
```

### 3. Start FastAPI SSE Server (or Docker)

```sh
uv run aegis serve --host 127.0.0.1 --port 8000 --with-mcp
```

Or build and run with Docker:

```sh
docker build -t aegis-harness .
docker run --rm -p 8000:8000 --env-file .env.example aegis-harness
```

### 4. Run 40-Case Fault-Injection Eval & DeepSeek Live A/B Benchmark

```sh
# Offline CI gate (40/40 deterministic fault-injection cases)
uv run aegis eval --mode fixture --report traces/eval.md

# Live DeepSeek API A/B KV-Cache ablation (requires DEEPSEEK_API_KEY)
uv run python benchmarks/ab_kv_cache.py --json-out traces/ab-kv-cache.json
```

---

## Repository Structure

```text
aegis-harness/
├── .github/workflows/ci-eval-gate.yml   # Lint + strict mypy + unit + 50-round chaos + 40-case eval CI
├── Dockerfile                           # Multi-stage minimal runtime image (`aegis serve`)
├── pyproject.toml                       # uv project config, strict mypy, ruff rules, `aegis` CLI
├── src/aegis_harness/
│   ├── core/                            # Pydantic contracts, EventBus, Pi-style MicroLoop, LangGraph Harness
│   ├── context/                         # Offline BPE budget, SQLite ArtifactStore, 85%->50% compactor, MemoryStore
│   ├── reliability/                     # LLMGateway (StreamGuard + CacheBust), Plan Hash, SQLite WAL, InjectionGuard
│   ├── tools/                           # Phase-masked ToolRegistry + official MCP stdio adapter
│   ├── observability/                   # OTel JSONL TrajectoryTracer, optional LangfuseExporter, HTML waterfall viewer
│   ├── api/                             # FastAPI SSE streaming server & approval/recover/trace endpoints
│   └── cli.py                           # Typer + Rich `aegis` CLI
├── demos/enterprise_ops/                # SQLite orders/inventory demo, scenarios, mock model, stdio MCP runbook server
├── evals/                               # 40 YAML cases, fault injector, Hard Verifier, 4-class Failure Taxonomy, runner
├── benchmarks/                          # Live DeepSeek KV-Cache A/B ablation script & real benchmark report
└── tests/                               # Unit tests (loop/graph/WAL/security/context/gateway/MCP/API/evals) + OS chaos suite
```

## License

[MIT License](LICENSE)
