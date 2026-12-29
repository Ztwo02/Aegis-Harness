# Aegis Harness

[![CI and evaluation gate](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml/badge.svg)](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue.svg)](pyproject.toml)
[![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**A Python agent harness for operations that require human approval before writing to a business system.**

Aegis Harness lets a model investigate an incident and propose a dry-run plan. A human reviews the exact changes before an executor applies them. The executor records each step and checks whether an interrupted write already took effect before retrying.

[简体中文](README.zh-CN.md) · [Quick start](#quick-start) · [Web console](#web-console) · [HTTP API](#http-api) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## Where it fits

| Scenario | How to use the harness |
| --- | --- |
| Inventory or order exception repair | Use the included SQLite inventory demo to review and approve a one-row correction, then verify the resulting database state. |
| Internal operations pilots | Adapt the tool registry for a narrow, low-frequency change, such as correcting an invalid status or reconciling a business record. Start with read-only investigation and plan review. |
| Runbook-assisted incident triage | Give the model scoped read access and approved Runbook tools through a local MCP stdio server. |
| Agent reliability testing | Replay fixture cases for model failures, tool faults, plan drift, rejected inputs, and interrupted writes. Inspect the JSONL or HTML trace. |

The included application runs on a seeded demo database. The FastAPI service is designed for local use and accepts the approver name from the request. For a production pilot, connect identity and authorization, register business-specific tools with reliable idempotency and read-only reconciliation, and define a manual procedure for uncertain outcomes. Start with a single instance and assess concurrency and trace retention against your workload.

## Quick start

The default demo uses a mock model and local SQLite. An API key and Docker are optional. Install Git and [uv](https://docs.astral.sh/uv/getting-started/installation/) first. Keep the source checkout when running the console. Its inventory tools live in [`demos/enterprise_ops/`](demos/enterprise_ops/) and are not bundled in the wheel.

```sh
git clone https://github.com/Ztwo02/Aegis-Harness.git
cd Aegis-Harness
uv python install 3.11
uv sync --locked
```

### Web console

```sh
uv run python -m aegis_harness.cli serve --host 127.0.0.1 --port 8765 --workdir .aegis-demo/console
```

Open the [local console](http://127.0.0.1:8765/). The Chinese-language UI comes with the API server and needs no frontend build. It investigates `SKU-100`, rolls back a dry run, and waits for approval. Review the proposed change (`−3 → 0`) and plan hash on the left, with the execution trace on the right.

![Aegis Harness showing a pending inventory change alongside tool calls and write receipts](docs/console.png)

**Try interrupting a write.** Select **写入后中断** (interrupt after the write), then **批准并执行** (approve and run). Inventory is already `0` while the WAL entry is still `PENDING`. Choose **从检查点恢复** (resume) and **核对执行证据** (inspect evidence). The WAL changes to `COMMITTED` with exactly one receipt and one audit row.

| Mode | Single-SKU state | What happens next |
| --- | --- | --- |
| 正常执行 · normal | Quantity `0`, one receipt | Verify inventory and order foreign keys |
| 写入前中断 · before write | Quantity `-3`, no receipt | Reconcile as `NOT_APPLIED` and retry |
| 写入后中断 · after write | Quantity `0`, one receipt | Reconcile as `APPLIED` and record success without repeating the write |

- **退回修改** sends feedback for another investigation. The deterministic `InventoryMock` may propose the same plan. Use **新建任务** to try two SKUs with separate commits.
- Each run has its own SQLite database and checkpoint. Refresh to resume the current run, or open the root URL for a fresh exercise. **历史任务** lists up to 12 recent runs in the current browser. Reuse the same `--workdir` after a restart.
- The interruption hook stops one run at a real WAL boundary and leaves the server running. Approval defaults to 10 minutes and is checked again during recovery. Keep this demo on loopback. The approver label provides no authentication.

### Command line

These commands create a separate CLI exercise.

#### 1. Investigate and review

```sh
uv run python -m aegis_harness.cli demo --workdir .aegis-demo/first-run --with-mcp
```

Expect `AWAITING_APPROVAL` and a dry-run summary for `SKU-100`. Its quantity would change from `-3` to `0`, affecting one row. Review the summary and copy the displayed `Plan Hash`. The proposed correction remains uncommitted at this point.

#### 2. Approve and inspect the result

Replace `PASTE_PLAN_HASH_HERE` with the full hash from step 1.

```sh
uv run python -m aegis_harness.cli approve PASTE_PLAN_HASH_HERE --workdir .aegis-demo/first-run --with-mcp --trace-html .aegis-demo/first-run/trace.html
```

Expect `DONE`, `healthy: true`, and `negative_inventory: 0`. Open `.aegis-demo/first-run/trace.html` in a browser to inspect phases, tool calls, and execution events. Use a fresh `--workdir` to repeat the demo from its initial state.

### Other CLI operations

Use the same `--workdir` and, if you supplied a custom `--session`, the same session ID when continuing a run. Pass `--json` to `demo`, `approve`, or `recover` for structured output.

| Operation | Command |
| --- | --- |
| Ask for a revised plan | `uv run python -m aegis_harness.cli approve --feedback "Recheck SKU-100" --workdir .aegis-demo/first-run --with-mcp` |
| Resume after an interruption following approval | `uv run python -m aegis_harness.cli recover --workdir .aegis-demo/first-run --with-mcp` |
| Open a new HTML view of the default session trace | `uv run python -m aegis_harness.cli trace .aegis-demo/first-run/traces/inventory-demo.jsonl --open` |
| Exercise a multi-step plan | `uv run python -m aegis_harness.cli demo --scenario multi_sku_negative --workdir .aegis-demo/multi-sku` |

Check the returned state after recovery. `NEEDS_RECONCILIATION` calls for an operator to inspect the business system and the trace before authorizing another change.

## HTTP API

```sh
uv run python -m aegis_harness.cli serve --host 127.0.0.1 --port 8000 --workdir .aegis-demo/api --with-mcp
```

Open the [console](http://127.0.0.1:8000/) or [Swagger UI](http://127.0.0.1:8000/docs), or call the endpoints directly. Keep this demo service on loopback.

| Step | Request | Result |
| --- | --- | --- |
| Check availability | `GET /health` | Returns the service status. |
| Create a console run | `POST /console/sessions` with `{"scenario":"negative_inventory"}` or `{"scenario":"multi_sku_negative"}` | Returns an isolated `session_id`. Inspect the run and its `evidence` through the same session endpoints below. |
| Create a run | `POST /sessions` with `{"scenario":"negative_inventory"}` | Returns `202` and a `session_id`. |
| Watch or inspect the plan | `GET /sessions/{session_id}/events?until_pause=true` or `GET /sessions/{session_id}` | Streams events until approval or termination, or returns the current state, summaries, and plan hash. |
| Submit a decision | `POST /sessions/{session_id}/approve` with `{"plan_hash":"<hash>","approver":"demo-operator"}` or `{"feedback":"Recheck the evidence"}` | Applies the approved plan or generates a revised one. |
| Inspect the trace | `GET /sessions/{session_id}/trace?format=html` | Opens the timeline. Omit `format=html` for JSON. |
| Recover an interrupted approved run | `POST /sessions/{session_id}/recover` | Resumes the saved execution or returns its current terminal state. |

Only runs created through `POST /console/sessions` accept `interrupt_at` on approval. Set it to `post_pending_pre_exec` or `post_exec_pre_commit`. When the response status is `INTERRUPTED`, use the recovery endpoint to continue.

A [Dockerfile](Dockerfile) is included for the demo HTTP service. From the source checkout, build and run it with the repository root on the container's Python import path.

```sh
docker build -t aegis-harness .
docker run --rm -e PYTHONPATH=/app -p 127.0.0.1:8000:8000 aegis-harness
```

## How it works

```mermaid
flowchart LR
    I["Investigate"] --> P["Propose and dry-run"]
    P --> A["Await approval"]
    A -->|Revision feedback| I
    A -->|Approved plan hash| E["Execute approved steps"]
    E --> V["Verify results"]
    E -->|Uncertain outcome| R["Manual reconciliation"]
    V -->|Failed verification| R
    V -->|Healthy| D["Done"]
```

- **Phase boundaries.** LangGraph persists the approval checkpoint. The model can use only the tools allowed for the current phase. The commit phase dispatches the authorized write steps directly.
- **Plan integrity and recovery.** The SHA-256 plan hash binds the session, target database, dry-run summaries, ordered steps, and row limits. The SQLite execution log records `PENDING` before dispatch. On restart, `reconcile()` distinguishes a completed write from one that can be retried. An inconclusive check requires manual action. Steps commit individually, so a partially completed plan requires a business-level reconciliation or compensation decision.
- **Context and tool handling.** The prompt combines a static prefix, a frozen per-session memory snapshot, and append-only history between compactions. Large tool outputs move into SQLite artifacts. Tool inputs are validated, external results are marked as untrusted, and known injection patterns are checked before results enter the model context.
- **Observability.** The CLI exports local JSONL and HTML traces. The API serves SSE events. The model gateway records usage and cache-hit metrics, and the server can optionally export traces to Langfuse. Treat traces and stored artifacts as business data.

To adapt the harness, start with the [tool registry](src/aegis_harness/tools/registry.py), the [inventory adapter](demos/enterprise_ops/tools.py), and the [LangGraph entry point](src/aegis_harness/core/graph.py). Define each business change as a dry-run and write pair with typed inputs, a narrow write boundary, a post-write health check, and a read-only reconciliation hook.

## Optional live model

Copy [`.env.example`](.env.example) to `.env` and set `DEEPSEEK_API_KEY`. The example also lists the optional `AEGIS_LLM_BASE_URL`, `AEGIS_LLM_MODEL`, sampling settings, and Langfuse settings.

```sh
uv run --env-file .env python -m aegis_harness.cli demo --model-mode deepseek --workdir .aegis-demo/live --with-mcp
```

If the run reaches approval, use the same `--env-file`, `--model-mode deepseek`, `--workdir`, and `--with-mcp` when resuming. Use demo or sanitized data for external model calls.

## Verification and benchmarks

```sh
uv run ruff check src demos evals tests
uv run mypy
uv run pytest tests/unit
uv run pytest tests/chaos/test_crash_recovery.py
uv run python -m evals.runner --mode fixture --min-pass-rate 1.0 --report traces/eval.md
```

The [benchmark report](benchmarks/report.md) records 50 of 50 subprocess crash recoveries with no duplicate side effects in the tested inventory adapter, 30 of 30 expected security rejections, and 40 of 40 fixture cases meeting their expected outcomes. In a separate live DeepSeek evaluation, one of five cases reached `DONE`. The other cases stopped at a guardrail or required reconciliation. The fixture suite and the live evaluation measure different aspects of the system.

To reproduce the cache comparison with configured API credentials, run `uv run --env-file .env python benchmarks/ab_kv_cache.py --json-out traces/ab-kv-cache.json`. See the benchmark report for methods, timings, and per-turn results.

## Repository map

| Path | Contents |
| --- | --- |
| [`src/aegis_harness/`](src/aegis_harness/) | Phase graph, execution loop, tool registry, context management, recovery, CLI, API, and tracing |
| [`src/aegis_harness/api/console/`](src/aegis_harness/api/console/) | Chinese web console for approval, write evidence, and recovery |
| [`demos/enterprise_ops/`](demos/enterprise_ops/) | Seeded orders and inventory, mock model, demo tools, and local MCP Runbooks |
| [`evals/`](evals/) | YAML fixtures, fault injector, and result verification |
| [`tests/`](tests/) | Unit, integration, and subprocess recovery tests |
| [`benchmarks/`](benchmarks/) | Live-model benchmark and measured results |

## Contributing and license

See the [contribution guide](CONTRIBUTING.md) for local checks and pull requests. Use the [issue forms](https://github.com/Ztwo02/Aegis-Harness/issues/new/choose) for public bugs and feature proposals, and follow the [security policy](SECURITY.md) for sensitive reports.

Aegis Harness is licensed under the [MIT License](LICENSE).
