# Aegis Harness

[![CI 与评估门禁](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml/badge.svg)](https://github.com/Ztwo02/Aegis-Harness/actions/workflows/ci-eval-gate.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-blue.svg)](pyproject.toml)
[![MIT 许可证](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**一个面向需要人工批准才能写入业务系统的 Python Agent 执行框架。**

模型负责调查异常和提出试运行方案。操作员确认具体变更后，执行器按已批准的步骤写入并记录凭证。进程中断后，系统先核对上一次写入是否生效，再决定补记成功、重试或转人工。

[English](README.md) · [快速开始](#快速开始) · [可视化控制台](#可视化控制台) · [HTTP API](#http-api) · [贡献指南](CONTRIBUTING.md) · [安全报告](SECURITY.md)

## 适用场景

| 场景 | 如何使用 |
| --- | --- |
| 库存或订单异常修复 | 运行内置 SQLite 库存演示，审阅一条库存修正计划，批准写入并检查结果。 |
| 企业内部运维试点 | 适配工具注册表，接入纠正错误状态、核对异常记录等低频、范围明确的变更。可先上线只读调查和计划审核。 |
| Runbook 辅助排障 | 给模型可控的只读工具，通过本地 MCP stdio 服务查询操作手册。 |
| Agent 可靠性验证 | 使用固定用例复现模型异常、工具故障、计划漂移、输入拒绝和写入中断，通过 JSONL 或 HTML 检查轨迹。 |

仓库自带的是使用模拟业务数据的演示应用。FastAPI 面向本地体验，审批人名称由请求传入。接入生产试点前，需要接入企业身份和权限校验，为业务工具提供持久化幂等凭证、只读对账和人工处置流程。可以从单实例开始，按实际用量验证并发、数据留存和日志脱敏。

## 快速开始

默认使用模拟模型和本地 SQLite，无需 API Key。请先安装 Git 和 [uv](https://docs.astral.sh/uv/getting-started/installation/)。控制台依赖源码中的[库存工具](demos/enterprise_ops/)，单独的 wheel 包不包含这些工具，请保留完整仓库。

```sh
git clone https://github.com/Ztwo02/Aegis-Harness.git
cd Aegis-Harness
uv python install 3.11
uv sync --locked
```

### 可视化控制台

```sh
uv run python -m aegis_harness.cli serve --host 127.0.0.1 --port 8765 --workdir .aegis-demo/console
```

打开 [本地控制台](http://127.0.0.1:8765/)。页面会自动调查 `SKU-100` 的负库存并试运行，在**等待审批**处停下。左侧核对 `−3 → 0` 的变更和计划哈希，右侧查看执行轨迹。无需单独构建前端。

![Aegis Harness 控制台左侧显示待审批的库存变更，右侧显示工具调用和写入凭证](docs/console.png)

**建议先试一次「写入后中断」。** 选择该执行方式，点击「批准并执行」。这时库存已经是 `0`，WAL 仍为 `PENDING`。点击「从检查点恢复」，再打开「核对执行证据」。写入凭证和审计记录各有一条，WAL 变为 `COMMITTED`。

| 执行方式 | 单条库存修复时的现场 | 后续行为 |
| --- | --- | --- |
| 正常执行 | 库存为 `0`，有 1 条凭证 | 自动检查负库存和订单外键 |
| 写入前中断 | 库存为 `-3`，没有凭证 | 对账得到 `NOT_APPLIED`，重试写入 |
| 写入后中断 | 库存为 `0`，有 1 条凭证 | 对账得到 `APPLIED`，只补记执行结果 |

- 「退回修改」会附带反馈重新调查。固定的 `InventoryMock` 可能返回相同的计划。「新建任务」可选批量修复，观察两个 SKU 分步提交。
- 每个任务使用独立的 SQLite 数据库和检查点。刷新当前页可继续任务，直接打开根地址会新建演示。「历史任务」保留当前浏览器最近访问的 12 个任务入口。重启服务时请沿用相同的 `--workdir`。
- 中断演示在真实的 WAL 写入边界暂停当前任务，服务会继续运行。审批默认有效 10 分钟，恢复时会重新校验。控制台仅面向本机演示，审批人名称不提供身份认证。

### 使用命令行

以下命令会单独创建一个 CLI 演示任务。

#### 1. 调查并查看待审批计划

```sh
uv run python -m aegis_harness.cli demo --workdir .aegis-demo/first-run --with-mcp
```

预期状态为 `AWAITING_APPROVAL`。试运行摘要显示 `SKU-100` 的库存计划从 `-3` 修正为 `0`，影响一行。确认摘要，复制终端显示的完整 `Plan Hash`。此时计划中的库存修正尚未提交。

#### 2. 审批、执行并查看结果

把命令中的 `PASTE_PLAN_HASH_HERE` 替换成上一步的完整哈希。

```sh
uv run python -m aegis_harness.cli approve PASTE_PLAN_HASH_HERE --workdir .aegis-demo/first-run --with-mcp --trace-html .aegis-demo/first-run/trace.html
```

成功时显示 `DONE`、`healthy: true` 和 `negative_inventory: 0`。用浏览器打开 `.aegis-demo/first-run/trace.html`，可查看各阶段、工具调用和执行事件。重新体验时，使用一个新的 `--workdir`。

### 常用 CLI 操作

继续某次运行时，使用原来的 `--workdir`。如果手动指定过 `--session`，也要传回同一个会话 ID。`demo`、`approve` 和 `recover` 支持 `--json` 输出。

| 操作 | 命令 |
| --- | --- |
| 退回并重新生成计划 | `uv run python -m aegis_harness.cli approve --feedback "重新核对 SKU-100" --workdir .aegis-demo/first-run --with-mcp` |
| 审批后进程中断时恢复 | `uv run python -m aegis_harness.cli recover --workdir .aegis-demo/first-run --with-mcp` |
| 从默认会话轨迹重新生成并打开 HTML | `uv run python -m aegis_harness.cli trace .aegis-demo/first-run/traces/inventory-demo.jsonl --open` |
| 体验多步骤计划 | `uv run python -m aegis_harness.cli demo --scenario multi_sku_negative --workdir .aegis-demo/multi-sku` |

恢复后先查看返回状态。如果是 `NEEDS_RECONCILIATION`，由操作员核对业务状态和轨迹，再决定下一次变更。

## HTTP API

```sh
uv run python -m aegis_harness.cli serve --host 127.0.0.1 --port 8000 --workdir .aegis-demo/api --with-mcp
```

打开 [控制台](http://127.0.0.1:8000/) 或 [Swagger UI](http://127.0.0.1:8000/docs) 试用接口。演示服务建议保持回环监听。

| 步骤 | 请求 | 结果 |
| --- | --- | --- |
| 检查服务 | `GET /health` | 返回服务状态。 |
| 创建控制台任务 | `POST /console/sessions`，请求体为 `{"scenario":"negative_inventory"}` 或 `{"scenario":"multi_sku_negative"}` | 返回独立的 `session_id`，通过下列会话接口读取任务及其 `evidence`。 |
| 创建会话 | `POST /sessions`，请求体为 `{"scenario":"negative_inventory"}` | 返回 `202` 和 `session_id`。 |
| 观察并审阅方案 | `GET /sessions/{session_id}/events?until_pause=true` 或 `GET /sessions/{session_id}` | 通过 SSE 观察到暂停或结束，或直接获取当前状态、摘要和计划哈希。 |
| 提交人工决定 | `POST /sessions/{session_id}/approve`，传入 `{"plan_hash":"<hash>","approver":"demo-operator"}` 或 `{"feedback":"请重新检查证据"}` | 执行已审批计划，或返回调查阶段重新生成计划。 |
| 确认追踪 | `GET /sessions/{session_id}/trace?format=html` | 查看 HTML 时间线，省略 `format=html` 获取 JSON。 |
| 中断后恢复 | `POST /sessions/{session_id}/recover` | 恢复已审批的检查点，或返回现有终态。 |

`POST /console/sessions` 创建的任务支持在审批时额外传入 `interrupt_at`，可选 `post_pending_pre_exec` 或 `post_exec_pre_commit`。响应为 `INTERRUPTED` 时，调用恢复接口继续。常规 `/sessions` 创建的会话不接受此选项。

仓库提供了运行演示服务的 [Dockerfile](Dockerfile)。从源码目录构建，运行时把容器内的项目根目录加入 Python 导入路径。

```sh
docker build -t aegis-harness .
docker run --rm -e PYTHONPATH=/app -p 127.0.0.1:8000:8000 aegis-harness
```

## 工作原理

```mermaid
flowchart LR
    I["调查"] --> P["提出方案和试运行"]
    P --> A["等待人工审批"]
    A -->|退回修改| I
    A -->|批准当前计划哈希| E["执行已审批步骤"]
    E --> V["校验结果"]
    E -->|结果不确定| R["人工对账"]
    V -->|校验失败| R
    V -->|健康检查通过| D["完成"]
```

- **阶段权限。** LangGraph 持久化审批检查点，模型只能调用当前阶段允许的工具。提交阶段由执行器直接分发已批准的写入步骤。
- **计划完整性和恢复。** SHA-256 计划哈希绑定会话、目标库、试运行摘要、有序步骤和行数上限。SQLite 执行日志在调用写入前记为 `PENDING`，恢复时用 `reconcile()` 判断是否已生效。无法确认时停下来交由人工处理。多步计划按步提交，部分完成时需要按业务流程对账或补偿。
- **上下文和工具治理。** 固定前缀、会话记忆快照和两次压缩之间只追加的历史组成模型上下文。大体积工具输出存入 SQLite。框架校验工具参数，将外部结果标记为不可信，并在进入模型上下文前检查已知注入模式。
- **可观测性。** CLI 支持本地 JSONL 和 HTML 轨迹，API 提供 SSE，模型网关记录 Token 和缓存命中指标。服务端可选接入 Langfuse。轨迹和外置内容应按业务数据管理。

接入新业务时，可以从[工具注册表](src/aegis_harness/tools/registry.py)、[库存适配器](demos/enterprise_ops/tools.py)和 [LangGraph 入口](src/aegis_harness/core/graph.py)开始。为每种业务变更定义试运行与写入工具，明确参数类型、写入范围、健康检查和只读对账方法。

## 可选的真实模型

将 [`.env.example`](.env.example) 复制为 `.env`，填写 `DEEPSEEK_API_KEY`。示例还列出了可选的 `AEGIS_LLM_BASE_URL`、`AEGIS_LLM_MODEL`、采样配置及 Langfuse 配置。

```sh
uv run --env-file .env python -m aegis_harness.cli demo --model-mode deepseek --workdir .aegis-demo/live --with-mcp
```

如果进入待审批状态，后续命令使用相同的 `--env-file`、`--model-mode deepseek`、`--workdir` 和 `--with-mcp`。调用外部模型时使用演示数据或脱敏数据。

## 测试和基准

```sh
uv run ruff check src demos evals tests
uv run mypy
uv run pytest tests/unit
uv run pytest tests/chaos/test_crash_recovery.py
uv run python -m evals.runner --mode fixture --min-pass-rate 1.0 --report traces/eval.md
```

[基准报告](benchmarks/report.md)记录了 50/50 次子进程崩溃恢复、库存演示适配器零重复副作用、30/30 项预期安全拒绝，以及 40/40 个固定用例达到预期。独立的真实 DeepSeek 评估中，5 个用例有 1 个到达 `DONE`，其余触发护栏或需要对账。固定用例与真实模型评估衡量的是不同维度。

配置模型凭证后，可以运行 `uv run --env-file .env python benchmarks/ab_kv_cache.py --json-out traces/ab-kv-cache.json` 复现缓存对照实验。方法、耗时和逐轮数据见基准报告。

## 目录结构

| 路径 | 内容 |
| --- | --- |
| [`src/aegis_harness/`](src/aegis_harness/) | 阶段图、执行循环、工具注册、上下文、恢复、CLI、API 和追踪 |
| [`src/aegis_harness/api/console/`](src/aegis_harness/api/console/) | 中文执行控制台、库存审批和恢复交互 |
| [`demos/enterprise_ops/`](demos/enterprise_ops/) | 订单和库存模拟数据、模拟模型、工具及本地 MCP Runbook |
| [`evals/`](evals/) | YAML 用例、故障注入和结果校验 |
| [`tests/`](tests/) | 单元、集成和子进程崩溃恢复测试 |
| [`benchmarks/`](benchmarks/) | 真实模型基准脚本和测量结果 |

## 贡献和许可

本地开发和提交 PR 的方式见[贡献指南](CONTRIBUTING.md)。常规问题和改进建议请使用 [GitHub Issue 模板](https://github.com/Ztwo02/Aegis-Harness/issues/new/choose)。涉及敏感安全信息时，请使用[安全报告指引](SECURITY.md)。

本项目采用 [MIT 许可证](LICENSE)。
