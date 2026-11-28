# Aegis-Harness

Aegis-Harness 用 LangGraph 管理调查、试运行、审批、提交和验证五个阶段。Day 1 的示例从 SQLite 订单与库存库中查出负库存，在事务里试修并回滚。操作员核对计划后，执行器逐步提交，最后由只读健康检查验证库存与订单引用。

## 运行 Day 1 验收

在仓库根目录使用 uv。项目固定使用 Python 3.11，演示使用离线 Mock 生成工具调用。

~~~sh
uv sync --locked
uv run pytest tests/unit/test_loop_and_graph.py
~~~

## 演示库存修复

在 PowerShell 中先发起调查，查看待审批的计划和每一步的试运行结果。

~~~powershell
$run = uv run python -m demos.enterprise_ops | ConvertFrom-Json
$run.plan | ConvertTo-Json -Depth 8
$run.summaries
$run.plan_hash
~~~

此时会话停在 AWAITING_APPROVAL。示例中 SKU-100 的实际库存仍为 -3。确认试运行只影响这一行后，将显示的计划哈希传给新进程。

~~~powershell
uv run python -m demos.enterprise_ops --approve $run.plan_hash
~~~

成功时输出 DONE、实际变更行数和健康检查结果。SKU-100 库存变为 0，审计表和幂等账本各新增一条记录。默认的业务库和 LangGraph 检查点保存在 .aegis-demo 目录。再次运行第一条演示命令可查看已保存的会话。使用两个命令共有的 --workdir 参数可以另起一套示例数据。

微循环限制轮数、工具调用次数、累计 Token 预算和运行时长，并检测重复的工具调用序列。审批绑定会话、目标数据库、试运行摘要和有序步骤。如果库存已发生变化或健康检查失败，会话进入 NEEDS_RECONCILIATION，并保留已完成步骤的结果。

## Day 2 执行恢复

每次写入前，执行器重新核对审批、步骤索引、工具、参数和行数上限。执行日志以 SQLite WAL 和 FULL 同步模式先落盘 PENDING，再写业务库。库存、审计记录和业务幂等账本在同一业务事务内提交。进程异常终止后，在原工作目录运行以下命令可继续已审批的会话。

~~~sh
uv run python -m demos.enterprise_ops --recover
~~~

| 重启时的证据 | 执行器的动作 |
| --- | --- |
| 执行日志已有 COMMITTED | 返回原始结果 |
| PENDING，业务账本确认已生效 | 从业务账本取回结果并补记 COMMITTED |
| PENDING，只读对账确认未生效 | 记一次重试，再执行原步骤 |
| PENDING，缺少对账钩子或结果不确定 | 保留 PENDING，会话转入 NEEDS_RECONCILIATION 等待人工处理 |

同一会话的审批决定受跨进程 SQLite 写锁保护。执行器另持一把写锁，覆盖从读执行日志、查业务账本到更新执行日志的整个窗口。进程退出时操作系统会释放锁。

## Day 2 上下文

每次请求按顺序发送静态指令、会话创建时冻结的 Fact 快照和只追加的历史。可见工具随阶段切换。外部工具结果先经过指令规则检查，再以带来源的数据进入模型。超过 1,500 个字符的结果写入 SQLite，历史保存前 200 个字符和可分页读取的引用。

上下文可用输入为模型窗口减去预留输出及静态开销，静态开销包含指令、记忆和本阶段工具定义。历史达到可用预算的 85% 时整批压缩至 50% 以内。默认使用确定性提取器。传入 `LLMSchemaCompactor(chat_model)` 可启用模型的固定 Schema 摘要，`open_harness(..., budget=ContextBudget(window=..., reserved_output=...), summarizer=...)` 可配置窗口和压缩器。

离线 Token 估算使用随包提供的 cl100k_base 词表和 tiktoken。DeepSeek 或其他兼容模型的窗口由调用方配置，实际用量以服务端返回值为准。[词表来源](https://openaipublic.blob.core.windows.net/encodings/cl100k_base.tiktoken)

## 运行 Day 2 验收

~~~sh
uv sync --locked
uv run pytest tests/unit/test_security.py -k security_gate
uv run pytest tests/unit/test_context.py
uv run pytest tests/chaos/test_crash_recovery.py
uv run pytest
~~~

安全门禁包含 30 个权限、计划变更及脏订单备注用例。混沌套件按固定种子打乱四个窗口，共运行 50 轮，分为 10 批。每轮启动独立 worker，硬终止后核验磁盘中间态，再由新进程从真实 LangGraph 检查点恢复。断言同时检查库存、审计行、幂等账本、WAL 结果和实际写工具调用次数。

## Day 3 网关、MCP、SSE 与可观测性

- **流式容错网关**（`src/aegis_harness/reliability/llm_gateway.py`）：默认适配 DeepSeek / OpenAI-Compat 流式接口，包含 Sampling Guard、中英文 N-gram 重复熔断（`StreamGuard`）、CacheBust 退避重试，以及原生 `prompt_cache_hit_tokens` / `TTFT` 埋点。
- **官方 MCP Stdio 适配器**（`src/aegis_harness/tools/mcp_adapter.py` & `demos/enterprise_ops/mcp_runbook_server.py`）：基于官方 `mcp` Python SDK 挂载本地 Runbook 服务（`search_runbook` / `get_runbook`），统一纳入 `ToolRegistry` 阶段掩码、Pydantic 严格校验、注入防线与 Artifact 外置。
- **FastAPI SSE + 审批 API 与本地 Trace 瀑布图**（`src/aegis_harness/api/server.py`, `src/aegis_harness/observability/`, `src/aegis_harness/cli.py`）：提供即时首包 SSE 事件流、审批/恢复接口、OTel 语义 JSONL 轨迹与单文件交互式 HTML 瀑布图，以及零重型 SDK 的可选 `LangfuseExporter` 和多阶段 `Dockerfile`。

### 运行 Day 3 验收

~~~sh
uv sync --locked
uv run pytest tests/unit/test_gateway.py tests/unit/test_mcp_adapter.py tests/unit/test_api_and_obs.py
uv run aegis demo --workdir .aegis-demo/day3 --with-mcp
uv run aegis serve --workdir .aegis-demo/day3 --with-mcp
~~~
