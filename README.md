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

微循环限制轮数、工具调用次数、累计 Token 预算和运行时长，并检测重复的工具调用序列。离线 Token 预算采用 UTF-8 字节数作为保守上界。审批绑定会话、目标数据库、试运行摘要和有序步骤。如果库存已发生变化或健康检查失败，会话进入 NEEDS_RECONCILIATION，并保留已完成步骤的结果。
