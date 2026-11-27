"""Offline model fixture. Its proposed arguments come from the actual SQL result."""

import json
from collections.abc import AsyncIterator, Sequence
from typing import Any

from aegis_harness.core.loop import ModelDelta, ToolCall
from aegis_harness.core.types import Phase


class InventoryMock:
    async def stream(
        self, phase: Phase, messages: Sequence[dict[str, Any]], tools: Sequence[dict[str, Any]]
    ) -> AsyncIterator[ModelDelta]:
        request = max(
            i for i, message in enumerate(messages) if message.get("name") == phase.value.lower()
        )
        observed = [message for message in messages[request + 1 :] if message["role"] == "tool"]
        if phase == Phase.INVESTIGATE:
            if not observed:
                yield ModelDelta(call=ToolCall(id="schema", name="inspect_schema", args={}))
            elif len(observed) == 1:
                yield ModelDelta(
                    call=ToolCall(
                        id="negative",
                        name="run_readonly_sql",
                        args={
                            "sql": "SELECT sku, quantity FROM inventory WHERE quantity < 0 ORDER BY sku"
                        },
                    )
                )
            else:
                count = len(json.loads(observed[-1]["content"])["data"]["rows"])
                yield ModelDelta(text=f"Found {count} negative inventory row(s).")
        elif phase == Phase.PROPOSE_DRY_RUN:
            if observed:
                yield ModelDelta(call=ToolCall(id="submit", name="submit_plan", args={}))
                return
            findings = json.loads(messages[request]["content"])
            table = next(
                o["result"]["data"]
                for o in findings["observations"]
                if o["tool"] == "run_readonly_sql"
            )
            for i, row in enumerate(table["rows"]):
                yield ModelDelta(
                    call=ToolCall(
                        id=f"preview-{i}",
                        name="dry_run_sql_fix",
                        args={
                            "sku": row["sku"],
                            "expected_quantity": row["quantity"],
                            "new_quantity": 0,
                        },
                    )
                )
            if not table["rows"]:
                yield ModelDelta(text="No negative inventory to repair.")
        elif phase == Phase.VERIFY:
            yield ModelDelta(call=ToolCall(id="health", name="run_health_check", args={}))
        else:
            raise AssertionError(f"unexpected model invocation in {phase}")
