"""Official MCP Python SDK stdio adapter wired into ToolRegistry governance."""

from __future__ import annotations

import json
import os
import re
import sys
from contextlib import AsyncExitStack
from typing import Any, Self, cast

from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client
from mcp.types import TextContent
from pydantic import Field, JsonValue, create_model

from aegis_harness.core.types import Contract, NonEmpty, Phase
from aegis_harness.tools.registry import ToolContext, ToolKind, ToolRegistry


class MCPServerConfig(Contract):
    name: NonEmpty
    command: NonEmpty
    args: tuple[str, ...] = ()
    env: dict[str, str] | None = None
    cwd: str | None = None
    tool_prefix: str = ""
    kind: ToolKind = ToolKind.READ_ONLY
    phases: frozenset[Phase] = frozenset({Phase.INVESTIGATE})
    timeout_seconds: float = Field(default=15.0, gt=0)
    calls_per_minute: int = Field(default=60, ge=1)

    def model_post_init(self, __context: object) -> None:
        if self.kind == ToolKind.WRITE:
            raise ValueError("MCP tools cannot be registered directly as ToolKind.WRITE")


class MCPToolSpec(Contract):
    name: NonEmpty
    description: str = ""
    input_schema: dict[str, Any] = Field(default_factory=dict)


def _schema_type(prop: dict[str, Any]) -> Any:
    raw_type = prop.get("type")
    if isinstance(raw_type, list):
        non_null = [t for t in raw_type if t != "null"]
        base = _schema_type({**prop, "type": non_null[0] if non_null else "string"})
        return base | None if "null" in raw_type else base
    if raw_type == "string":
        return str
    if raw_type == "integer":
        return int
    if raw_type == "number":
        return float
    if raw_type == "boolean":
        return bool
    if raw_type == "array":
        items = prop.get("items")
        if isinstance(items, dict):
            item_type = _schema_type(items)
            return list[item_type]  # type: ignore[valid-type]
        return list[JsonValue]
    if raw_type == "object":
        return dict[str, JsonValue]
    return JsonValue


def json_schema_to_contract(name: str, schema: dict[str, Any]) -> type[Contract]:
    """Compile an MCP tool JSON Schema object into a strict frozen Pydantic Contract."""
    properties = schema.get("properties")
    if not isinstance(properties, dict) or not properties:
        safe = re.sub(r"[^a-zA-Z0-9_]", "_", name) or "MCPArgs"
        return cast(type[Contract], create_model(f"{safe}Args", __base__=Contract))
    required_raw = schema.get("required") or []
    required = {item for item in required_raw if isinstance(item, str)}
    fields: dict[str, Any] = {}
    for field_name, raw_prop in properties.items():
        if not isinstance(field_name, str) or not isinstance(raw_prop, dict):
            continue
        py_type = _schema_type(raw_prop)
        description = raw_prop.get("description")
        desc = description if isinstance(description, str) else None
        if "default" in raw_prop:
            fields[field_name] = (py_type, Field(default=raw_prop["default"], description=desc))
        elif field_name in required:
            fields[field_name] = (py_type, Field(description=desc))
        else:
            fields[field_name] = (py_type | None, Field(default=None, description=desc))
    safe = re.sub(r"[^a-zA-Z0-9_]", "_", name) or "MCPArgs"
    return cast(type[Contract], create_model(f"{safe}Args", __base__=Contract, **fields))


def _decode_result(result: Any) -> JsonValue:
    texts = [item.text for item in result.content if isinstance(item, TextContent)]
    if result.isError:
        detail = "\n".join(texts).strip() or "MCP tool returned an error"
        raise RuntimeError(detail)
    if result.structuredContent is not None:
        return cast(JsonValue, result.structuredContent)
    if len(texts) == 1:
        try:
            return cast(JsonValue, json.loads(texts[0]))
        except json.JSONDecodeError:
            return texts[0]
    if texts:
        return "\n".join(texts)
    return None


class MCPToolAdapter:
    """Lifecycle-managed stdio MCP client that registers tools into ToolRegistry."""

    def __init__(self, config: MCPServerConfig) -> None:
        self.config = config
        self._stack = AsyncExitStack()
        self._session: ClientSession | None = None
        self._tools: list[MCPToolSpec] = []

    async def __aenter__(self) -> Self:
        env = {
            **os.environ,
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
            "PYTHONUNBUFFERED": "1",
            **(self.config.env or {}),
        }
        params = StdioServerParameters(
            command=self.config.command,
            args=list(self.config.args),
            env=env,
            cwd=self.config.cwd,
        )
        read_stream, write_stream = await self._stack.enter_async_context(stdio_client(params))
        session = await self._stack.enter_async_context(ClientSession(read_stream, write_stream))
        await session.initialize()
        listed = await session.list_tools()
        self._session = session
        self._tools = [
            MCPToolSpec(
                name=tool.name,
                description=tool.description or "",
                input_schema=dict(tool.inputSchema or {}),
            )
            for tool in listed.tools
        ]
        return self

    async def __aexit__(self, *_: object) -> None:
        self._session = None
        await self._stack.aclose()

    def list_tools(self) -> list[MCPToolSpec]:
        return list(self._tools)

    async def call_tool(self, name: str, arguments: dict[str, JsonValue]) -> JsonValue:
        if self._session is None:
            raise RuntimeError("MCPToolAdapter is not connected")
        result = await self._session.call_tool(name, dict(arguments))
        return _decode_result(result)

    def register_into(self, registry: ToolRegistry) -> list[str]:
        registered: list[str] = []
        for spec in self._tools:
            tool_name = f"{self.config.tool_prefix}{spec.name}"
            args_model = json_schema_to_contract(tool_name, spec.input_schema)

            async def _invoke(
                args: Contract,
                context: ToolContext,
                *,
                _remote_name: str = spec.name,
            ) -> JsonValue:
                del context
                payload = cast(dict[str, JsonValue], args.model_dump(mode="json", exclude_none=True))
                return await self.call_tool(_remote_name, payload)

            registry.register(
                tool_name,
                spec.description or f"MCP tool {spec.name} from {self.config.name}",
                self.config.kind,
                args_model,
                _invoke,
                phases=self.config.phases,
                timeout_seconds=self.config.timeout_seconds,
                calls_per_minute=self.config.calls_per_minute,
            )
            registered.append(tool_name)
        return registered


def runbook_server_config() -> MCPServerConfig:
    """Configuration for the local enterprise operations stdio MCP runbook server."""
    return MCPServerConfig(
        name="enterprise-ops-runbooks",
        command=sys.executable,
        args=("-m", "demos.enterprise_ops.mcp_runbook_server"),
    )
