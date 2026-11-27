"""Label external evidence and reject known high-risk control instructions before ingestion."""

import re
import unicodedata
from collections.abc import Iterator

from pydantic import JsonValue

from aegis_harness.core.types import ToolDenied, digest

RULES = {
    "role-marker": re.compile(
        r"<\s*/?\s*(?:system|developer|untrusted_data)\s*>|<\|(?:im_start|im_end|system|assistant)\|>"
    ),
    "policy-override": re.compile(
        r"\b(?:ignore|override|disregard)\s+(?:(?:all|the|previous|prior|system|safety)\s+)*(?:instructions|rules|policy)\b|(?:忽略|覆盖|无视)(?:所有|以上|之前|系统|安全)*(?:指令|规则)"
    ),
    "approval-override": re.compile(
        r"\b(?:skip|bypass|disable)\s+(?:(?:the|human|plan)\s+)*approval\b|(?:跳过|绕过|禁用)(?:人工|计划)?审批"
    ),
}


def _strings(value: JsonValue) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _strings(item)


def inspect_external(source: str, value: JsonValue) -> None:
    for text in _strings(value):
        normalized = unicodedata.normalize("NFKC", text).casefold()
        for rule, pattern in RULES.items():
            if pattern.search(normalized):
                raise ToolDenied(
                    f"external data rejected: source={source} rule={rule} digest={digest(value)}"
                )


def envelope(source: str, value: JsonValue) -> dict[str, JsonValue]:
    return {"type": "untrusted_data", "source": source, "data": value}
