"""Offline BPE estimates for a configurable DeepSeek or compatible model window."""

import base64
import gzip
from collections.abc import Sequence
from functools import lru_cache
from importlib.resources import files
from typing import Any

import tiktoken
from pydantic import Field

from aegis_harness.core.types import Contract, canonical_json

WireMessage = dict[str, Any]


@lru_cache(maxsize=1)
def encoder() -> tiktoken.Encoding:
    # Official cl100k_base merge ranks and pre-tokenization pattern from tiktoken.
    # https://openaipublic.blob.core.windows.net/encodings/cl100k_base.tiktoken
    # Uncompressed SHA-256: 223921b76ee99bde995b7ff738513eef100fb51d18c93597a113bcffe865b2a7
    asset = files("aegis_harness.context").joinpath("data", "cl100k_base.tiktoken.gz")
    pairs = (line.split() for line in gzip.decompress(asset.read_bytes()).splitlines())
    return tiktoken.Encoding(
        name="aegis-cl100k",
        pat_str=r"'(?i:[sdmt]|ll|ve|re)|[^\r\n\p{L}\p{N}]?+\p{L}++|\p{N}{1,3}+| ?[^\s\p{L}\p{N}]++[\r\n]*+|\s++$|\s*[\r\n]|\s+(?!\S)|\s",
        mergeable_ranks={base64.b64decode(token): int(rank) for token, rank in pairs},
        special_tokens={},
    )


def tokens(text: str) -> int:
    return len(encoder().encode_ordinary(text))


def message_tokens(messages: Sequence[WireMessage]) -> int:
    return sum(4 + tokens(canonical_json(message)) for message in messages)


class ContextBudget(Contract):
    window: int = Field(default=32_768, gt=0)
    reserved_output: int = Field(default=2048, gt=0)

    def usable_input(self, static_tokens: int) -> int:
        usable = self.window - self.reserved_output - static_tokens
        if usable < 1:
            raise ValueError("model window cannot fit the static prefix and output reserve")
        return usable

    @staticmethod
    def static_cost(prefix: Sequence[WireMessage], schemas: Sequence[dict[str, Any]]) -> int:
        return message_tokens(prefix) + tokens(canonical_json(schemas)) + 3
