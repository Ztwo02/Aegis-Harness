"""Bounded per-target facts and a serializable, immutable session snapshot."""

import sqlite3
from contextlib import closing
from pathlib import Path

from pydantic import Field

from aegis_harness.core.types import Contract, canonical_json
from aegis_harness.reliability.injection_guard import inspect_external


class Fact(Contract):
    key: str = Field(min_length=1, max_length=96)
    value: str = Field(max_length=512)


class MemorySnapshot(Contract):
    facts: tuple[Fact, ...] = ()

    def render(self) -> str:
        return canonical_json(
            {"type": "memory_snapshot", "facts": [f.model_dump() for f in self.facts]}
        )


class MemoryStore:
    def __init__(self, path: Path, *, max_facts: int = 32) -> None:
        if max_facts < 1:
            raise ValueError("max_facts must be positive")
        self.path = path
        self.max_facts = max_facts
        with closing(sqlite3.connect(path, timeout=10)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS facts (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL,
                key TEXT NOT NULL, value TEXT NOT NULL, UNIQUE(scope, key))""")

    def remember(self, scope: str, fact: Fact) -> None:
        inspect_external("memory", [fact.key, fact.value])
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "INSERT OR REPLACE INTO facts(scope,key,value) VALUES (?,?,?)",
                (scope, fact.key, fact.value),
            )
            db.execute(
                """DELETE FROM facts WHERE sequence IN
                (SELECT sequence FROM facts WHERE scope=? ORDER BY sequence DESC LIMIT -1 OFFSET ?)""",
                (scope, self.max_facts),
            )

    def snapshot(self, scope: str) -> MemorySnapshot:
        uri = f"{self.path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
            rows = db.execute(
                """SELECT key,value FROM
                (SELECT key,value FROM facts WHERE scope=? ORDER BY sequence DESC LIMIT ?) ORDER BY key""",
                (scope, self.max_facts),
            )
            return MemorySnapshot(facts=tuple(Fact(key=key, value=value) for key, value in rows))
