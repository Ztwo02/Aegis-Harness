"""Offload oversized tool output before its first appearance in model history."""

import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path

from pydantic import Field, JsonValue

from aegis_harness.core.types import Contract, Digest, canonical_json, digest


class ReadArtifact(Contract):
    artifact_ref_id: Digest
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=128, ge=1, le=200)


class ArtifactStore:
    def __init__(self, path: Path) -> None:
        self.path = path

    async def ingest(self, session: str, result: JsonValue) -> JsonValue:
        text = result if isinstance(result, str) else canonical_json(result)
        if len(text) <= 1500:
            return result
        ref = digest([session, text])
        await asyncio.to_thread(self._save, session, ref, text)
        return {"artifact_ref_id": ref, "preview": text[:200], "length": len(text)}

    def _save(self, session: str, ref: str, text: str) -> None:
        with closing(sqlite3.connect(self.path, timeout=10)) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS artifacts (
                session_id TEXT NOT NULL, ref TEXT NOT NULL, body TEXT NOT NULL,
                PRIMARY KEY (session_id, ref))""")
            db.execute("INSERT OR IGNORE INTO artifacts VALUES (?, ?, ?)", (session, ref, text))

    def read(self, session: str, page: ReadArtifact) -> JsonValue:
        if not self.path.is_file():
            raise ValueError("unknown artifact in this session")
        uri = f"{self.path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
            row = db.execute(
                "SELECT substr(body, ?, ?), length(body) FROM artifacts WHERE session_id=? AND ref=?",
                (page.offset + 1, page.limit, session, page.artifact_ref_id),
            ).fetchone()
        if row is None:
            raise ValueError("unknown artifact in this session")
        end = page.offset + len(row[0])
        return {"text": row[0], "next_offset": end if end < row[1] else None}
