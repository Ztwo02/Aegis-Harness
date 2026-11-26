"""Async lifecycle event fan-out on the application's event loop."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

from pydantic import Field, JsonValue

from .types import Contract, Phase


class Event(Contract):
    session_id: str
    phase: Phase
    name: str
    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    data: dict[str, JsonValue] = Field(default_factory=dict)


class EventBus:
    def __init__(self) -> None:
        self._subscribers: dict[asyncio.Queue[Event], str | None] = {}

    @contextmanager
    def subscribe(self, session_id: str | None = None) -> Iterator[asyncio.Queue[Event]]:
        queue: asyncio.Queue[Event] = asyncio.Queue()
        self._subscribers[queue] = session_id
        try:
            yield queue
        finally:
            del self._subscribers[queue]

    async def emit(self, session_id: str, phase: Phase, name: str, **data: JsonValue) -> None:
        event = Event(session_id=session_id, phase=phase, name=name, data=data)
        for queue, selected in tuple(self._subscribers.items()):
            if selected is None or selected == session_id:
                await queue.put(event)
