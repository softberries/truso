"""Server-sent events read from bytes, as they arrive. No I/O.

Lines end with ``\\n``, ``\\r`` or ``\\r\\n``. A line is decoded once it is whole,
so a chunk may end anywhere, inside a character or between ``\\r`` and ``\\n``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

_LINE_END = re.compile(rb"\r\n|\r|\n")
_BOM = b"\xef\xbb\xbf"


@dataclass(frozen=True, repr=False)
class SseEvent:
    """One event."""

    event: str
    """``message`` if the event did not name itself."""
    data: str
    id: str | None
    """Of this event only; ``None`` if it had none."""

    def __repr__(self) -> str:
        # The data holds a payload and ids.
        return f"SseEvent(event=<redacted>, id={self.id is not None})"


class SseParser:
    """The events of one response. Comments are dropped."""

    def __init__(self) -> None:
        # The pieces of the line that has not ended.
        self._line: list[bytes] = []
        self._after_cr = False
        self._first = True
        self._event = ""
        self._data: list[str] = []
        self._id: str | None = None

    def feed(self, chunk: bytes) -> list[SseEvent]:
        """The events that ``chunk`` completes."""
        if not chunk:
            return []
        if self._after_cr and chunk.startswith(b"\n"):
            chunk = chunk[1:]
        self._after_cr = chunk.endswith(b"\r")
        *ended, rest = _LINE_END.split(chunk)
        events: list[SseEvent] = []
        for piece in ended:
            line = b"".join((*self._line, piece))
            self._line.clear()
            if self._first:
                line = line.removeprefix(_BOM)
                self._first = False
            event = self._read(line.decode("utf-8", "replace"))
            if event is not None:
                events.append(event)
        if rest:
            self._line.append(rest)
        return events

    def _read(self, line: str) -> SseEvent | None:
        if not line:
            return self._dispatch()
        if line.startswith(":"):
            return None
        name, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if name == "event":
            self._event = value
        elif name == "data":
            self._data.append(value)
        elif name == "id" and "\0" not in value:
            self._id = value
        return None

    def _dispatch(self) -> SseEvent | None:
        event = None
        if self._data:
            event = SseEvent(self._event or "message", "\n".join(self._data), self._id)
        self._event, self._data, self._id = "", [], None
        return event
