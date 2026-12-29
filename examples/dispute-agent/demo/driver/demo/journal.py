"""A dispute's journal, as the ``truso`` CLI prints it.

The payloads are decrypted, so nothing here puts one in a message.
"""

import json
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from demo.checks import Look, wait_until
from demo.clients import each
from demo.stack import Stack

#: How the checks name this evidence.
JOURNAL = "truso journal --json, read from the backend by the CLI"
INTENTS = {"ToolIntent", "LlmIntent"}
ANSWERS = {
    "ToolResult",
    "ToolFailed",
    "ToolUnknown",
    "ToolRejected",
    "LlmResult",
    "LlmFailed",
}


@dataclass(frozen=True)
class Record:
    """One journal record."""

    seq: int
    kind: str
    call: str | None
    time: datetime
    payload: str | None = field(repr=False)

    def json(self) -> dict[str, Any]:
        """The payload of a record of the runtime's own, such as ``WaitOpened``."""
        return json.loads(self.payload or "{}")


def read(stack: Stack, ids: Iterable[str]) -> dict[str, list[Record]]:
    """The journal of each dispute, in order of ``seq``."""

    def one(dispute: str) -> list[Record]:
        def look() -> Look[list[Record]]:
            lines = stack.cli("journal", "dispute", dispute, "--json").splitlines()
            records = []
            for line in map(json.loads, lines):
                time = datetime.fromisoformat(line["time"])
                records.append(
                    Record(line["seq"], line["kind"], line["call"], time, line["payload"])
                )
            return Look(True, records)

        return wait_until(look, f"the journal of {dispute}", 60, JOURNAL)

    return each(ids, one)


def problems(records: Sequence[Record]) -> list[str]:
    """What is missing or doubled in a settled journal: gaps in the numbering, calls without an
    answer, and calls answered more than once. A second answer that was ignored is neither."""
    found = []
    seqs = [record.seq for record in records]
    if not seqs:
        found.append("the journal is empty")
    elif seqs != list(range(1, len(seqs) + 1)):
        found.append(f"the numbering has gaps or repeats: {len(seqs)} records, last {seqs[-1]}")
    intents = Counter(r.call for r in records if r.kind in INTENTS)
    answers = Counter(r.call for r in records if r.kind in ANSWERS)
    for call in intents.keys() | answers.keys():
        if (intents[call], answers[call]) != (1, 1):
            found.append(f"call {call}: {intents[call]} intents, {answers[call]} answers")
    return found


def ignored(records: Iterable[Record]) -> list[str]:
    """The calls of which a second answer arrived and was ignored."""
    return [r.call or "" for r in records if r.kind == "DuplicateResultIgnored"]
