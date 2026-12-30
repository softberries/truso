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
#: What the CLI shows in place of the payload of an erased agent.
ERASED = "<erased>"
#: The reason of an input rejected because its idempotency key was seen before.
DUPLICATE = "duplicate_command"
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
    #: Why an input was rejected.
    reason: str | None = None
    #: The id of the agent whose message this is.
    peer: str | None = None
    #: The input whose handling wrote this; the records of one input are written together.
    cause: tuple[int, int] | None = None

    def json(self) -> Any:
        """The payload of a record of the runtime's own, such as ``WaitOpened``, or of an input."""
        return json.loads(self.payload or "{}")

    def command(self) -> str:
        """The name of the command an input holds, empty if the agent was erased."""
        if self.payload == ERASED:
            return ""
        body = self.json()
        return body if isinstance(body, str) else next(iter(body), "")


def lines(
    stack: Stack, agent_id: str, agent_type: str = "dispute", blobs: bool = True
) -> list[dict[str, Any]]:
    """The lines of ``truso journal --json``. Without ``blobs`` a payload in the blob store is
    left as its reference."""

    def look() -> Look[list[dict[str, Any]]]:
        out = stack.cli("journal", agent_type, agent_id, "--json", blobs=blobs)
        return Look(True, [json.loads(line) for line in out.splitlines()])

    return wait_until(look, f"the journal of {agent_id}", 60, JOURNAL)


def read(stack: Stack, ids: Iterable[str], agent_type: str = "dispute") -> dict[str, list[Record]]:
    """The journal of each agent, in order of ``seq``."""
    return each(ids, lambda agent_id: [parsed(x) for x in lines(stack, agent_id, agent_type)])


def parsed(line: dict[str, Any]) -> Record:
    """A record from a line of ``truso journal --json``."""
    return Record(
        seq=line["seq"],
        kind=line["kind"],
        call=line["call"],
        time=datetime.fromisoformat(line["time"]),
        payload=line["payload"],
        reason=line["reason"],
        peer=line["peer"] and line["peer"]["id"],
        cause=line["cause"] and (line["cause"]["partition"], line["cause"]["offset"]),
    )


def refused(records: Iterable[Record]) -> list[str]:
    """Why each input was rejected that was. ``DUPLICATE`` is the runtime's own answer to an input
    whose key it remembers: the app's code never saw that one."""
    return [r.reason or "" for r in records if r.kind == "InputRejected"]


def llm_calls(journals: Iterable[Sequence[Record]]) -> Counter[str]:
    """How many records of each kind there are about LLM calls. An answer to a call made again is
    journaled as ignored, not as a second result, so results alone would not show one."""
    count: Counter[str] = Counter()
    for records in journals:
        calls = {r.call for r in records if r.kind == "LlmIntent"}
        count.update(r.kind for r in records if r.kind.startswith("Llm"))
        count.update(
            r.kind for r in records if r.kind == "DuplicateResultIgnored" and r.call in calls
        )
    return count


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
