"""One dispute's journal as a timeline: what a person reads, and the JSON a machine reads.

The journal is decrypted here, and the cardholder's data with it. ``redacted`` takes that out before
anything is written; ``told`` picks the fields it shows one by one.
"""

import json
from collections.abc import Collection, Sequence
from typing import Any

from demo.journal import Record, parsed

#: What every piece of the demo's cardholder data starts with.
MARKER = "CARDHOLDER-"
WITHHELD = "<withheld: cardholder data>"
#: The way of a dispute that asked its merchant and was then fought. What is in one set may come in
#: any order: lookups run side by side, and the records of one decision are written together.
FOUGHT_AFTER_ASKING: tuple[frozenset[str], ...] = (
    frozenset({"received Open"}),
    frozenset({"asked order", "asked shipment", "asked fraud", "told merchant DisputeOpened"}),
    frozenset({"order answered", "shipment answered", "fraud answered"}),
    frozenset({"asked the model"}),
    frozenset({"the model answered"}),
    frozenset({"wait opened"}),
    frozenset({"received reply"}),
    frozenset({"decided fight", "wait answered", "asked submit"}),
    frozenset({"submit answered", "told merchant DisputeClosed"}),
)


def _first(value: Any) -> str:
    """The name of an enum value as the app writes it: a string, or an object with one key."""
    return value if isinstance(value, str) else next(iter(value), "")


def tools(records: Sequence[Record]) -> dict[str, str]:
    """The tool of each call, by call id."""
    return {r.call or "": r.json()["tool"] for r in records if r.kind == "ToolIntent"}


def milestones(records: Sequence[Record]) -> list[tuple[str, Record]]:
    """The steps of a dispute in the order of its journal. A record that is neither a known step nor
    only the bookkeeping of one is a step under its own name, so that nothing odd goes unseen."""
    tool = tools(records)
    found = []
    for r in records:
        match r.kind:
            case "InputReceived" if r.call is None:
                body = r.json()
                reply = isinstance(body, dict) and "decision" in body
                name = "received reply" if reply else f"received {r.command() or 'nothing known'}"
            case "ToolIntent":
                name = f"asked {tool[r.call or '']}"
            case "ToolResult":
                name = f"{tool.get(r.call or '', '?')} answered"
            case "LlmIntent":
                name = "asked the model"
            case "LlmResult":
                name = "the model answered"
            case "WaitOpened":
                name = "wait opened"
            case "WaitClosed":
                name = f"wait {r.json()['how']}"
            case "MessageSent":
                name = f"told {r.json()['to']['type']} {_first(r.json()['body'])}"
            case "Event" if _first(r.json()) == "Decided":
                name = f"decided {r.json()['Decided']['decision']}"
            case "Event" | "OutputEmitted" | "InputReceived":
                continue
            case _:
                name = f"{r.kind} {r.reason or ''}".strip()
        found.append((name, r))
    return found


def out_of_place(names: Sequence[str], way: Sequence[Collection[str]]) -> list[str]:
    """What is missing, doubled, unexpected or in the wrong order in ``names``; empty if they
    follow ``way``."""
    wrong = []
    rest = list(names)
    for stage in way:
        now, rest = rest[: len(stage)], rest[len(stage) :]
        if sorted(now) != sorted(stage):
            wrong.append(f"expected {sorted(stage)}, found {now}")
    if rest:
        wrong.append(f"nothing more expected, found {rest}")
    return wrong


def told(records: Sequence[Record], blobs: dict[str, int]) -> list[str]:
    """The timeline as lines of text; ``blobs`` has the size of each call's answer that is in the
    blob store. Records written together share the time in front of the first."""
    lines = []
    cause = None
    for name, r in milestones(records):
        clock = f"{r.time:%H:%M:%S}.{r.time.microsecond // 1000:03}"
        lines.append(
            f"{clock if r.cause != cause else ' ' * 12}  {r.seq:>3}  {name}{_detail(name, r, blobs)}"
        )
        cause = r.cause
    return lines


def _detail(name: str, r: Record, blobs: dict[str, int]) -> str:
    """What to say about a step besides its name, from fields known to hold no personal data."""
    body = r.json() if r.kind != "InputRejected" else {}
    match name:
        case "received Open":
            case = body["Open"]
            amount = f"{case['amount_cents'] / 100:.2f} {case['currency']}"
            return f": {case['event_id']}, {amount}, for {case['merchant_id']}"
        case "received reply":
            return f": '{body['decision']}'"
        case "order answered":
            return f": {body['item']}"
        case "shipment answered":
            size = blobs.get(r.call or "")
            stored = f"; the answer, {size} bytes, is in the blob store" if size else ""
            return (
                f": {body.get('carrier')}, delivered: {str(body.get('delivered')).lower()}{stored}"
            )
        case "fraud answered":
            return f": score {body['score']} (cardholder withheld)"
        case "submit answered":
            return f": {body['reference']}, {'won' if body['won'] else 'lost'}"
        case "the model answered":
            uses = [b["input"] for b in body["message"]["content"] if b["type"] == "tool_use"]
            return f": advises '{uses[0].get('decision')}'" if uses else ""
    return f" [{r.call}]" if name.startswith("asked ") else ""


def _withhold(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: WITHHELD if k == "cardholder" else _withhold(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_withhold(v) for v in value]
    # Wherever else the data might turn up, it does not leave.
    return WITHHELD if isinstance(value, str) and MARKER in value else value


def redacted(line: dict[str, Any]) -> dict[str, Any]:
    """A line of ``truso journal --json`` with its payload as JSON and without cardholder data."""
    payload = line["payload"]
    try:
        payload = json.loads(payload) if payload else None
    except ValueError:
        pass
    return _withhold({**line, "payload": payload})


def exported(dispute: str, lines: Sequence[dict[str, Any]]) -> str:
    """The JSON export: every record of the journal, and the steps made of them."""
    steps = [
        {"seq": r.seq, "time": r.time.isoformat(), "step": name}
        for name, r in milestones([parsed(line) for line in lines])
    ]
    records = [redacted(line) for line in lines]
    return json.dumps({"dispute": dispute, "steps": steps, "records": records}, indent=1)
