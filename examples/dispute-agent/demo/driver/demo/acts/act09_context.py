"""Act 9: a long conversation outgrows the context."""

import textwrap
from collections.abc import Callable
from typing import Any, NamedTuple

from demo.checks import Look, NotLanded, NotSeen, Report, scaled, wait_until
from demo.clients import LISTING, Clients, at_rest
from demo.journal import JOURNAL, Record, read
from demo.stack import Stack
from demo.world import LEDGER, World

TITLE = "a long conversation outgrows the context"
PROBLEM = (
    "a merchant asks about a case again and again. The model reads only so much, and each request "
    "costs what it carries. Cut the old turns, and nobody can say later what was agreed."
)
DISPUTES = 3
#: What the merchant writes. No text is part of another.
NOTES = (
    "What exactly does the cardholder claim?",
    "Which carrier brought the parcel?",
    "The customer wrote to us in March and was happy.",
    "Can we attach that letter?",
    "How likely is it that we win?",
    "Our accountant wants the amount again.",
    "Does a refund now stop the case?",
    "Then leave it as it is, no refund.",
)
LAST = "Remind me: what did we say about a refund?"
#: DEMO_MAX_TURNS in compose.yml.
MOST = 6
#: Why the order was not carried out, when it was the model: no answer, or no summary.
MODEL_FAILED = ("provider_failed", "summary_unusable")
#: How the checks name this evidence, when the LLM is a real one.
INTENT = f"{JOURNAL}: Truso's own record of the request, not independent"


class Request(NamedTuple):
    """What an LLM request held."""

    system: str
    turns: list[str]


def turns(records: list[Record]) -> list[str]:
    """The text of every turn of the conversation, as journaled. A turn taken back, which a note
    without an answer is, is not one."""
    found: list[str] = []
    for change in (r.json() for r in records if r.kind == "ConversationChanged"):
        if "append" in change:
            found.append(text_of(change["append"]))
        elif "retract" in change:
            del found[max(0, len(found) - change["retract"]) :]
    return found


def text_of(message: dict[str, Any]) -> str:
    """The text of a message, in the journal's shape or in the LLM protocol's."""
    content = message["content"]
    if isinstance(content, str):
        return content
    return "".join(block["text"] for block in content if block["type"] == "text")


def views(records: list[Record]) -> list[dict[str, Any]]:
    """The summaries that took the place of older turns, oldest first."""
    return [r.json() for r in records if r.kind == "ContextViewUpdated"]


def covered(records: list[Record], upto: int) -> list[str]:
    """The turns a summary up to journal record ``upto`` stands for."""
    return turns([r for r in records if r.seq <= upto])


def received(calls: list[dict[str, Any]]) -> list[Request]:
    """The notes among the LLM requests that ``world`` received."""
    return [
        Request(c["system"] or "", [text_of(m) for m in c["messages"]])
        for c in calls
        if c["kind"] == "note"
    ]


def intended(records: list[Record]) -> list[Request]:
    """The LLM requests that Truso journaled before it sent them."""
    bodies = [r.json() for r in records if r.kind == "LlmIntent"]
    return [Request(b.get("system") or "", [text_of(m) for m in b["messages"]]) for b in bodies]


def carries(request: Request | None, summary: str, recent: list[str]) -> bool:
    """Whether a request held ``summary`` and exactly the ``recent`` turns."""
    return (
        request is not None
        and bool(summary)
        and summary in request.system
        and (request.turns == recent)
    )


def ordered_outcome(look: Callable[[], Look[str]], scripted: bool) -> str:
    """Waits for what became of the order to write the summary again. Raises :class:`NotLanded` if
    a real model gave no summary. That includes one that is merely slow: the order takes several
    calls one after the other, and this one wait is for all of them."""
    try:
        outcome = wait_until(look, "the outcome of the order", 60, JOURNAL, 1)
    except NotSeen as missed:
        outcome = f"nothing in {missed.timeout:.0f} s"
        if not scripted:
            raise NotLanded("a summary from the model", outcome, JOURNAL, missed.timeout) from None
    if not scripted and any(code in outcome for code in MODEL_FAILED):
        raise NotLanded("a summary from the model", outcome, JOURNAL, scaled(60))
    return outcome


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Writes notes until the conversation is compacted, rebuilds the summary, writes another."""
    ids = clients.open(90, DISPUTES)
    clients.wait_steps(ids, at_rest, "every dispute to end", 60)
    dispute = ids[-1]
    scripted = clients.scripted
    report.doing(
        f"The merchant writes {len(NOTES)} notes about {dispute}, and the model answers each. The "
        f"app lets a request carry {MOST} turns; what is older goes into a rolling summary."
    )
    for note in NOTES:
        clients.note(dispute, note, report.note)
    records = read(stack, [dispute])[dispute]
    made = views(records)
    report.note(f"The conversation has {len(turns(records))} turns; summaries made: {len(made)}.")

    report.doing(
        f"truso regenerate dispute {dispute}: the summary is thrown away and written again, from "
        "the turns in the journal."
    )
    seen = len(world.llm(dispute))
    ordered = records[-1].seq
    stack.cli("regenerate", "dispute", dispute)

    def look() -> Look[str]:
        new = [r for r in read(stack, [dispute])[dispute] if r.seq > ordered]
        ends = [r for r in new if r.kind in ("ContextViewUpdated", "InputRejected", "LlmFailed")]
        return Look(bool(ends), " ".join(f"{r.kind} {r.reason or ''}".strip() for r in ends))

    outcome = ordered_outcome(look, scripted)
    rebuilt = views(read(stack, [dispute])[dispute])
    old, new = (made[-1] if made else None), (rebuilt[-1] if rebuilt else None)
    again = bool(old and new and new["version"] == old["version"] + 1)
    older = covered(records, new["covers_up_to"]) if new else []
    sources = [text_of(m) for call in world.llm(dispute)[seen:] for m in call["messages"]]
    unread = [turn for turn in older if not any(turn in source for source in sources)]
    clean = bool(sources) and "(none)" in sources[0]
    report.check(
        "the summary was written again from the original turns, not from the old summary"
        if scripted
        else "a new version of the summary was written for the same turns",
        source=f"{LEDGER}: what the model was sent; {JOURNAL}"
        if scripted
        else f"{JOURNAL}: Truso's own record of the summary, not independent",
        expected="a new version of the summary, for the same turns"
        + ("; the model was sent each of them word for word, and no earlier summary" * scripted),
        seen=f"{outcome}; version {old['version'] if old else 'none'}, then "
        f"{new['version'] if new else 'none'}, for {len(older)} turns"
        + (f"; {len(older) - len(unread)} of them sent to the model" if scripted else ""),
        passed=again
        and new["covers_up_to"] == old["covers_up_to"]
        and bool(older)
        and (not scripted or (clean and not unread)),
    )

    if not scripted:
        text = new["summary"] if new else "none"
        report.note(f"The summary, from the journal: {textwrap.shorten(text, 600)}")
        report.note(
            "Limit: nobody outside Truso sees what a real model was sent for a summary, so it is "
            "not checked that it was the original turns."
        )

    report.doing("The merchant writes once more.")
    seen = len(world.llm(dispute))
    ordered = read(stack, [dispute])[dispute][-1].seq
    clients.note(dispute, LAST, report.note)
    records = read(stack, [dispute])[dispute]
    summary = new["summary"] if new else ""
    everything = turns(records)
    # The answer to the last note came after the request.
    recent = everything[len(older) : -1]
    if scripted:
        sent = received(world.llm(dispute)[seen:])
    else:
        sent = intended([r for r in records if r.seq > ordered])
    request = sent[-1] if sent else None
    report.check(
        "the next request carried the summary and the recent turns, and no older one",
        source=(LEDGER if scripted else INTENT) + f", against {JOURNAL}",
        expected=f"the summary, and at most {MOST} turns of {len(everything) - 1}: the latest",
        seen="no request"
        if request is None
        else f"summary {'sent' if summary and summary in request.system else 'NOT sent'}, "
        f"{len(request.turns)} turns, {'the latest' if request.turns == recent else 'others'}",
        passed=carries(request, summary, recent) and len(recent) <= MOST,
    )

    answers = [
        o.payload["answer"]
        for o in clients.outputs("dispute", [dispute])[dispute]
        if o.payload.get("type") == "note_answered" and o.payload["answer"] is not None
    ]
    said = [turn for pair in zip((*NOTES, LAST), answers, strict=False) for turn in pair]
    report.check(
        "the journal still holds every turn, word for word",
        source=f"{JOURNAL}, against what the merchant sent and {LISTING}",
        expected=f"{2 * (len(NOTES) + 1)} turns: each note and its answer, in order",
        seen=f"{len(everything)} turns, {'equal' if everything == said else 'different'}",
        passed=everything == said and len(said) == 2 * (len(NOTES) + 1),
        exercised=bool(older),
    )
    report.note(
        "Limit: a summary loses detail; that is its purpose. It never replaces the journal, so a "
        "better one can be written later. Summary calls are LLM calls: at-least-once, and billed."
    )
