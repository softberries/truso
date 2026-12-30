"""Act 5: people answer late, or never."""

from collections import Counter
from datetime import UTC, datetime

from demo.checks import EvidenceError, Look, NotSeen, Report, wait_until
from demo.clients import ACCEPTED, ASKED, FOUGHT, LISTING, Clients, at_rest, ended
from demo.journal import DUPLICATE, JOURNAL, Record, read
from demo.stack import NODES, Stack
from demo.world import World

TITLE = "people answer late, or never"
PROBLEM = (
    "large amounts need the merchant's word, and the merchant has seven days. In that time every "
    "process is restarted more than once. Some merchants answer, some never do, and no case may be "
    "forgotten."
)
COUNT = 20
DISPUTES = COUNT
#: The longest deadline the act sits through: it is for a demo's setting, not for days.
LONGEST = 120
REPLIES = 3


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Restarts every node while disputes wait, has the portal answer some, lets the rest run out."""
    report.doing(f"{COUNT} new chargebacks; the ones over 500.00 wait for their merchant.")
    ids = clients.open(50, COUNT)
    clients.wait_steps(
        ids,
        at_rest,
        "every dispute to end or to ask its merchant",
        60,
    )
    listings = clients.outputs("dispute", ids)
    asked = {
        i: o.payload
        for i, listed in listings.items()
        for o in listed
        if o.payload.get("type") == "needs_merchant"
    }
    if not asked:
        raise EvidenceError("no dispute asked its merchant: nothing to show")
    deadline = max(payload["deadline_s"] for payload in asked.values())
    report.note(
        f"{len(asked)} disputes wait. The deadline that is 7 days in the story is {deadline} s "
        "here: a setting of the app, not a simulated clock."
    )

    stopping = datetime.now(UTC)
    report.doing("All three nodes are stopped, then started. For a moment nothing runs at all.")
    for node in NODES:
        stack.stop(node)
    all_down = not any(stack.running(node) for node in NODES)
    for node in NODES:
        stack.start(node)
    stack.wait_ready()
    back = datetime.now(UTC)
    report.note(f"The nodes were back {(back - stopping).total_seconds():.1f} s later.")

    # A reply against the model's advice shows that the reply is what decided.
    advice = {
        i: o.payload["request"]["recommendation"]
        for i in asked
        for o in listings[i]
        if "wait" in o.payload
    }
    advised = Counter(advice.values()).most_common(1)[0][0]
    reply = "accept" if advised == "fight" else "fight"
    candidates = [i for i in asked if advice[i] == advised]
    report.doing(
        f"In the merchant portal {min(REPLIES, len(candidates))} merchants reply '{reply}', where "
        f"the model had advised '{advised}'."
    )
    replied = clients.reply(candidates, min(REPLIES, len(candidates)), reply)
    silent = [i for i in asked if i not in replied]
    report.doing(f"The other {len(silent)} merchants say nothing. Waiting for the deadline.")
    # The last wait opened before the restart, so it is over a deadline from now at the latest.
    patience = min(deadline + 30, LONGEST)
    unfinished = None
    try:
        clients.wait_steps(asked, ended, "every waiting dispute to end", patience)
    except NotSeen as missed:
        # The checks below say what is missing; then the act ends here.
        unfinished = missed
    steps = clients.steps(asked)
    journals = read(stack, asked)
    spanned = [
        i
        for i, records in journals.items()
        if all(r.time < stopping for r in records if r.kind == "WaitOpened")
        and all(r.time > back for r in records if r.kind == "WaitClosed")
    ]
    landed = all_down and len(spanned) == len(asked)

    path = (*ASKED, "merchant_replied", *(ACCEPTED if reply == "accept" else FOUGHT))
    good = [i for i in replied if steps[i] == path and closings(journals[i]) == ["answered"]]
    report.check(
        "each case that got a reply was decided on the reply",
        source=f"{LISTING}, and {JOURNAL}",
        expected=f"{len(replied)} cases: replied once, then decided '{reply}'",
        seen=f"{len(good)} of {len(replied)}",
        passed=len(good) == len(replied),
        exercised=landed and bool(replied),
    )
    expired = [
        i
        for i in silent
        if closings(journals[i]) == ["timed_out"] and steps[i] == (*ASKED, "expired")
    ]
    report.check(
        "each other case ran into its deadline, once",
        source=f"{JOURNAL}, and {LISTING}",
        expected=f"{len(silent)} cases with exactly one timed-out wait and one 'expired' output",
        seen=f"{len(expired)} of {len(silent)}",
        passed=len(expired) == len(silent),
        exercised=landed and bool(silent),
    )
    early = [i for i in silent if not on_time(journals[i])]
    closed = [i for i in asked if len(closings(journals[i])) == 1]
    report.check(
        "no wait was lost, and none ran out early, across the restart of every node",
        source=f"{JOURNAL}: when each wait opened, was due and closed",
        expected=f"{len(asked)} waits opened before the restart and closed once after it, none "
        "timed out before it was due",
        seen=f"{len(spanned)} spanned the restart, {len(closed)} closed once, {len(early)} early",
        passed=len(closed) == len(asked) and not early,
        exercised=landed,
    )
    if unfinished:
        raise unfinished
    digest(stack, world, clients, report)


def closings(records: list[Record]) -> list[str]:
    """How each wait of the journal was closed."""
    return [r.json()["how"] for r in records if r.kind == "WaitClosed"]


def on_time(records: list[Record]) -> bool:
    """Whether no wait closed before it was due."""
    due = {r.json()["wait"]: r.json()["due"] for r in records if r.kind == "WaitOpened"}
    return all(
        r.time.timestamp() * 1000 >= due[r.json()["wait"]]
        for r in records
        if r.kind == "WaitClosed"
    )


def digest(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Holds the merchants' own counts, kept from messages, against the disputes' listings."""
    disputes = world.disputes() | set(clients.fed)
    report.doing(
        "Each dispute tells its merchant's agent when it opens and when it ends. That agent keeps "
        "count, and a timer of its own puts out a digest every 30 s."
    )
    clients.wait_steps(disputes, ended, "every dispute so far to end", 90)
    expected = {
        merchant: (0, count)
        for merchant, count in sorted(Counter(clients.merchants(disputes).values()).items())
    }

    def look() -> Look[dict[str, tuple[int, int] | None]]:
        listings = clients.outputs("merchant", expected)
        counts = {
            merchant: (listed[-1].payload["open"], listed[-1].payload["closed"]) if listed else None
            for merchant, listed in listings.items()
        }
        return Look(counts == expected, counts)

    source = "the merchant agents' own digests (the app's count), against what the feeder sent"
    try:
        counts = wait_until(look, "digests that count every dispute", 75, source, 2)
    except NotSeen as missed:
        report.note(str(missed))
        counts = look().seen
    report.check(
        "each merchant's agent heard of every one of its cases, opened and ended",
        source=source,
        expected=f"open and closed, by merchant: {expected}",
        seen=counts,
        passed=counts == expected,
    )
    received, refusals = messages(read(stack, expected, "merchant"))
    due = Counter((i, name) for i in disputes for name in ("DisputeOpened", "DisputeClosed"))
    odd = {
        f"{i} {name}": received[i, name]
        for i, name in sorted(received.keys() | due.keys())
        if received[i, name] != due[i, name]
    }
    report.check(
        "each merchant's agent was handed each message once",
        source=f"{JOURNAL}, of the merchants' agents",
        expected=f"{due.total()} messages taken, 2 from each dispute, and none refused by the app",
        seen=f"{received.total()} taken, {len(refusals)} refused"
        + (f"; other than once: {odd}" if odd else "")
        + (f"; refused: {refusals}" if refusals else ""),
        passed=not odd and not refusals,
    )


def messages(journals: dict[str, list[Record]]) -> tuple[Counter[tuple[str, str]], list[str]]:
    """The messages from disputes that the agents took, by sender and name; and those their code
    refused. One the runtime recognised as a repeat is neither: the app never saw it."""
    sent = [r for records in journals.values() for r in records if r.peer]
    taken = Counter((r.peer or "", r.command()) for r in sent if r.kind == "InputReceived")
    refusals = [
        f"{r.peer}: {r.reason}" for r in sent if r.kind == "InputRejected" and r.reason != DUPLICATE
    ]
    return taken, refusals
