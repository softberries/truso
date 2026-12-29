"""Act 3: a paused node comes back as a zombie."""

import time
from collections import Counter

from demo.checks import Look, NotSeen, Report, wait_until
from demo.clients import ASKED, CLOSED_PATHS, LISTING, Clients
from demo.faults import aim, wait_owners
from demo.journal import JOURNAL, ignored, problems, read
from demo.stack import Stack
from demo.world import LEDGER, World

TITLE = "a paused node comes back as a zombie"
PROBLEM = (
    "a node freezes (a long GC pause, a suspended VM). The others take its work over. Then it wakes "
    "up, believes it is still in charge, and carries on where it stopped."
)
COUNT = 10
#: What a node logs when it finds that it lost a partition.
LOST = ("writer fenced", "partitions revoked", "calls of a partition this node lost cancelled")


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Pauses the node with the most order lookups under way, lets another take over, and wakes it
    with the answers of its old calls waiting for it."""
    ids = clients.ids(30, COUNT)
    report.doing(f"{COUNT} new chargebacks. The order service does not answer.")
    target = aim(stack, world, clients, "order", 30, COUNT)
    report.doing(
        f"docker pause {target.node}, which waits for {len(target.calls)} of the answers. The "
        "order service now answers; what it sends to the frozen node waits in its sockets."
    )
    paused = time.monotonic()
    stack.pause(target.node)
    try:
        frozen = {c.seq for c in world.holding("order", target.disputes)}
        world.release()
        seconds = wait_owners(stack, target.survivors, paused)
        report.note(
            f"Takeover: {seconds:.1f} s after the pause the other two nodes owned every partition."
        )
    finally:
        logged = len(stack.logs(target.node))
        stack.unpause(target.node)
    report.doing(f"docker unpause {target.node}: it wakes up with the answers in its hands.")
    clients.wait_steps(
        ids, lambda s: s == ASKED or s in CLOSED_PATHS, "every dispute to go its way", 90
    )
    stack.wait_ready()
    answered_twice = {
        call_id
        for call_id, times in Counter(
            c.call_id
            for c in world.calls("order", disputes=target.disputes)
            if c.outcome == "performed"
        ).items()
        if times > 1
    }

    def late() -> Look[set[str]]:
        journals = read(stack, target.disputes)
        calls = {call for records in journals.values() for call in ignored(records)}
        return Look(bool(answered_twice & calls), answered_twice & calls)

    try:
        late_calls = wait_until(late, "a late result in a journal", 20, JOURNAL, 1)
    except NotSeen:
        late_calls = set()

    # Read after the zombie is back and its results are in, so that what it broke would show.
    steps = clients.steps(ids)
    bad_steps = {i: " ".join(s) for i, s in steps.items() if s != ASKED and s not in CLOSED_PATHS}
    landed = bool(frozen)
    report.check(
        "no dispute has a doubled or missing step",
        source=LISTING,
        expected=f"{COUNT} disputes, each step of their way put out once and in order",
        seen=f"{COUNT - len(bad_steps)} of {COUNT}"
        + (f"; others: {bad_steps}" if bad_steps else ""),
        passed=not bad_steps,
        exercised=landed,
    )
    found = {i: p for i, records in read(stack, ids).items() if (p := problems(records))}
    report.check(
        "no journal has a gap, and every call in it has one answer that counted",
        source=JOURNAL,
        expected=f"{COUNT} journals numbered without gaps, one answer per call",
        seen=f"{COUNT - len(found)} of {COUNT}" + (f"; others: {found}" if found else ""),
        passed=not found,
        exercised=landed,
    )
    report.check(
        "results that came from both the old and the new owner were taken once, the later ignored",
        source=f"{LEDGER} (who was answered) and {JOURNAL}",
        expected="at least one late result, each journaled as ignored beside the one that counted",
        seen=f"{len(answered_twice)} calls answered to both owners; {len(late_calls)} late results "
        "journaled as DuplicateResultIgnored",
        passed=not any(i in found for i in target.disputes),
        exercised=landed and bool(late_calls),
    )
    woke = stack.logs(target.node)[logged:]
    seen = [f"'{text}' {woke.count(text)} times" for text in LOST if text in woke]
    report.note(
        f"How {target.node} learned that it had lost its partitions, from its own log on "
        f"{stack.backend}: {', '.join(seen) or 'it logged none of the lines looked for'}."
    )
    report.note(
        "Limit: this does not say that nothing the old owner wrote landed. A node that lost its "
        "partitions can still hand over a result it already had; it is recorded and ignored."
    )
