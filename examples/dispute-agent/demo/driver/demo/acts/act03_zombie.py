"""Act 3: a paused node comes back as a zombie."""

import time
from collections import Counter
from dataclasses import dataclass

from demo.checks import Look, NotSeen, Report, wait_until
from demo.clients import ASKED, CLOSED_PATHS, LISTING, Clients, at_rest
from demo.faults import Target, aim, wait_moved
from demo.journal import ANSWERS, JOURNAL, ignored, problems, read
from demo.stack import NODES, Stack
from demo.world import LEDGER, World

TITLE = "a paused node comes back as a zombie"
PROBLEM = (
    "a node freezes (a long GC pause, a suspended VM). The others take its work over. Then it wakes "
    "up, believes it is still in charge, and carries on where it stopped."
)
COUNT = 10
DISPUTES = COUNT
ATTEMPTS = 3
#: What a node logs when it finds that it lost a partition.
LOST = ("writer fenced", "partitions revoked", "calls of a partition this node lost cancelled")


@dataclass(frozen=True)
class Attempt:
    """One pause of a node with lookups under way, and what came of it."""

    target: Target
    #: Whether the node still waited for its answers once it was frozen.
    frozen: bool
    #: The calls ``world`` answered to both owners.
    twice: set[str]
    #: Those of them whose later answer is in a journal, as ignored.
    late: set[str]
    #: What the node logged from before the pause on.
    log: str


def attempt(
    number: int, stack: Stack, world: World, clients: Clients, report: Report
) -> tuple[list[str], Attempt]:
    """Pauses the node with the most order lookups under way, lets another take over, and wakes it
    with the answers of its old calls waiting for it. Returns the new disputes, and what came."""
    batch = 29 + number
    ids = clients.ids(batch, COUNT)
    report.doing(f"{COUNT} new chargebacks. The order service does not answer.")
    logged = {node: len(stack.logs(node)) for node in NODES}
    target = aim(stack, world, clients, "order", batch, COUNT)
    report.doing(
        f"docker pause {target.node}, which waits for {len(target.calls)} of the answers. The "
        "order service now answers; what it sends to the frozen node waits in its sockets."
    )
    paused = time.monotonic()
    stack.pause(target.node)
    try:
        frozen = {c.seq for c in world.holding("order", target.disputes)}
        world.release()
        # No longer than this: past the lookup's timeout of 10 s an answer may be dropped.
        seconds = wait_moved(stack, target, paused)
    finally:
        stack.unpause(target.node)
    report.note(
        f"Takeover: {seconds:.1f} s after the pause the other two nodes owned its disputes."
    )
    report.doing(f"docker unpause {target.node}: it wakes up with the answers in its hands.")
    clients.wait_steps(ids, at_rest, "every dispute to end or to wait for its merchant", 90)
    stack.wait_ready()
    answered = Counter(
        c.call_id
        for c in world.calls("order", disputes=target.disputes)
        if c.outcome == "performed" and c.call_id
    )
    twice = {call_id for call_id, times in answered.items() if times > 1}

    def look() -> Look[set[str]]:
        journals = read(stack, target.disputes)
        late = twice & {call for records in journals.values() for call in ignored(records)}
        return Look(bool(late), late)

    try:
        late = wait_until(look, "a late result in a journal", 10, JOURNAL, 1)
    except NotSeen:
        late = set()
    log = stack.logs(target.node)[logged[target.node] :]
    return ids, Attempt(target, bool(frozen), twice, late, log)


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Repeats the fault until an old answer did reach the node in time, or gives up."""
    ids: list[str] = []
    attempts: list[Attempt] = []
    while not any(a.late for a in attempts) and len(attempts) < ATTEMPTS:
        if attempts:
            report.note(
                "No late answer was taken this time. A lookup gives up 10 s after it began, and the "
                f"node may have woken after that. The fault is repeated, attempt {len(attempts) + 1} of at most {ATTEMPTS}."
            )
        fed, made = attempt(len(attempts) + 1, stack, world, clients, report)
        ids += fed
        attempts.append(made)
    report.note(f"Attempts: {len(attempts)}. The checks cover the disputes of all of them.")

    # Read after the zombie is back and its results are in, so that what it broke would show.
    steps = clients.steps(ids)
    bad_steps = {i: " ".join(s) for i, s in steps.items() if s != ASKED and s not in CLOSED_PATHS}
    # One attempt that hit is enough: the checks cover its disputes with the others'.
    landed = any(a.frozen for a in attempts)
    twice = set().union(*(a.twice for a in attempts))
    late = set().union(*(a.late for a in attempts))
    report.check(
        "no dispute has a doubled or missing step",
        source=LISTING,
        expected=f"{len(ids)} disputes, each step of their way put out once and in order",
        seen=f"{len(ids) - len(bad_steps)} of {len(ids)}"
        + (f"; others: {bad_steps}" if bad_steps else ""),
        passed=not bad_steps,
        exercised=landed,
    )
    journals = read(stack, ids)
    found = {i: p for i, records in journals.items() if (p := problems(records))}
    report.check(
        "no journal has a gap, and every call in it has one answer that counted",
        source=JOURNAL,
        expected=f"{len(ids)} journals numbered without gaps, one answer per call",
        seen=f"{len(ids) - len(found)} of {len(ids)}" + (f"; others: {found}" if found else ""),
        passed=not found,
        exercised=landed,
    )
    counted = Counter(r.call for records in journals.values() for r in records if r.kind in ANSWERS)
    double = [call for call in twice if counted[call] != 1]
    report.check(
        "a late result of the old owner was ignored: at least one came, and none counted twice",
        source=f"{LEDGER} (who was answered) and {JOURNAL}",
        expected="of the calls answered to both owners, at least one with its later result "
        "journaled as ignored, and each with one result that counted",
        seen=f"{len(twice)} calls answered to both owners; {len(late)} late results journaled as "
        f"DuplicateResultIgnored; {len(double)} calls without exactly one result",
        passed=not double,
        exercised=any(a.frozen and a.late for a in attempts),
    )
    last = attempts[-1]
    seen = [f"'{text}' {last.log.count(text)} times" for text in LOST if text in last.log]
    report.note(
        f"How {last.target.node} learned that it had lost its partitions, from its own log on "
        f"{stack.backend}: {', '.join(seen) or 'it logged none of the lines looked for'}."
    )
    report.note(
        "Limit: this does not say that nothing the old owner wrote landed. A node that lost its "
        "partitions can still hand over a result it already had; it is recorded and ignored."
    )
