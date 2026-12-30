"""Act 4: the effect that must happen once."""

import time
from collections import Counter, defaultdict
from collections.abc import Collection

from demo.checks import Look, Report
from demo.clients import LISTING, Clients, at_rest
from demo.faults import Target, aim, must_land, wait_owners
from demo.stack import Stack
from demo.world import LEDGER, Call, World

TITLE = "the effect that must happen once"
PROBLEM = (
    "the response to a chargeback is filed with the card network, and filing it twice costs money. "
    "The node dies after the network took it and before anybody heard the answer. Send it again, or "
    "not?"
)
COUNT = 10
DISPUTES = 2 * COUNT
#: How long a submission may take to settle after a takeover: 2 s start window, 10 s tool timeout
#: and 1 s margin before the status is asked, twice over if the partition moves back meanwhile.
SETTLE = 90


def doubled_or_missing(world: World, steps: dict[str, tuple[str, ...]]) -> dict[str, int]:
    """The disputes whose number of performed submissions is not 1 if they were fought, else 0."""
    performed: dict[str, int] = defaultdict(int)
    for call in world.calls("submit"):
        performed[call.dispute] += call.performed
    wanted = {i: int("decided:fight" in s) for i, s in steps.items()}
    return {
        i: performed[i]
        for i in sorted(wanted.keys() | performed.keys())
        if performed[i] != wanted.get(i, 0)
    }


def sent_blind(calls: Collection[Call]) -> list[str]:
    """The call ids sent again without the status having been asked since the last time."""
    asked: dict[str | None, bool] = {}
    blind = []
    for call in calls:
        if call.route == "status":
            asked[call.call_id] = True
        else:
            if asked.get(call.call_id) is False:
                blind.append(str(call.call_id))
            asked[call.call_id] = False
    return blind


def settled(clients: Clients, ids: list[str]) -> None:
    """Waits until every dispute has ended or waits for its merchant."""
    clients.wait_steps(ids, at_rest, "every submission to be answered", SETTLE)


def killed(stack: Stack, world: World, clients: Clients, report: Report) -> tuple[Target, bool]:
    """Kills a node whose submission was performed and not yet answered."""
    ids = clients.ids(41, COUNT)
    report.doing(
        f"First fault: {COUNT} new chargebacks. The card network files each response, but its answer "
        "does not come."
    )
    target = aim(stack, world, clients, "submit", 41, COUNT, at="after")
    waiting = {c.seq for c in world.holding("submit", target.disputes)}
    report.doing(
        f"kill -9 {target.node}, which waits for {len(waiting)} answers. The responses are filed; "
        "no node knows."
    )
    since = time.monotonic()
    stack.kill(target.node)

    def cut_off() -> Look[int]:
        calls = [c for c in world.calls("submit") if c.seq in waiting]
        gone = sum(c.outcome == "abandoned" and c.performed for c in calls)
        return Look(gone == len(waiting), gone)

    try:
        must_land(cut_off, "the killed node's submissions to be cut off", 5)
    finally:
        world.release()
    report.note(f"Takeover: {wait_owners(stack, target.survivors, since):.1f} s.")
    report.doing(
        "The new owner waits until the old request can no longer be carried out (about 13 s), then "
        "asks the network's status endpoint."
    )
    settled(clients, ids)
    stack.start(target.node)
    stack.wait_ready()
    return target, bool(waiting)


def paused(stack: Stack, world: World, clients: Clients, report: Report) -> tuple[Target, bool]:
    """Pauses a node whose submission has arrived and is not performed."""
    ids = clients.ids(42, COUNT)
    report.doing(
        f"Second fault: {COUNT} new chargebacks. The card network receives each response and does "
        "nothing with it."
    )
    target = aim(stack, world, clients, "submit", 42, COUNT)
    # Read again right before the pause: the calls must be waiting, and in this node's hands.
    owners = stack.owners("dispute")
    waiting = {c.seq for c in world.holding("submit", target.disputes)}
    moved = {p: owners.get(p) for p in target.partitions if owners.get(p) != target.node}
    aimed = {c.seq for c in target.calls}
    landed = waiting == aimed and not moved
    if not landed:
        report.note(
            f"The pause is off its aim: {len(waiting & aimed)} of {len(aimed)} calls still wait, "
            f"{len(waiting - aimed)} others do; partitions that left {target.node}: "
            f"{moved or 'none'}."
        )
    report.doing(f"docker pause {target.node}, which waits for {len(waiting)} answers.")
    since = time.monotonic()
    stack.pause(target.node)
    try:
        report.note(f"Takeover: {wait_owners(stack, target.survivors, since):.1f} s.")
    finally:
        stack.unpause(target.node)
    report.doing(f"docker unpause {target.node}.")
    try:
        settled(clients, ids)
    finally:
        world.release()
    stack.wait_ready()
    return target, landed


def filed_once(
    world: World,
    clients: Clients,
    report: Report,
    steps: dict[str, tuple[str, ...]],
    landed: bool,
) -> None:
    """Holds the network's filings against the decisions the disputes put out: with a real model
    nobody knows beforehand which are fought, so the decisions are read, not assumed."""
    fought = [i for i, s in steps.items() if "decided:fight" in s]
    wrong = doubled_or_missing(world, steps)
    report.check(
        "one performed submission per fought dispute, over every act so far",
        source=f"{LEDGER}, against {LISTING}",
        expected=f"1 for each of {len(fought)} disputes decided 'fight', 0 for the other "
        f"{len(steps) - len(fought)}",
        seen="as expected" if not wrong else f"other numbers: {wrong}",
        passed=not wrong,
        exercised=landed,
    )
    if not clients.scripted:
        report.note(
            f"The model and the merchants chose which {len(fought)} disputes to fight; world still "
            "receives every submission itself."
        )


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Aims both faults at the submission, then reads the network's own record."""
    report.note(
        "The app declares the submission as Queryable: a repeat is allowed only after asking the "
        "receiver whether the first one happened. This needs a receiver with a status endpoint."
    )
    report.note(
        "The network here also knows a call id it has seen and does not file it twice. So a count "
        "of filed responses would hide a second send; a check of its own looks for those."
    )
    first, kill_landed = killed(stack, world, clients, report)
    second, pause_landed = paused(stack, world, clients, report)
    steps = clients.steps(world.disputes() | set(clients.fed))
    landed = kill_landed and pause_landed
    filed_once(world, clients, report, steps, landed)
    calls = world.calls("submit", "status")
    blind = sent_blind(calls)
    done = history(calls, first)
    resent = history(calls, second)
    report.check(
        "after a takeover the status was asked before anything was sent again",
        source=f"{LEDGER}, in order of arrival",
        expected=f"{len(first.calls)} filed before the kill: status asked, answered done, not sent "
        f"again; {len(second.calls)} not carried out before the pause: status asked, answered "
        "not_done, then sent again once",
        seen=f"after the kill: {summary(done)}; after the pause: {summary(resent)}; sent again "
        f"without asking: {blind or 'none'}",
        passed=not blind
        and all(h == ("submit", "done") for h in done)
        and all(h == ("submit", "not_done", "submit") for h in resent),
        exercised=landed,
    )
    early = [c.call_id for c in calls if c.status_asked == "early"]
    report.check(
        "the status was never asked while the first request could still be carried out",
        source=LEDGER,
        expected="no submission whose status was asked within 9 s of its arrival",
        seen=early or "none",
        passed=not early,
        exercised=landed,
    )
    report.note(
        "Limit: 'once' rests on the receiver. One without a status endpoint or its own dedupe can "
        "only be declared at-most-once: after a crash the outcome is then unknown, for a person "
        "to settle. LLM calls are at-least-once."
    )


def history(calls: Collection[Call], target: Target) -> list[tuple[str, ...]]:
    """What happened to each submission the fault hit: ``submit``, and each status answer."""
    return [
        tuple(
            "submit" if call.route == "submit" else call.outcome
            for call in calls
            if call.call_id == hit.call_id
        )
        for hit in target.calls
    ]


def summary(histories: list[tuple[str, ...]]) -> str:
    """The histories, equal ones counted."""
    counted = Counter(histories)
    return ", ".join(f"{n} x {' > '.join(history)}" for history, n in counted.items()) or "none"
