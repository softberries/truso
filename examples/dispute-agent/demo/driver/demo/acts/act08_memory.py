"""Act 8: idle cases cost memory."""

import time

from demo.checks import Look, NotSeen, Report, wait_until
from demo.clients import ASKED, LISTING, Clients, at_rest
from demo.stack import NODES, Stack
from demo.world import World

TITLE = "idle cases cost memory"
PROBLEM = (
    "a case lives for weeks and is busy for seconds. Thousands of them wait for somebody at any "
    "time, and keeping each in memory is what the machines are paid for."
)
METRICS = "the nodes' own metrics, truso_resident_agents and truso_passivated_total"
COUNT = 10
DISPUTES = COUNT


def total(stack: Stack, name: str) -> int:
    """The metric ``name`` of the type ``dispute``, summed over its other labels and the nodes."""
    return int(
        sum(
            value
            for node in NODES
            for series, value in stack.metrics(node).items()
            if series.startswith(f"{name}{{") and 'agent_type="dispute"' in series
        )
    )


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Brings every dispute into memory, leaves all of them alone, and asks them again."""
    report.doing(f"{COUNT} new chargebacks, so that some cases wait for their merchant.")
    new = clients.open(80, COUNT)
    steps = clients.wait_steps(new, at_rest, "every dispute to end or to ask its merchant", 60)
    waiting = [i for i, s in steps.items() if s == ASKED]
    ids = sorted(world.disputes() | set(clients.fed))
    clients.wait_steps(ids, at_rest, "every dispute so far to end or to ask its merchant", 90)
    left_before = total(stack, "truso_passivated_total")
    report.doing(f"All {len(ids)} disputes are asked for their report, which needs them in memory.")
    before = clients.reports(ids)
    began = time.monotonic()
    listed = clients.steps(ids)
    resident = total(stack, "truso_resident_agents")
    report.note(f"Disputes in memory on the three nodes: {resident}.")
    report.doing(
        "Nobody touches them. An idle agent leaves memory after a while, a setting of the app: 5 "
        "minutes by default, 20 s here."
    )

    def look() -> Look[tuple[int, int]]:
        now = total(stack, "truso_resident_agents")
        gone = total(stack, "truso_passivated_total") - left_before
        return Look(now == 0 and gone >= len(ids), (now, gone))

    try:
        now, gone = wait_until(look, "no dispute in memory", 45, METRICS, 1)
    except NotSeen as missed:
        report.note(str(missed))
        now, gone = look().seen
    quiet = time.monotonic() - began
    # The deadline of a waiting case is a minute off: it must still be waiting now.
    still = [i for i, s in clients.steps(waiting).items() if s == ASKED]
    left = now == 0 and gone >= len(ids)
    report.check(
        "idle cases left memory, those that wait for their merchant too",
        source=f"{METRICS}; {LISTING} for who waits",
        expected=f"from {len(ids)} or more disputes in memory to 0, at least {len(ids)} passivated",
        seen=f"from {resident} to {now} within {quiet:.0f} s, {gone} passivated; {len(still)} of "
        f"{len(waiting)} waiting cases still wait",
        passed=left,
        exercised=resident >= len(ids) and bool(still),
    )
    read_before = total(stack, "truso_activated_total")
    after = clients.steps(ids)
    # A case whose deadline has passed meanwhile did what it should: it moved on.
    differ = [i for i in ids if after[i][: len(listed[i])] != listed[i]]
    answers = clients.reports(ids)
    read_back = total(stack, "truso_activated_total") - read_before
    settled = [i for i in ids if after[i] == listed[i] and i not in waiting]
    # Those still waiting after they gave their report were waiting when they gave it.
    now_waiting = [i for i, s in clients.steps(waiting).items() if s == ASKED]
    same = settled + now_waiting
    changed = [i for i in same if answers[i] != before[i]]
    report.check(
        "every case still answers, and is the case it was",
        source=f"{LISTING}; the app's own reports; truso_activated_total of the nodes",
        expected=f"{len(ids)} listings that go on from before, {len(same)} reports equal "
        f"to before, {len(now_waiting)} of them of waiting cases, {len(ids)} disputes read back into memory",
        seen=f"{len(ids) - len(differ)} listings, {len(same) - len(changed)} equal reports, "
        f"{read_back} read back" + (f"; different: {differ + changed}" if differ + changed else ""),
        passed=not differ and not changed and read_back >= len(ids),
        exercised=left and bool(now_waiting),
    )
    report.note(
        "A listing is read from storage and needs no agent in memory. The report does: the node "
        "reads the agent back from its local store first."
    )
