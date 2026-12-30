"""Act 10: ship a new version of the agent."""

import re
import time
from typing import Any

from demo.acts.act04_once import doubled_or_missing
from demo.checks import EvidenceError, Look, NotLanded, NotSeen, Report, wait_until
from demo.clients import ASKED, CLOSED_PATHS, FOUGHT, LISTING, Clients, at_rest, each, ended
from demo.faults import OWNERS
from demo.journal import JOURNAL, Record, read
from demo.stack import NODES, Stack
from demo.world import LEDGER, World

TITLE = "ship a new version of the agent"
PROBLEM = (
    "the next release keeps a new field in every case. There are open cases, some waiting for "
    "a person, some in the middle of a lookup, and their history was written by the old code."
)
REPLIES = 2
#: New disputes: those that may wait for their merchant, and those cut off in a lookup.
COUNT, LOOKING = 10, 4
DISPUTES = COUNT + LOOKING
#: The lookups that get no answer until the nodes are down. The third is the fraud score.
HELD = ("order", "shipment")
#: What a node says when it finds data of a newer version than its own.
REFUSAL = re.compile(r"[^\n]*(?:newer than this node|is newer)[^\n]*")
VERSION = re.compile(r"node starting.*?state_version=(\d+)")
#: The first score of each risk band but the lowest (dispute.rs).
MEDIUM, HIGH = 30, 70


def band(score: int | None) -> str | None:
    """The risk band version 2 gives a fraud score, worked out here on its own."""
    if score is None:
        return None
    return "low" if score < MEDIUM else "medium" if score < HIGH else "high"


def upgraded(old: dict[str, Any], new: dict[str, Any]) -> bool:
    """Whether version 2's report is version 1's with the right risk band added."""
    return new == {**old, "risk_band": band(old["fraud_score"])}


def scored(records: list[Record]) -> tuple[int, int] | None:
    """The number of the journal record with the fraud score, and the score."""
    for r in records:
        if r.kind == "Event" and r.command() == "FraudScored":
            return r.seq, r.json()["FraudScored"]["report"]["score"]
    return None


def serving(stack: Stack) -> tuple[dict[str, str], list[str]]:
    """The state version each node last started with, and what any node refused to open."""
    versions, refusals = {}, []
    for node in NODES:
        log = stack.logs(node)
        starts = VERSION.findall(log)
        versions[node] = f"v{starts[-1]}" if starts else "none"
        refusals += [f"{node}: {line.strip()[-300:]}" for line in REFUSAL.findall(log)[-1:]]
    return versions, refusals


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Stops version 1 with cases under way, starts version 2, and follows them to their end."""
    report.note(
        "Old and new nodes cannot share an agent type: an old one cannot read what a new one "
        "writes. So this upgrade has a short stop: every version 1 node stops, then version 2 "
        "starts. It is not a rolling upgrade."
    )
    report.doing(
        f"{COUNT} new chargebacks: some cases will wait for their merchant during the upgrade."
    )
    asked = clients.open(100, COUNT)
    steps = clients.wait_steps(asked, at_rest, "every dispute to end or to ask its merchant", 60)
    waiting = [i for i, s in steps.items() if s == ASKED]
    if not waiting:
        raise EvidenceError("no dispute asked its merchant: nothing to show")
    ids = sorted(world.disputes() | set(clients.fed))
    clients.wait_steps(ids, at_rest, "every dispute so far to end or to ask its merchant", 90)
    report.doing(f"Each of the {len(ids)} disputes is asked for its report by version 1.")
    before = clients.reports(ids)
    listed = clients.steps(ids)

    looking = clients.ids(101, LOOKING)
    # A node that takes over from one that stops first makes the lookup again: held again.
    for _ in range(2 * len(NODES)):
        for route in HELD:
            world.hold(route, looking)
    clients.open(101, len(looking))

    def held() -> Look[int]:
        calls = sum(len(world.holding(route, looking)) for route in HELD)
        return Look(calls == len(HELD) * len(looking), calls)

    def score_known() -> Look[int]:
        count = sum(scored(records) is not None for records in read(stack, looking).values())
        return Look(count == len(looking), count)

    try:
        wait_until(held, "two held lookups of each new dispute", 20, LEDGER, 0.2)
        wait_until(score_known, "the fraud score in each new journal", 20, JOURNAL, 0.2)
    except NotSeen as missed:
        raise NotLanded(missed.what, missed.seen, missed.source, missed.timeout) from None
    report.doing(
        f"{len(looking)} more. Their fraud score arrives, their order and shipment lookups get no "
        "answer. Now all three nodes are stopped."
    )
    started = time.monotonic()
    each(NODES, stack.stop)
    down = not any(stack.running(node) for node in NODES)
    halfway = clients.steps(looking)
    world.release()
    # PostgreSQL keeps one snapshot per dispute, which version 2 will replace. Kafka's topic keeps
    # the old ones, and reading it takes long: that is done at the end, not during the stop.
    covered = stack.snapshots_until("dispute", 1) if stack.backend == "postgres" else {}
    report.doing(f"{len(NODES)} nodes of version 2 are started, on the same disks.")
    for node in NODES:
        stack.start(node, "v2")
    trouble = ""
    try:
        stack.wait_ready()
    except EvidenceError as error:
        # What the nodes say about it is in the check.
        trouble = str(error).splitlines()[0][:300]
    seconds = time.monotonic() - started
    versions, refusals = serving(stack)
    running = {node: stack.version(node) for node in NODES}
    recovered = [line for node in NODES for line in stack.recoveries(node).values()]
    snapshots = sum(int(x["from_snapshots"]) for x in recovered if x["agent_type"] == "dispute")
    replayed = sum(int(x["replayed"]) for x in recovered if x["agent_type"] == "dispute")
    good = (
        not trouble and not refusals and set(versions.values()) == {"v2"} == set(running.values())
    )
    report.check(
        "version 2 runs on every node, and read what version 1 had written",
        source=f"the nodes' own logs, and {OWNERS}",
        expected="state version 2 on the three nodes, every partition owned, old snapshots and "
        "journal records read, nothing refused",
        seen=f"{versions}, {snapshots} snapshots and {replayed} journal records read"
        + (f"; refused: {refusals}" if refusals else "")
        + (f"; {trouble}" if trouble else ""),
        passed=good and snapshots > 0 and replayed > 0,
        exercised=down,
    )
    if not good:
        raise EvidenceError("the nodes do not serve the new version: the upgrade failed")
    report.note(f"From the first stop until version 2 served every partition: {seconds:.1f} s.")

    across = clients.steps(waiting)
    still = [i for i in waiting if across[i] == ASKED]
    report.doing("Each dispute is asked for its report again, now by version 2.")
    after = clients.reports(ids)
    now = clients.steps(ids)
    cut = [i for i in ids if now[i][: len(listed[i])] != listed[i]]
    # A case whose deadline passed meanwhile has moved on: the next check follows it.
    settled = [i for i in ids if now[i] == listed[i]]
    differ = [i for i in settled if not upgraded(before[i], after[i])]
    report.check(
        "no dispute was lost or reset",
        source=f"{LISTING}; and the app's own reports, before and after",
        expected=f"{len(ids)} listings that go on from before; {len(settled)} reports equal but "
        "for the new field risk_band, which fits the fraud score",
        seen=f"{len(ids) - len(cut)} listings, {len(settled) - len(differ)} reports"
        + (f"; not so: {cut + differ}" if cut + differ else ""),
        passed=not cut and not differ,
        exercised=down and bool(still),
    )

    replied = clients.reply(still, min(REPLIES, len(still)), "fight")
    report.doing(
        f"{len(replied)} merchants reply now; the other {len(still) - len(replied)} stay silent. "
        "The interrupted lookups are made again."
    )
    unfinished = None
    try:
        clients.wait_steps([*waiting, *looking], ended, "the cases under way to end", 90)
    except NotSeen as missed:
        unfinished = missed
    ends = clients.steps([*waiting, *looking])
    expected = {i: {(*ASKED, "expired")} for i in waiting}
    expected |= {i: {(*ASKED, "merchant_replied", *FOUGHT)} for i in replied}
    expected |= {i: CLOSED_PATHS for i in looking}
    astray = {i: " ".join(ends[i]) for i, ways in expected.items() if ends[i] not in ways}
    lookups = world.calls(*HELD, disputes=looking)
    cut_off = {c.call_id for c in lookups if c.outcome == "abandoned"}
    repeated = {c.call_id for c in lookups if c.outcome == "performed"}
    wrong = doubled_or_missing(world, clients.steps(ids + looking))
    lost = cut_off - repeated
    report.check(
        "the cases under way went on where they were, under version 2",
        source=f"{LISTING}, and {LEDGER}",
        expected=f"{len(replied)} decided on their reply, {len(waiting) - len(replied)} expired "
        f"once, {len(looking)} ended after the same lookups, by call id, were made again; one "
        "submission per fought dispute",
        seen=f"{len(expected) - len(astray)} of {len(expected)} as expected; {len(cut_off)} "
        f"lookups cut off by the stop, {len(cut_off & repeated)} made again"
        + (f"; astray: {astray}" if astray else "")
        + (f"; submissions: {wrong}" if wrong else ""),
        passed=not astray and not wrong and not lost,
        exercised=down
        and bool(replied)
        and len(cut_off) == len(HELD) * len(looking)
        and all(s == ("opened",) for s in halfway.values()),
    )
    if unfinished:
        raise unfinished

    covered = covered or stack.snapshots_until("dispute", 1)
    scores = {i: scored(records) for i, records in read(stack, looking).items()}
    # Records a snapshot covers are not read again: only one after it shows the new code reads it.
    beyond = [i for i, s in scores.items() if s and i in covered and s[0] >= covered[i]]
    reports = clients.reports(looking)
    bands = {i: (reports[i].get("risk_band"), band(s[1]) if s else None) for i, s in scores.items()}
    wrong_band = {i: f"{got}, not {due}" for i, (got, due) in bands.items() if got != due}
    report.check(
        "version 2 read the events version 1 wrote after its last snapshot",
        source=f"the {stack.backend} snapshot records, read with the backend's own tools; "
        f"{JOURNAL}; the app's own reports",
        expected=f"{len(looking)} cases whose fraud score came after the last snapshot of version "
        "1, each with the risk_band that fits the score in the journal",
        seen=f"{len(beyond)} such cases, {len(looking) - len(wrong_band)} with the right risk_band"
        + (f"; not so: {wrong_band}" if wrong_band else ""),
        passed=not wrong_band,
        exercised=down and len(beyond) == len(looking),
    )
