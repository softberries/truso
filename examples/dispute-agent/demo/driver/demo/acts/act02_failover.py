"""Act 2: a node dies in the middle of a call."""

import time

from demo.checks import Look, NotSeen, Report
from demo.clients import GATHERED, LISTING, Clients
from demo.faults import OWNERS, aim, must_land, wait_owners
from demo.stack import TYPES, Stack
from demo.world import LEDGER, World

TITLE = "a node dies in the middle of a call"
PROBLEM = (
    "a process is killed while it waits for a slow service. The work it had in memory is gone, "
    "and nobody knows which cases were half done."
)
COUNT = 10
DISPUTES = COUNT


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Holds the carrier's answers and kills the node that waits for the most of them."""
    ids = clients.ids(20, COUNT)
    report.doing(f"{COUNT} new chargebacks. The carrier's shipment lookup does not answer.")
    target = aim(stack, world, clients, "shipment", 20, COUNT)
    before = {agent_type: stack.owners(agent_type) for agent_type in TYPES}
    waiting = {call.seq for call in world.holding("shipment", target.disputes)}
    report.doing(
        f"{target.node} waits for {len(waiting)} of the answers. kill -9 {target.node}; then the "
        "carrier answers whoever is still there."
    )
    killed = time.monotonic()
    stack.kill(target.node)

    def hung_up() -> Look[int]:
        calls = world.calls("shipment", disputes=target.disputes)
        gone = {c.seq for c in calls if c.seq in waiting and c.outcome == "abandoned"}
        return Look(gone == waiting, len(gone))

    landed = bool(waiting)
    try:
        must_land(hung_up, "the killed node's calls to be cut off", 5)
    finally:
        world.release()
    unfinished = None
    try:
        seconds = wait_owners(stack, target.survivors, killed)
        report.note(
            f"Takeover: {seconds:.1f} s after the kill the other two nodes owned every partition "
            "(liveness timeout 6 s)."
        )
        after = {agent_type: stack.owners(agent_type) for agent_type in TYPES}
    except NotSeen as missed:
        # The check below says how many moved; then the act ends here. A last look that failed
        # saw no owners, only its error.
        unfinished = missed
        after = missed.seen if isinstance(missed.seen, dict) else {t: {} for t in TYPES}
    moved = [
        (agent_type, partition)
        for agent_type in TYPES
        for partition, owner in before[agent_type].items()
        if owner == target.node and after[agent_type].get(partition) in target.survivors
    ]
    lost = sum(owner == target.node for owned in before.values() for owner in owned.values())
    report.check(
        "the dead node's partitions moved to the nodes that are left",
        source=OWNERS,
        expected=f"{lost} partitions of {target.node}, now owned by {' or '.join(target.survivors)}",
        seen=f"{len(moved)} moved",
        passed=len(moved) == lost,
        exercised=landed and lost > 0,
    )
    if unfinished:
        raise unfinished
    steps = clients.wait_steps(
        ids, lambda s: "evidence_gathered" in s, "every dispute to complete its evidence", 60
    )
    good = [i for i in ids if steps[i][:2] == GATHERED and steps[i].count("evidence_gathered") == 1]
    report.check(
        "every dispute completed its evidence, once",
        source=LISTING,
        expected=f"{COUNT} disputes with one 'evidence_gathered'",
        seen=f"{len(good)} of {COUNT}",
        passed=len(good) == COUNT,
        exercised=landed,
    )
    calls = world.calls("shipment", disputes=target.disputes)
    lost_ids = {c.call_id for c in calls if c.seq in waiting}
    again = {c.call_id for c in calls if c.seq not in waiting and c.outcome == "performed"}
    report.check(
        "the lookups that died with the node were made again by the new owner",
        source=LEDGER,
        expected=f"{len(waiting)} calls cut off, each made again under the same call id",
        seen=f"{len(waiting)} cut off, {len(lost_ids & again)} made again",
        passed=lost_ids <= again,
        exercised=landed,
    )
    report.doing(f"{target.node} is started again and takes its share back.")
    stack.start(target.node)
    stack.wait_ready()
