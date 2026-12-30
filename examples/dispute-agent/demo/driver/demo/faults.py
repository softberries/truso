"""Aiming a fault: find the node that has a held call under way, and see it lose its partitions."""

import time
from collections.abc import Callable, Collection
from dataclasses import dataclass

from demo.checks import EvidenceError, Look, NotLanded, NotSeen, wait_until
from demo.clients import Clients
from demo.stack import NODES, PARTITIONS, TYPES, Stack
from demo.world import LEDGER, Call, World

#: How the checks name this evidence.
OWNERS = "truso owners, read from the backend by the CLI"


#: How long the owners must stay the same to count as settled: longer than the heartbeats by which
#: a node that came back is given its share, several partitions one after the other.
STEADY = 4


@dataclass(frozen=True)
class Target:
    """The node to hit, and the calls it is waiting on."""

    node: str
    #: The other nodes.
    survivors: tuple[str, ...]
    #: The partitions of ``dispute`` it owned.
    partitions: tuple[int, ...]
    #: The held calls of its disputes, their caller connected.
    calls: tuple[Call, ...]

    @property
    def disputes(self) -> list[str]:
        """The disputes whose call is held."""
        return sorted({call.dispute for call in self.calls})


def must_land(predicate: Callable[[], Look[int]], what: str, timeout: float) -> int:
    """``wait_until`` on the ledger, for the fault itself."""
    try:
        return wait_until(predicate, what, timeout, LEDGER, 0.1)
    except NotSeen as missed:
        raise NotLanded(missed.what, missed.seen, missed.source, missed.timeout) from None


def wait_settled(stack: Stack) -> dict[int, str]:
    """Waits until the owners of ``dispute`` have not changed for ``STEADY`` seconds; returns
    them. A partition that is still on its way would take the calls off the node aimed at."""
    owners: dict[int, str] = {}
    since = time.monotonic()

    def look() -> Look[dict[int, str]]:
        nonlocal owners, since
        try:
            now = stack.owners("dispute")
        except EvidenceError:
            # Nobody saw what they were in this time: the count starts again.
            owners = {}
            raise
        if now != owners:
            owners, since = now, time.monotonic()
        settled = len(now) == PARTITIONS and time.monotonic() - since >= STEADY
        return Look(settled, now)

    return wait_until(look, f"owners that stay the same for {STEADY} s", 60, OWNERS)


def aim(
    stack: Stack,
    world: World,
    clients: Clients,
    route: str,
    batch: int,
    count: int,
    at: str = "before",
) -> Target:
    """Has ``world`` hold the ``route`` call of each of ``count`` new chargebacks, feeds them, and
    returns the node that waits for the most of them. A held call lasts only as long as the tool's
    timeout of 10 s, so this waits for all of them, but at most 3 s after the first."""
    ids = clients.ids(batch, count)
    # Before the calls start, as reading it takes some of that time.
    owners = wait_settled(stack)
    world.hold(route, ids, at)
    clients.open(batch, count)
    first: list[float] = []

    def look() -> Look[int]:
        held = len(world.holding(route, ids))
        if held and not first:
            first.append(time.monotonic())
        return Look(held == count or bool(first) and time.monotonic() - first[0] > 3, held)

    must_land(look, f"a held /{route} call", 60)
    partitions = clients.partitions(ids)
    by_node: dict[str, list[Call]] = {node: [] for node in NODES}
    for call in world.holding(route, ids):
        by_node[owners[partitions[call.dispute]]].append(call)
    node = max(NODES, key=lambda name: len(by_node[name]))
    return Target(
        node=node,
        survivors=tuple(name for name in NODES if name != node),
        partitions=tuple(p for p, owner in sorted(owners.items()) if owner == node),
        calls=tuple(by_node[node]),
    )


def wait_moved(stack: Stack, target: Target, since: float) -> float:
    """Waits until the other nodes own the disputes' partitions that ``target`` had; returns the
    seconds from ``since``."""

    def look() -> Look[dict[int, str]]:
        owners = stack.owners("dispute")
        return Look(all(owners.get(p) in target.survivors for p in target.partitions), owners)

    what = f"{target.node}'s partitions to be owned by {' or '.join(target.survivors)}"
    wait_until(look, what, 60, OWNERS, 0.1)
    return time.monotonic() - since


def wait_owners(stack: Stack, nodes: Collection[str], since: float) -> float:
    """Waits until ``nodes`` alone own every partition of both types; returns the seconds from
    ``since``, a ``time.monotonic()``."""

    def look() -> Look[dict[str, dict[int, str]]]:
        owners = {agent_type: stack.owners(agent_type) for agent_type in TYPES}
        done = all(
            len(owned) == PARTITIONS and set(owned.values()) <= set(nodes)
            for owned in owners.values()
        )
        return Look(done, owners)

    wait_until(look, f"every partition owned by {' or '.join(nodes)}", 60, OWNERS, 0.2)
    return time.monotonic() - since
