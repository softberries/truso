"""The acts, by number. Each module has ``TITLE``, ``PROBLEM`` and
``run(stack, world, clients, report)``; all but act 1 have ``DISPUTES``, how many chargebacks the
act sends (act 1 sends ``Clients.size``)."""

from collections.abc import Callable
from types import ModuleType

from demo.acts import (
    act01_duplicates,
    act02_failover,
    act03_zombie,
    act04_once,
    act05_waits,
    act06_replay,
    act07_timeline,
    act08_memory,
    act09_context,
    act10_upgrade,
    act11_erasure,
    act12_tokens,
)
from demo.checks import Report
from demo.clients import Clients
from demo.stack import Stack
from demo.world import World

Run = Callable[[Stack, World, Clients, Report], None]

ACTS: dict[int, ModuleType] = {
    1: act01_duplicates,
    2: act02_failover,
    3: act03_zombie,
    4: act04_once,
    5: act05_waits,
    6: act06_replay,
    7: act07_timeline,
    8: act08_memory,
    9: act09_context,
    10: act10_upgrade,
    11: act11_erasure,
    12: act12_tokens,
}
