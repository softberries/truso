"""The acts, by number. Each module has ``TITLE``, ``PROBLEM`` and
``run(stack, world, clients, report)``."""

from collections.abc import Callable
from types import ModuleType

from demo.acts import (
    act01_duplicates,
    act02_failover,
    act03_zombie,
    act04_once,
    act05_waits,
    act06_replay,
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
}
