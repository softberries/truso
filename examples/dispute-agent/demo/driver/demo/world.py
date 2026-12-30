"""``world``, the stand-in for everything outside Truso, as the acts use it.

Its ledger is the demo's independent witness: it lists every request that arrived, whoever sent it.
"""

from collections import Counter
from collections.abc import Collection
from dataclasses import dataclass
from typing import Any

from demo.stack import Stack

#: How the checks name this evidence.
LEDGER = "world's ledger of the requests it received"
#: How a dispute ends whose assessment came too late, or was no assessment.
TOO_LATE = "needs_human:assessment_failed"
UNUSABLE = "needs_human:assessment_unusable"
LOOKUPS = ("order", "shipment", "fraud")


@dataclass(frozen=True)
class Call:
    """One request in the ledger; see ``world.rs`` for the outcomes."""

    seq: int
    route: str
    dispute: str
    call_id: str | None
    performed: bool
    held: bool
    outcome: str
    #: Of a held submission: whether its status was first asked while it could still have been
    #: performed (``early``) or after (``late``).
    status_asked: str | None


class World:
    """The ledger and the holds."""

    def __init__(self, stack: Stack) -> None:
        self._stack = stack

    def calls(self, *routes: str, disputes: Collection[str] | None = None) -> list[Call]:
        """The requests in order of arrival, of ``routes`` (all by default) and ``disputes``."""
        calls = (Call(**call) for call in self._stack.ledger()["calls"])
        return [
            call
            for call in calls
            if (not routes or call.route in routes)
            and (disputes is None or call.dispute in disputes)
        ]

    def holding(self, route: str, disputes: Collection[str]) -> list[Call]:
        """The requests of ``route`` held now, whose caller is still connected."""
        return [c for c in self.calls(route, disputes=disputes) if c.outcome == "holding"]

    def counts(self) -> dict[str, int]:
        """How many requests each route has received."""
        return dict(sorted(Counter(call.route for call in self.calls()).items()))

    def llm(self, dispute: str) -> list[dict[str, Any]]:
        """The LLM requests about ``dispute`` in order of arrival: ``kind`` (``assess``, ``note``
        or ``summary``), ``system`` and ``messages``."""
        return [call for call in self._stack.ledger()["llm"] if call["dispute"] == dispute]

    def unusable(self) -> dict[str, str]:
        """The disputes whose assessment was answered with nothing the app can use, or too late,
        and how it must have ended: only the scripted LLM does so, and only when told to."""
        calls = self._stack.ledger()["llm"]
        return {
            c["dispute"]: TOO_LATE if c["answer"] == "too_late" else UNUSABLE
            for c in calls
            if c["kind"] == "assess" and c["answer"] != "usable"
        }

    def disputes(self) -> set[str]:
        """Every dispute that looked anything up."""
        return {call.dispute for call in self.calls(*LOOKUPS)}

    def hold(self, route: str, disputes: Collection[str], at: str = "before") -> None:
        """Holds the next ``route`` request of each dispute: ``before`` it is performed, or
        ``after``, with only the answer withheld."""
        for dispute in disputes:
            self._stack.control("hold", {"route": route, "dispute": dispute, "at": at})

    def release(self) -> int:
        """Ends every hold; returns how many callers were still there to be answered."""
        return self._stack.control("release")["released"]
