"""Checks: what the demo claims, what the evidence showed, and what the run is worth.

A check passes only against evidence, and counts only if the situation it is about did come about,
such as a fault that landed where it was aimed (``exercised``). The run's exit code is 0 only if every planned act finished with at least one
check, and every check passed and was exercised.
"""

import math
import os
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Generic, NamedTuple, TypeVar

import httpx
import truso

from demo.narrate import Narrator

T = TypeVar("T")


class EvidenceError(RuntimeError):
    """Something the demo needed to do or read did not work."""


class NotSeen(EvidenceError):
    """A wait that ended without seeing what it waited for."""

    def __init__(self, what: str, seen: object, source: str, timeout: float) -> None:
        super().__init__(f"waited {timeout:.0f} s for: {what}; last seen: {seen}; source: {source}")
        self.what = what
        self.seen = seen
        self.source = source
        self.timeout = timeout


class NotLanded(NotSeen):
    """The situation an act needs did not come about, so the act shows nothing: a fault did not land
    where it was aimed, or the model was too slow."""


def time_factor() -> float:
    """``DEMO_TIME_FACTOR`` (default 1): what every deadline of the driver is multiplied by."""
    text = os.environ.get("DEMO_TIME_FACTOR") or "1"
    try:
        factor = float(text)
    except ValueError:
        factor = math.nan
    if not (math.isfinite(factor) and factor > 0):
        raise ValueError(f"DEMO_TIME_FACTOR must be a number above 0, not {text!r}")
    return factor


def scaled(seconds: float) -> float:
    """``seconds`` times the time factor."""
    return seconds * time_factor()


#: The shortest wait for something the model has a part in, before the time factor.
MODEL_WAIT = 60
#: What such a wait must leave beside one LLM call: for the lookups before it.
BESIDE_MODEL = 20


def patient() -> None:
    """Fails unless the driver waits longer than the nodes let an LLM call take. Else a slow model
    would look like a lost case."""
    limit = float(os.environ.get("DEMO_LLM_TIMEOUT_S") or 20)
    if limit + BESIDE_MODEL > scaled(MODEL_WAIT):
        raise ValueError(
            f"DEMO_LLM_TIMEOUT_S={limit:g} needs a DEMO_TIME_FACTOR of at least "
            f"{(limit + BESIDE_MODEL) / MODEL_WAIT:.1f}, not {time_factor():g}"
        )


class Look(NamedTuple, Generic[T]):
    """One look at the evidence: whether it is what was waited for, and what it showed."""

    done: bool
    seen: T


def wait_until(
    predicate: Callable[[], Look[T]],
    what: str,
    timeout: float,
    source: str,
    interval: float = 0.5,
) -> T:
    """Looks until ``predicate`` is done and returns what it saw then. Raises :class:`NotSeen`
    after ``timeout`` seconds (scaled by the time factor). Evidence that cannot be read counts as
    not there yet."""
    limit = scaled(timeout)
    deadline = time.monotonic() + limit
    while True:
        try:
            look = predicate()
            if look.done:
                return look.seen
            seen: object = look.seen
        except (EvidenceError, truso.TrusoError, httpx.HTTPError) as error:
            seen = f"{type(error).__name__}: {error}"
        if time.monotonic() >= deadline:
            raise NotSeen(what, seen, source, limit)
        time.sleep(interval)


@dataclass(frozen=True)
class Check:
    """One claim held against its evidence."""

    act: int
    claim: str
    #: Where the evidence came from.
    source: str
    expected: str
    seen: str
    passed: bool
    #: Whether the situation the claim is about did occur.
    exercised: bool

    @property
    def ok(self) -> bool:
        """Whether the check counts in the run's favour."""
        return self.passed and self.exercised

    @property
    def result(self) -> str:
        """``PASS``, ``FAIL`` or ``NOT EXERCISED``."""
        if not self.passed:
            return "FAIL"
        return "PASS" if self.exercised else "NOT EXERCISED"


@dataclass
class Report:
    """The checks of a run, printed as they are made."""

    narrator: Narrator
    #: The acts the run must finish.
    planned: Sequence[int]
    checks: list[Check] = field(default_factory=list)
    finished: list[int] = field(default_factory=list)
    act: int = 0

    def begin(self, act: int, title: str, problem: str) -> None:
        """Opens an act; its checks follow."""
        self.act = act
        self.narrator.act(act, title, problem)

    def doing(self, text: str) -> None:
        """Says what is being done."""
        self.narrator.doing(text)

    def note(self, text: str) -> None:
        """Says something that is not a check: a measurement or a limit."""
        self.narrator.note(text)

    def lines(self, lines: Sequence[str]) -> None:
        """Shows lines as they are."""
        self.narrator.lines(lines)

    def printed(self) -> str:
        """Everything the run has printed so far."""
        return "\n".join(self.narrator.printed)

    def check(
        self,
        claim: str,
        *,
        source: str,
        expected: object,
        seen: object,
        passed: bool,
        exercised: bool = True,
    ) -> bool:
        """Records and prints a check of the current act; returns whether it counts."""
        check = Check(self.act, claim, source, str(expected), str(seen), passed, exercised)
        self.checks.append(check)
        self.narrator.check(check.result, claim, check.expected, check.seen, source)
        return check.ok

    def finish(self) -> None:
        """Closes the act. One that did not get here fails the run."""
        self.finished.append(self.act)

    def abort(self, error: BaseException) -> None:
        """Records that the act could not go on: as a failed check, or as one not exercised if
        the situation it needs did not come about. Either fails the run."""
        if isinstance(error, NotSeen):
            missed = isinstance(error, NotLanded)
            self.check(
                "the situation the act needs came about" if missed else "the act ran to its end",
                source=error.source,
                expected=f"{error.what}, within {error.timeout:.0f} s",
                seen=error.seen,
                # A miss contradicts no claim; it leaves them unchecked.
                passed=missed,
                exercised=not missed,
            )
        else:
            self.check(
                "the act ran to its end",
                source="the driver",
                expected="no error",
                seen=f"{type(error).__name__}: {error}",
                passed=False,
            )

    def missing(self) -> list[int]:
        """The planned acts that did not finish, or finished without a check."""
        checked = {check.act for check in self.checks}
        return [act for act in self.planned if act not in self.finished or act not in checked]

    def exit_code(self) -> int:
        """0 only if every planned act finished and every check passed and was exercised."""
        good = bool(self.planned) and not self.missing() and all(check.ok for check in self.checks)
        return 0 if good else 1

    def table(self, heading: str) -> None:
        """Prints every check, and what is missing."""
        rows = [(str(c.act), c.result, c.claim, c.source) for c in self.checks]
        self.narrator.table(heading, rows)
        failed = sum(not check.ok for check in self.checks)
        for act in self.missing():
            self.narrator.note(f"act {act} did not finish")
        verdict = "every check passed" if self.exit_code() == 0 else f"{failed} did not pass"
        self.narrator.note(f"{len(self.checks)} checks; {verdict}")
