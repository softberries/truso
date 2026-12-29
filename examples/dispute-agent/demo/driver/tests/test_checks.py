"""Tests of the checks, without Docker. From ``driver/``:

uv run --no-project --with ../../../../sdks/python python -m unittest discover tests
"""

import contextlib
import io
import os
import sys
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from typing import ClassVar
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from demo.acts.act04_once import sent_blind
from demo.checks import EvidenceError, Look, NotLanded, NotSeen, Report, scaled, wait_until
from demo.clients import steps_of
from demo.journal import Record, ignored, problems
from demo.narrate import Narrator
from demo.world import Call


def report(*planned: int) -> Report:
    return Report(Narrator(auto=True), planned)


def add(to: Report, passed: bool = True, exercised: bool = True) -> None:
    to.check("claim", source="s", expected=1, seen=1, passed=passed, exercised=exercised)


class Quiet(unittest.TestCase):
    """Swallows what the narrator prints; ``self.printed`` has it."""

    def setUp(self) -> None:
        self.printed = io.StringIO()
        out = contextlib.redirect_stdout(self.printed)
        out.__enter__()
        self.addCleanup(out.__exit__, None, None, None)


class ExitCode(Quiet):
    def finished(self, *checks: tuple[bool, bool]) -> int:
        made = report(1)
        made.begin(1, "t", "p")
        for passed, exercised in checks:
            add(made, passed, exercised)
        made.finish()
        return made.exit_code()

    def test_every_check_passed_and_exercised(self) -> None:
        self.assertEqual(self.finished((True, True), (True, True)), 0)

    def test_one_failed(self) -> None:
        self.assertEqual(self.finished((True, True), (False, True)), 1)

    def test_one_not_exercised(self) -> None:
        self.assertEqual(self.finished((True, True), (True, False)), 1)

    def test_an_act_without_checks(self) -> None:
        self.assertEqual(self.finished(), 1)

    def test_nothing_planned(self) -> None:
        self.assertEqual(report().exit_code(), 1)

    def test_an_act_that_did_not_finish(self) -> None:
        made = report(1, 2)
        made.begin(1, "t", "p")
        add(made)
        made.finish()
        made.begin(2, "t", "p")
        add(made)
        self.assertEqual((made.exit_code(), made.missing()), (1, [2]))

    def test_an_aborted_act_names_itself_and_the_evidence(self) -> None:
        made = report(3)
        made.begin(3, "t", "p")
        made.abort(NotSeen("a late result", "none", "the journal", 20))
        check = made.checks[0]
        self.assertEqual((check.act, check.result, made.exit_code()), (3, "FAIL", 1))
        self.assertEqual(check.expected, "a late result, within 20 s")
        self.assertEqual((check.seen, check.source), ("none", "the journal"))

    def test_a_fault_that_missed_is_not_exercised(self) -> None:
        made = report(2)
        made.begin(2, "t", "p")
        made.abort(NotLanded("a held call", 0, "the ledger", 60))
        self.assertFalse(made.checks[0].exercised)
        self.assertEqual(made.exit_code(), 1)

    def test_the_table_says_what_is_missing(self) -> None:
        made = report(1)
        made.table("heading")
        self.assertIn("act 1 did not finish", self.printed.getvalue())


class Waiting(unittest.TestCase):
    environment: ClassVar = {"DEMO_TIME_FACTOR": "0.1"}

    def setUp(self) -> None:
        patch = mock.patch.dict(os.environ, self.environment)
        patch.start()
        self.addCleanup(patch.stop)

    def test_returns_what_was_seen(self) -> None:
        looks = iter([Look(False, 1), Look(True, 2)])
        self.assertEqual(wait_until(lambda: next(looks), "two", 5, "s", 0.01), 2)

    def test_times_out_scaled_with_what_was_expected_seen_and_where(self) -> None:
        started = time.monotonic()
        with self.assertRaises(NotSeen) as raised:
            wait_until(lambda: Look(False, "3 of 5"), "five disputes", 2, "the listing", 0.01)
        self.assertLess(time.monotonic() - started, 1)
        for part in ("five disputes", "3 of 5", "the listing", "waited 0 s"):
            self.assertIn(part, str(raised.exception))

    def test_unreadable_evidence_is_not_there_yet(self) -> None:
        def look() -> Look[None]:
            raise EvidenceError("no such container")

        with self.assertRaisesRegex(NotSeen, "no such container"):
            wait_until(look, "w", 0.2, "s", 0.01)

    def test_a_mistake_in_a_predicate_is_not_waited_out(self) -> None:
        def look() -> Look[None]:
            raise KeyError("typo")

        with self.assertRaises(KeyError):
            wait_until(look, "w", 60, "s")

    def test_factor(self) -> None:
        self.assertAlmostEqual(scaled(30), 3)
        for bad in ("0", "-1", "nan", "inf", "fast"):
            with mock.patch.dict(os.environ, {"DEMO_TIME_FACTOR": bad}):
                self.assertRaises(ValueError, scaled, 1)


def record(seq: int, kind: str, call: str | None = None) -> Record:
    return Record(seq, kind, call, datetime.now(UTC), None)


class Journals(unittest.TestCase):
    def test_a_whole_journal(self) -> None:
        records = [
            record(1, "ToolIntent", "a:1"),
            record(2, "ToolResult", "a:1"),
            record(3, "DuplicateResultIgnored", "a:1"),
        ]
        self.assertEqual((problems(records), ignored(records)), ([], ["a:1"]))

    def test_gap_doubled_and_missing(self) -> None:
        self.assertEqual(len(problems([record(1, "Event"), record(3, "Event")])), 1)
        self.assertEqual(len(problems([record(1, "Event"), record(1, "Event")])), 1)
        self.assertEqual(len(problems([record(1, "ToolIntent", "a:1")])), 1)
        twice = [record(1, "ToolIntent", "a:1")]
        twice += [record(n, "ToolResult", "a:1") for n in (2, 3)]
        self.assertEqual(len(problems(twice)), 1)
        self.assertEqual(problems([]), ["the journal is empty"])


class Submissions(unittest.TestCase):
    def blind(self, *routes: str) -> list[str]:
        calls = [
            Call(n, route, "d", "d:1", True, False, "performed", None)
            for n, route in enumerate(routes)
        ]
        return sent_blind(calls)

    def test_sent_again_only_after_asking(self) -> None:
        self.assertEqual(self.blind("submit", "status", "submit"), [])
        self.assertEqual(self.blind("submit", "submit", "status"), ["d:1"])
        self.assertEqual(self.blind("submit", "status", "submit", "submit"), ["d:1"])


class Steps(unittest.TestCase):
    def test_untyped_and_answers_are_not_steps(self) -> None:
        outputs = [
            {"type": "opened"},
            {"wait": "d:w1", "request": {}},
            {"type": "report"},
            {"type": "decided", "decision": "fight"},
        ]
        self.assertEqual(steps_of(outputs), ("opened", "decided:fight"))


if __name__ == "__main__":
    unittest.main()
