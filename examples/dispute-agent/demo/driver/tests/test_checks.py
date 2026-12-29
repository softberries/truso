"""Tests of the checks, without Docker. From ``driver/``:

uv run --no-project --with ../../../../sdks/python python -m unittest discover tests
"""

import contextlib
import io
import json
import os
import sys
import time
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import ClassVar
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from demo.acts.act01_duplicates import one_opening
from demo.acts.act04_once import doubled_or_missing, history, sent_blind
from demo.acts.act05_waits import closings, messages, on_time
from demo.checks import EvidenceError, Look, NotLanded, NotSeen, Report, scaled, wait_until
from demo.clients import CLOSED_PATHS, at_rest, ended, steps_of
from demo.faults import Target
from demo.journal import Record, ignored, llm_calls, problems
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
        self.assertEqual(made.checks[0].result, "NOT EXERCISED")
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


def record(
    seq: int,
    kind: str,
    call: str | None = None,
    payload: object = None,
    time: datetime | None = None,
    **fields: str,
) -> Record:
    body = None if payload is None else json.dumps(payload)
    return Record(seq, kind, call, time or datetime.now(UTC), body, **fields)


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

    def test_a_repeated_llm_call_shows_whatever_became_of_it(self) -> None:
        whole = [record(1, "LlmIntent", "a:1"), record(2, "LlmResult", "a:1")]
        before = llm_calls([whole])
        self.assertEqual(before, {"LlmIntent": 1, "LlmResult": 1})
        tool = record(3, "DuplicateResultIgnored", "a:2")
        self.assertEqual(llm_calls([[*whole, tool]]), before)
        for kind in ("DuplicateResultIgnored", "LlmFailed", "LlmIntent"):
            self.assertNotEqual(llm_calls([[*whole, record(3, kind, "a:1")]]), before)


class Openings(unittest.TestCase):
    taken = record(1, "InputReceived", payload={"Open": {}})
    repeat = record(2, "InputRejected", reason="duplicate_command")

    def test_the_runtime_stopped_the_repeat(self) -> None:
        self.assertTrue(one_opening([self.taken, self.repeat]))

    def test_the_app_refused_it_or_took_it_or_it_never_came(self) -> None:
        self.assertFalse(one_opening([self.taken, record(2, "InputRejected", reason="rejected")]))
        self.assertFalse(one_opening([self.taken, self.taken, self.repeat]))
        self.assertFalse(one_opening([self.taken]))


class Messages(unittest.TestCase):
    def test_taken_and_refused(self) -> None:
        journal = [
            record(1, "InputReceived", payload="DisputeOpened", peer="d"),
            record(2, "InputReceived", payload={"DisputeClosed": {"outcome": "Won"}}, peer="d"),
            record(3, "InputRejected", peer="d", reason="duplicate_command"),
            record(4, "InputReceived", payload={"timer": "digest"}),
        ]
        taken = {("d", "DisputeOpened"): 1, ("d", "DisputeClosed"): 1}
        self.assertEqual(messages({"m": journal}), (taken, []))
        journal.append(record(5, "InputRejected", peer="d", reason="rejected"))
        self.assertEqual(messages({"m": journal}), (taken, ["d: rejected"]))


class Waits(unittest.TestCase):
    due = datetime(2026, 1, 1, tzinfo=UTC)

    def journal(self, how: str, late_by: float) -> list[Record]:
        opened = {"wait": "d:w1", "due": self.due.timestamp() * 1000}
        closed = self.due + timedelta(seconds=late_by)
        return [
            record(1, "WaitOpened", payload=opened, time=self.due - timedelta(seconds=60)),
            record(2, "WaitClosed", payload={"wait": "d:w1", "how": how}, time=closed),
        ]

    def test_closings(self) -> None:
        self.assertEqual(closings(self.journal("timed_out", 1)), ["timed_out"])
        self.assertEqual(closings(self.journal("timed_out", 1)[:1]), [])

    def test_on_time(self) -> None:
        self.assertTrue(on_time(self.journal("timed_out", 0)))
        self.assertFalse(on_time(self.journal("timed_out", -0.001)))


class Submissions(unittest.TestCase):
    def network(self, *calls: tuple[str, str, bool, str]) -> list[Call]:
        return [
            Call(n, route, dispute, f"{dispute}:1", performed, False, outcome, None)
            for n, (route, dispute, performed, outcome) in enumerate(calls)
        ]

    def test_doubled_or_missing(self) -> None:
        world = mock.Mock()
        world.calls.return_value = self.network(
            ("submit", "once", True, "performed"),
            ("submit", "once", False, "repeat"),
            ("submit", "twice", True, "performed"),
            ("submit", "twice", True, "performed"),
            ("submit", "accepted", True, "performed"),
            ("submit", "unheard", True, "performed"),
        )
        fought = ("opened", "decided:fight", "submitted")
        steps = {i: fought for i in ("once", "twice", "never")}
        steps["accepted"] = ("opened", "decided:accept")
        steps["quiet"] = ("opened", "decided:accept")
        self.assertEqual(
            doubled_or_missing(world, steps),
            {"twice": 2, "never": 0, "accepted": 1, "unheard": 1},
        )

    def test_history(self) -> None:
        calls = self.network(
            ("submit", "a", False, "expired"),
            ("submit", "b", True, "abandoned"),
            ("status", "a", True, "not_done"),
            ("submit", "a", True, "performed"),
            ("status", "b", True, "done"),
        )
        target = Target("node-1", ("node-2", "node-3"), (0,), tuple(calls[:2]))
        self.assertEqual(
            history(calls, target), [("submit", "not_done", "submit"), ("submit", "done")]
        )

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

    def test_the_ways_to_an_end(self) -> None:
        start = ("opened", "evidence_gathered")
        for path in CLOSED_PATHS:
            self.assertTrue(ended(path) and path[:2] == start, path)
        for path in (
            (*start, "needs_merchant"),
            (*start, "decided:fight"),
            (*start, "submitted"),
            (*start, "evidence_gathered", "decided:accept"),
            (*start, "needs_merchant", "decided:accept"),
            ("opened", "decided:accept"),
        ):
            self.assertNotIn(path, CLOSED_PATHS)
        self.assertTrue(at_rest((*start, "needs_merchant")))
        self.assertFalse(ended((*start, "needs_merchant")))

    def test_a_person_is_an_end_only_for_want_of_an_assessment(self) -> None:
        def path(reason: str) -> tuple[str, ...]:
            last = {"type": "needs_human", "reason": reason}
            return steps_of([{"type": "opened"}, {"type": "evidence_gathered"}, last])

        self.assertIn(path("assessment_unusable"), CLOSED_PATHS)
        self.assertIn(path("assessment_failed"), CLOSED_PATHS)
        self.assertNotIn(path("evidence_unavailable"), CLOSED_PATHS)
        self.assertTrue(ended(path("evidence_unavailable")))


if __name__ == "__main__":
    unittest.main()
