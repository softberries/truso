"""Tests of the checks, without Docker. From ``driver/``:

uv run --no-project --with ../../../../sdks/python python -m unittest discover tests
"""

import contextlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import ClassVar
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from demo.acts import act02_failover
from demo.acts.act01_duplicates import one_opening
from demo.acts.act04_once import doubled_or_missing, filed_once, history, sent_blind
from demo.acts.act05_waits import closings, messages, on_time
from demo.acts.act06_replay import left_to_a_person, model_calls, not_asked_again
from demo.acts.act09_context import (
    Request,
    carries,
    covered,
    intended,
    ordered_outcome,
    received,
    turns,
    views,
)
from demo.acts.act10_upgrade import REFUSAL, VERSION, scored, upgraded
from demo.acts.act11_erasure import dead_letters, found
from demo.acts.act12_tokens import all_read, leaks
from demo.checks import (
    EvidenceError,
    Look,
    NotLanded,
    NotSeen,
    Report,
    patient,
    scaled,
    wait_until,
)
from demo.clients import ASKED, CLOSED_PATHS, Clients, at_rest, ended, steps_of
from demo.faults import PARTITIONS, Target, wait_settled
from demo.journal import Record, ignored, llm_calls, parsed, problems
from demo.narrate import Narrator
from demo.run import mixed, planned, tidy
from demo.stack import MODEL, TYPES, RawRecord, Stack, StackError, snapshot_head
from demo.timeline import FOUGHT_AFTER_ASKING, exported, milestones, out_of_place, told
from demo.world import LEDGER, Call, World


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

    def test_a_situation_that_did_not_come_about_is_not_exercised(self) -> None:
        made = report(2)
        made.begin(2, "t", "p")
        made.abort(NotLanded("a held call", 0, "the ledger", 60))
        self.assertEqual(made.checks[0].result, "NOT EXERCISED")
        # A slow model ends an act this way too, and nobody aimed that.
        self.assertEqual(made.checks[0].claim, "the situation the act needs came about")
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
        self.assertFalse(one_opening([self.taken, record(2, "InputRejected", reason="agent")]))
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
        journal.append(record(5, "InputRejected", peer="d", reason="agent"))
        self.assertEqual(messages({"m": journal}), (taken, ["d: agent"]))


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


class Settled(unittest.TestCase):
    def test_owners_count_only_once_they_stay_the_same(self) -> None:
        before = dict.fromkeys(range(PARTITIONS), "node-1")
        after = {**before, 0: "node-2"}
        stack = mock.Mock(**{"owners.side_effect": [before, before, after, after, after]})
        clock = iter(n * 1.5 for n in range(1000))
        with (
            mock.patch("demo.faults.time.monotonic", side_effect=lambda: next(clock)),
            mock.patch("demo.faults.wait_until", side_effect=self.until_done),
        ):
            self.assertEqual(wait_settled(stack), after)

    def until_done(self, look: Callable[[], Look[object]], *_: object) -> object:
        while not (seen := look()).done:
            pass
        return seen.seen

    def test_a_read_that_failed_starts_the_count_again(self) -> None:
        owners = dict.fromkeys(range(PARTITIONS), "node-1")
        away = StackError("no answer")
        stack = mock.Mock(**{"owners.side_effect": [owners, away, owners, owners, owners]})
        now = [0.0]

        def until_done(look: Callable[[], Look[object]], *_: object) -> object:
            while True:
                with contextlib.suppress(EvidenceError):
                    if (seen := look()).done:
                        return seen.seen
                now[0] += 3

        with (
            mock.patch("demo.faults.time.monotonic", side_effect=lambda: now[0]),
            mock.patch("demo.faults.wait_until", side_effect=until_done),
        ):
            wait_settled(stack)
        # Without the failed read the third look, 6 s after the first, would have been the last.
        self.assertEqual(stack.owners.call_count, 5)


class Failover(Quiet):
    """Act 2, when the partitions of the killed node are not taken over."""

    def moved(self, seen: object) -> Report:
        before = {t: {0: "node-1", 1: "node-2", 2: "node-3"} for t in TYPES}
        call = mock.Mock(seq=1, outcome="abandoned")
        world = mock.Mock(**{"holding.return_value": [call], "calls.return_value": [call]})
        stack = mock.Mock(**{"owners.side_effect": before.get})
        target = Target("node-1", ("node-2", "node-3"), (0,), (call,))
        made = report(2)
        made.begin(2, "t", "p")
        missed = NotSeen("every partition owned", seen, "owners", 60)
        with (
            mock.patch.object(act02_failover, "aim", return_value=target),
            mock.patch.object(act02_failover, "wait_owners", side_effect=missed),
            self.assertRaises(NotSeen) as raised,
        ):
            act02_failover.run(stack, world, mock.Mock(), made)
        self.assertIs(raised.exception, missed)
        return made

    def test_partitions_that_stay_with_the_dead_node_fail_the_check_on_them(self) -> None:
        stayed = {t: {0: "node-1", 1: "node-2", 2: "node-3"} for t in TYPES}
        one = {**stayed, "merchant": {**stayed["merchant"], 0: "node-2"}}
        for seen, count in ((stayed, 0), (one, 1), ("StackError: no answer", 0)):
            made = self.moved(seen)
            self.assertEqual([check.result for check in made.checks], ["FAIL"])
            self.assertIn("partitions moved to the nodes that are left", made.checks[0].claim)
            self.assertEqual(made.checks[0].seen, f"{count} moved")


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


def line(seq: int, kind: str, payload: object = None, call: str | None = None) -> dict:
    """A line of ``truso journal --json``."""
    return {
        "seq": seq,
        "kind": kind,
        "call": call,
        "time": "2026-01-01T00:00:00.500Z",
        "cause": {"partition": 0, "offset": 1},
        "payload": "" if payload is None else json.dumps(payload),
        "reason": None,
        "peer": None,
        "blob": None,
    }


class Timeline(unittest.TestCase):
    score: ClassVar = {"score": 5, "cardholder": "CARDHOLDER-d"}
    lines: ClassVar = [
        line(1, "ToolIntent", {"tool": "fraud", "args": {}}, "d:1"),
        line(2, "InputReceived", None, "d:1"),
        line(3, "ToolResult", score, "d:1"),
        line(4, "Event", {"FraudScored": {"call_id": "d:1", "report": score}}),
        line(5, "Event", {"Decided": {"decision": "fight"}}),
        line(6, "MessageSent", {"to": {"type": "merchant", "id": "m"}, "body": {"Closed": {}}}),
        line(7, "ToolFailed", None, "d:1"),
    ]

    def test_steps_and_what_is_not_known(self) -> None:
        names = [name for name, _ in milestones([parsed(x) for x in self.lines])]
        expected = ["asked fraud", "fraud answered", "decided fight", "told merchant Closed"]
        self.assertEqual(names, [*expected, "ToolFailed"])

    def test_neither_the_text_nor_the_export_names_the_cardholder(self) -> None:
        self.assertNotIn("CARDHOLDER-", "".join(told([parsed(x) for x in self.lines], {})))
        export = exported("d", self.lines)
        self.assertNotIn("CARDHOLDER-", export)
        self.assertEqual(json.loads(export)["records"][2]["payload"]["score"], 5)
        elsewhere = line(1, "Event", {"Opened": {"note": "for CARDHOLDER-d"}})
        self.assertNotIn("CARDHOLDER-", exported("d", [elsewhere]))

    def test_order(self) -> None:
        way = [name for stage in FOUGHT_AFTER_ASKING for name in sorted(stage)]
        self.assertEqual(out_of_place(way, FOUGHT_AFTER_ASKING), [])
        for n in range(len(way)):
            self.assertTrue(out_of_place(way[:n] + way[n + 1 :], FOUGHT_AFTER_ASKING), way[n])
            self.assertTrue(out_of_place([*way[: n + 1], *way[n:]], FOUGHT_AFTER_ASKING), way[n])
        model = way.index("asked the model")
        way[model], way[model + 1] = way[model + 1], way[model]
        self.assertTrue(out_of_place(way, FOUGHT_AFTER_ASKING))


class Context(unittest.TestCase):
    def said(self, seq: int, text: str) -> Record:
        message = {"role": "user", "content": [{"type": "text", "text": text}]}
        return record(seq, "ConversationChanged", payload={"append": message})

    def test_turns_and_what_a_summary_covers(self) -> None:
        usage = record(3, "ConversationChanged", payload={"usage": 7})
        view = record(5, "ContextViewUpdated", payload={"version": 1})
        journal = [self.said(1, "a"), self.said(2, "b"), usage, self.said(4, "c"), view]
        self.assertEqual(turns(journal), ["a", "b", "c"])
        self.assertEqual(covered(journal, 3), ["a", "b"])
        self.assertEqual(views(journal), [{"version": 1}])

    def test_a_note_without_an_answer_is_taken_back(self) -> None:
        back = record(3, "ConversationChanged", payload={"retract": 1})
        journal = [self.said(1, "a"), self.said(2, "b"), back, self.said(4, "c")]
        self.assertEqual(turns(journal), ["a", "c"])

    def test_a_request_carries_the_summary_and_only_the_recent(self) -> None:
        self.assertTrue(carries(Request("case. S.", ["b", "c"]), "S.", ["b", "c"]))
        self.assertFalse(carries(Request("case.", ["b", "c"]), "S.", ["b", "c"]))
        self.assertFalse(carries(Request("case. S.", ["a", "b", "c"]), "S.", ["b", "c"]))
        self.assertFalse(carries(Request("case.", ["b"]), "", ["b"]))
        self.assertFalse(carries(None, "S.", []))

    def outcome(self, seen: str | None, scripted: bool) -> str:
        """What the wait makes of ``seen``, or of nothing at all until its end."""
        with mock.patch.dict(os.environ, {"DEMO_TIME_FACTOR": "0.0001"}):
            return ordered_outcome(lambda: Look(seen is not None, seen or ""), scripted)

    def test_a_real_model_too_slow_for_a_summary_leaves_the_act_not_exercised(self) -> None:
        with mock.patch("demo.checks.time.sleep"):
            with self.assertRaises(NotLanded) as raised:
                self.outcome(None, scripted=False)
            self.assertIn("nothing in", str(raised.exception.seen))
            # The scripted one is never slow: the check on the summary then fails.
            self.assertIn("nothing in", self.outcome(None, scripted=True))

    def test_a_real_model_that_gave_no_summary(self) -> None:
        failed = "InputRejected provider_failed"
        self.assertRaises(NotLanded, self.outcome, failed, scripted=False)
        self.assertEqual(self.outcome(failed, scripted=True), failed)
        done = "ContextViewUpdated"
        self.assertEqual(self.outcome(done, scripted=False), done)


class Upgrade(unittest.TestCase):
    def test_a_report_gains_the_right_band_and_nothing_else(self) -> None:
        for score, band in ((None, None), (0, "low"), (30, "medium"), (69, "medium"), (70, "high")):
            old = {"stage": "closed", "fraud_score": score}
            self.assertTrue(upgraded(old, {**old, "risk_band": band}), score)
            self.assertFalse(upgraded(old, old), score)
            self.assertFalse(upgraded(old, {**old, "stage": "new", "risk_band": band}), score)
        self.assertFalse(upgraded({"fraud_score": 70}, {"fraud_score": 70, "risk_band": "medium"}))

    def test_where_the_score_is_in_a_journal(self) -> None:
        event = {"FraudScored": {"call_id": "d:1", "report": {"score": 71}}}
        journal = [record(1, "Event", payload="Opened"), record(9, "Event", payload=event)]
        self.assertEqual(scored(journal), (9, 71))
        self.assertIsNone(scored(journal[:1]))

    def test_what_a_snapshot_says_of_itself(self) -> None:
        self.assertEqual(snapshot_head(b"\x01\x08\x08\x10\x01\x18\x05rest"), (8, 1))
        self.assertEqual(snapshot_head(b"\x01\x08\xac\x02\x10\x02"), (300, 2))
        for other in (b"", b"null", b"\x02\x08\x08\x10\x01", b"\x01\x10\x01"):
            with self.assertRaises(StackError):
                snapshot_head(other)

    def test_what_a_node_logs(self) -> None:
        log = 'INFO node starting llm=Scripted model="scripted" state_version=2\nERROR x'
        self.assertEqual(VERSION.findall(log), ["2"])
        self.assertEqual(REFUSAL.findall(log), [])
        refusal = "format 9, newer than this node's schema version 1"
        self.assertEqual(REFUSAL.findall(f"{log}\n{refusal}"), [refusal])


class Erasure(unittest.TestCase):
    def test_the_marker_is_found_where_it_is(self) -> None:
        records = [
            RawRecord("journal", b"cb-1-2\t\x00sealed"),
            RawRecord("journal", b"cb-1-3\t\x00CARDHOLDER-cb-1-3\xff"),
            RawRecord("snapshots", b"cb-1-2\tsealed"),
        ]
        expected = {"journal": (2, 1, 1), "snapshots": (1, 1, 0)}
        self.assertEqual(found(records, "cb-1-2"), expected)

    def test_dead_letters_of_one_dispute_without_their_payload(self) -> None:
        out = (
            'partition=1 offset=2 reason=erased key="cb-1-2" payload=0 bytes truncated=8\n'
            'partition=1 offset=3 reason=agent_panic key="cb-1-2" payload=9 bytes decrypted="x"\n'
            'partition=1 offset=4 reason=erased key="cb-1-20" payload=0 bytes\n'
        )
        letters = dead_letters(out, "cb-1-2")
        self.assertEqual(len(letters), 2)
        self.assertNotIn("decrypted", "".join(letters))


class ErasedCommand(unittest.TestCase):
    def test_an_erased_input_names_no_command(self) -> None:
        erased = line(1, "InputReceived") | {"payload": "<erased>"}
        self.assertEqual(parsed(erased).command(), "")
        self.assertEqual(parsed(line(1, "InputReceived", "Report")).command(), "Report")


class Leaks(unittest.TestCase):
    def test_found_by_kind_and_never_shown(self) -> None:
        other = "truso_" + "0a" * 32
        texts = {"a": "x secret y", "b": f"x {other}", "c": "CARDHOLDER-d", "d": "truso_dispute"}
        shown = leaks(texts, ["secret"])
        expected = {"a": ["a token"], "b": ["a token"], "c": ["cardholder data"]}
        self.assertEqual(shown, expected)

    def test_an_api_key_is_found_by_its_shape(self) -> None:
        texts = {"a": "key sk-" + "not-a-real-key-" * 2, "b": "risk-assessment-of-the-dispute-x"}
        self.assertEqual(leaks(texts, []), {"a": ["an API key"]})

    def test_a_text_that_is_missing_or_empty_was_not_searched(self) -> None:
        self.assertTrue(all_read({"log": "x", "out/t.json": "{}"}, ["log", "out/t.json"]))
        self.assertFalse(all_read({"log": "x"}, ["log", "out/t.json"]))
        self.assertFalse(all_read({"log": "x", "out/t.json": " "}, ["log", "out/t.json"]))

    def test_what_a_client_writes_to_stderr_is_kept(self) -> None:
        stack = Stack("kafka")
        done = subprocess.CompletedProcess([], 0, b'{"a": 1}\n', b"a warning")
        with (
            mock.patch.object(Stack, "_docker", return_value=done),
            mock.patch.object(Stack, "_container", return_value="c"),
            mock.patch.object(Stack, "token", return_value="t"),
        ):
            self.assertEqual(stack.portal(["d"], 1), [{"a": 1}])
        self.assertIn("a warning", stack.printed()["the portal's output"])


REAL = ("anthropic", "openai")


class ByLlm(Quiet):
    """What each check rests on, by which LLM the nodes call."""

    def clients(self, llm: str, big: bool = False) -> Clients:
        return Clients(mock.Mock(), llm, big)

    def test_fewer_disputes_with_a_real_model(self) -> None:
        self.assertEqual(self.clients("scripted").size, 20)
        for llm in REAL:
            self.assertEqual(self.clients(llm).size, 10)
            self.assertEqual(self.clients(llm, big=True).size, 100)
        self.assertEqual(planned([1, 4, 9], 10), 10 + 20 + 3)

    def test_filings_are_held_against_the_decisions_whoever_decided(self) -> None:
        network = Submissions().network(("submit", "a", True, "performed"))
        world = mock.Mock(**{"calls.return_value": network})
        fought, left = ("opened", "decided:fight"), ("opened", "needs_human:assessment_unusable")
        for llm in ("scripted", *REAL):
            made = report(4)
            filed_once(world, self.clients(llm), made, {"a": fought, "b": left}, True)
            filed_once(world, self.clients(llm), made, {"a": fought, "b": fought}, True)
            self.assertEqual([check.passed for check in made.checks], [True, False], llm)
            self.assertIn(LEDGER, made.checks[0].source)

    def test_llm_calls_are_counted_by_world_only_if_it_is_the_llm(self) -> None:
        world = mock.Mock(**{"counts.return_value": {"llm": 7}})
        with mock.patch("demo.acts.act06_replay.read") as journals:
            journals.return_value = {"a": [record(1, "LlmIntent", "a:1")]}
            self.assertEqual(
                model_calls(mock.Mock(), world, self.clients("scripted"), ["a"]),
                "7 requests received; in the journals 1 LlmIntent",
            )
            for llm in REAL:
                self.assertEqual(
                    model_calls(mock.Mock(), world, self.clients(llm), ["a"]),
                    "in the journals 1 LlmIntent",
                )

    def test_the_model_was_not_asked_again(self) -> None:
        for llm, independent in (("scripted", True), *((llm, False) for llm in REAL)):
            made = report(6)
            not_asked_again(self.clients(llm), made, "1 LlmIntent", "1 LlmIntent", True)
            not_asked_again(self.clients(llm), made, "1 LlmIntent", "2 LlmIntent", True)
            self.assertEqual([check.passed for check in made.checks], [True, False])
            self.assertEqual(LEDGER in made.checks[0].source, independent, llm)
            self.assertEqual("not independent" in made.checks[0].source, not independent, llm)

    def test_who_was_left_to_a_person(self) -> None:
        def answered(dispute: str, answer: str, kind: str = "assess") -> dict[str, str]:
            return {"dispute": dispute, "kind": kind, "answer": answer}

        stack = mock.Mock()
        stack.ledger.return_value = {
            "llm": [
                answered("a", "usable"),
                answered("b", "off_shape"),
                answered("c", "refused"),
                answered("e", "too_late"),
                answered("a", "refused", "note"),
            ]
        }
        fine, person = ("decided:accept",), ("needs_human:assessment_unusable",)
        failed = ("needs_human:assessment_failed",)
        right = {"a": fine, "b": person, "c": person, "e": failed}
        for steps, passed in (
            (right, True),
            ({**right, "a": person}, False),
            ({**right, "b": fine}, False),
            ({**right, "e": person}, False),
            ({**right, "e": fine}, False),
        ):
            made = report(6)
            left_to_a_person(World(stack), made, steps)
            self.assertEqual(made.checks[0].passed, passed, steps)
            self.assertIn("are those the model gave no usable answer for", made.checks[0].claim)

    def test_nobody_was_left_to_a_person(self) -> None:
        answered = {"dispute": "a", "kind": "assess", "answer": "usable"}
        world = World(mock.Mock(**{"ledger.return_value": {"llm": [answered]}}))
        for step, passed in (
            ("decided:accept", True),
            ("needs_human:assessment_failed", False),
            # Not for want of an answer, but left to a person all the same.
            ("needs_human:evidence_unavailable", False),
        ):
            made = report(6)
            left_to_a_person(world, made, {"a": ("opened", step)})
            check = made.checks[0]
            self.assertEqual(
                check.claim,
                "no case was left to a person: the model gave a usable answer for every one",
            )
            self.assertEqual((check.passed, check.exercised), (passed, True), step)
            self.assertEqual(check.expected, "none of 1 disputes left to a person")
            self.assertEqual(check.seen == "none", passed, check.seen)

    def test_a_request_as_world_received_it_and_as_the_journal_has_it(self) -> None:
        plain = {"system": "s", "messages": [{"role": "user", "content": "a"}]}
        calls = [{**plain, "kind": "summary"}, {**plain, "kind": "note"}]
        self.assertEqual(received(calls), [Request("s", ["a"])])
        blocks = [{"type": "text", "text": "a"}]
        body = {"system": "s", "messages": [{"role": "user", "content": blocks}]}
        self.assertEqual(
            intended([record(1, "LlmIntent", "d:1", body), record(2, "Event")]),
            [Request("s", ["a"])],
        )

    def test_unusable_answers_are_only_asked_of_the_script(self) -> None:
        for off in ("", "0", "true"):
            with mock.patch.dict(os.environ, {"DEMO_LLM_MIXED": off}):
                self.assertFalse(mixed("openai"))
        with mock.patch.dict(os.environ, {"DEMO_LLM_MIXED": "1"}):
            self.assertTrue(mixed("scripted"))
            self.assertRaises(ValueError, mixed, "anthropic")

    def test_the_model_a_node_logs(self) -> None:
        log = 'INFO dispute_node: node starting llm=Scripted model="scripted" state_version=1'
        self.assertEqual(MODEL.findall(log), ["scripted"])

    def test_a_note_without_an_answer_is_written_again(self) -> None:
        clients, said = self.clients("openai"), []
        pause = mock.patch("demo.clients.time.sleep")
        slept = pause.start()
        self.addCleanup(pause.stop)
        with mock.patch.object(Clients, "_answer_to", side_effect=[None, "yes"]) as wrote:
            clients.note("d", "why?", said.append)
        self.assertEqual((wrote.call_count, len(said)), (2, 1))
        with (
            mock.patch.object(Clients, "_answer_to", return_value=None),
            self.assertRaises(NotLanded),
        ):
            clients.note("d", "why?", said.append)
        # The two pauses of a note that is given up outlast a rate limit of a minute.
        self.assertGreater(sum(c.args[0] for c in slept.call_args_list[1:]), 60)

    def test_a_note_the_script_does_not_answer_is_a_fault(self) -> None:
        said: list[str] = []
        with (
            mock.patch.object(Clients, "_answer_to", return_value=None) as wrote,
            self.assertRaises(EvidenceError) as raised,
        ):
            self.clients("scripted").note("d", "why?", said.append)
        self.assertNotIsInstance(raised.exception, NotLanded)
        self.assertEqual((wrote.call_count, said), (1, []))

    def batches(self, *ages: float | None) -> tuple[Clients, list[int], list[str]]:
        """Clients whose batches come to rest so long after the first case asked its merchant;
        ``None`` if none does. Also the batches sent, and what was said."""
        clients, sent, said = self.clients("openai"), [], []
        now, left = [0.0], list(ages)

        def opened(batch: int, count: int) -> list[str]:
            sent.append(batch)
            return ["a", "b"]

        looks: list[dict[str, tuple[str, ...]]] = []

        def steps(_: object) -> dict[str, tuple[str, ...]]:
            if not looks:
                age = left.pop(0)
                end = ("opened", "evidence_gathered", "needs_human:assessment_failed")
                first = ASKED if age is not None else end
                looks.extend([{"a": first, "b": ("opened",)}, {"a": first, "b": end}])
                self.age = age or 0
                return looks.pop(0)
            now[0] += self.age
            return looks.pop(0)

        for name, stand_in in (("open", opened), ("steps", steps)):
            patch = mock.patch.object(clients, name, stand_in)
            patch.start()
            self.addCleanup(patch.stop)
        clock = mock.patch("demo.clients.time.monotonic", lambda: now[0])
        clock.start()
        self.addCleanup(clock.stop)
        pause = mock.patch("demo.checks.time.sleep")
        pause.start()
        self.addCleanup(pause.stop)
        return clients, sent, said

    def test_cases_that_waited_too_long_already_are_not_used(self) -> None:
        for ages, batches in (((1,), [70]), ((40, 1), [70, 75]), ((None, 40, 1), [70, 75, 76])):
            clients, sent, said = self.batches(*ages)
            ids, steps = clients.open_waiting(70, 2, said.append)
            self.assertEqual((ids, steps["a"]), (["a", "b"], ASKED))
            self.assertEqual((sent, len(said)), (batches, len(batches) - 1))

    def test_after_the_last_batch_the_act_is_not_exercised(self) -> None:
        clients, sent, said = self.batches(40, None, 40)
        with self.assertRaises(NotLanded):
            clients.open_waiting(70, 2, said.append)
        self.assertEqual(len(sent), 3)

    def test_the_driver_waits_longer_than_a_node_lets_a_call_take(self) -> None:
        for limit, factor, good in (("20", "1", True), ("60", "2", True), ("60", "1", False)):
            given = {"DEMO_LLM_TIMEOUT_S": limit, "DEMO_TIME_FACTOR": factor}
            with mock.patch.dict(os.environ, given):
                if good:
                    patient()
                else:
                    self.assertRaises(ValueError, patient)


SCRIPT = Path(__file__).resolve().parent.parent.parent / "demo.sh"


@unittest.skipUnless(SCRIPT.exists(), "demo.sh is not in the driver's image")
class Refusal(unittest.TestCase):
    """``demo.sh`` with a ``docker`` that only notes that it was called, and does not work."""

    def start(self, llm: str, trace: bool = False, **given: str) -> tuple[int, str, bool]:
        """The exit code, everything printed, and whether docker was called."""
        with tempfile.TemporaryDirectory() as folder:
            fake, called = Path(folder) / "docker", Path(folder) / "called"
            fake.write_text(f"#!/bin/sh\ntouch '{called}'\nexit 1\n")
            fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
            done = subprocess.run(
                ["bash", *(["-x"] if trace else []), SCRIPT, "kafka", "--auto", "--llm", llm],
                env={"PATH": f"{folder}:/usr/bin:/bin", **given},
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            return done.returncode, done.stdout + done.stderr, called.exists()

    def test_without_what_it_needs_it_names_it_and_calls_no_docker(self) -> None:
        openai = {"OPENAI_API_KEY": "placeholder", "OPENAI_BASE_URL": "http://h/v1"}
        for llm, given, named in (
            ("anthropic", {}, "ANTHROPIC_API_KEY"),
            ("anthropic", {"ANTHROPIC_API_KEY": ""}, "ANTHROPIC_API_KEY"),
            ("anthropic", {"OPENAI_API_KEY": "placeholder"}, "ANTHROPIC_API_KEY"),
            ("openai", {}, "OPENAI_API_KEY OPENAI_BASE_URL TRUSO_MODEL"),
            ("openai", openai, "TRUSO_MODEL"),
        ):
            code, printed, called = self.start(llm, **given)
            self.assertEqual((code, called), (1, False), printed)
            self.assertIn(f"--llm {llm} needs {named} in the environment", printed)
            self.assertNotIn("placeholder", printed)

    def test_an_inherited_choice_of_a_real_model_is_ignored(self) -> None:
        """Runs up to the build, with a docker that notes what compose would be given."""
        key = {"ANTHROPIC_API_KEY": "placeholder"}
        for options, given, seen in (
            ([], key, "llm=scripted key="),
            ([], {}, "llm=scripted key="),
            (["--llm", "scripted"], key, "llm=scripted key="),
            (["--llm", "anthropic"], key, "llm=anthropic key=set"),
        ):
            with tempfile.TemporaryDirectory() as folder:
                fake, noted = Path(folder) / "docker", Path(folder) / "noted"
                fake.write_text(
                    "#!/bin/sh\n"
                    'case "$*" in\n'
                    '  "compose version --short") echo 5.0.0 ;;\n'
                    '  *" build")\n'
                    f"    echo \"llm=$TRUSO_LLM key=${{ANTHROPIC_API_KEY:+set}}\" >'{noted}'\n"
                    "    exit 1 ;;\n"
                    "esac\n"
                )
                fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
                done = subprocess.run(
                    ["bash", SCRIPT, "postgres", "--auto", *options],
                    env={"PATH": f"{folder}:/usr/bin:/bin", "TRUSO_LLM": "anthropic", **given},
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
                printed = done.stdout + done.stderr
                self.assertTrue(noted.exists(), printed)
                self.assertEqual(noted.read_text().strip(), seen, printed)
                self.assertEqual("a real LLM" in printed, "anthropic" in options, printed)
                self.assertNotIn("placeholder", printed)

    def test_a_url_with_a_secret_or_of_no_use_is_refused_and_not_shown(self) -> None:
        for url in (
            "https://user:placeholder@h/v1",
            "https://h/v1?key=placeholder",
            "https://h/v1#placeholder",
            "placeholder",
            "ftp://placeholder/v1",
            "https://pla ceholder/v1",
        ):
            code, printed, called = self.start(
                "openai", OPENAI_API_KEY="k", OPENAI_BASE_URL=url, TRUSO_MODEL="m"
            )
            self.assertEqual((code, called), (1, False), printed)
            self.assertIn("OPENAI_BASE_URL must be", printed)
            self.assertNotIn("ceholder", printed)

    def test_with_it_the_run_goes_on_and_the_key_is_not_shown_even_when_traced(self) -> None:
        url = "http://h:8000/v1"
        for llm, given in (
            ("scripted", {}),
            ("anthropic", {"ANTHROPIC_API_KEY": "placeholder"}),
            (
                "openai",
                {"OPENAI_API_KEY": "placeholder", "OPENAI_BASE_URL": url, "TRUSO_MODEL": "m"},
            ),
        ):
            code, printed, called = self.start(llm, trace=True, **given)
            self.assertEqual((code, called), (1, True), printed)
            self.assertIn("the Docker daemon does not answer", printed)
            self.assertNotIn("placeholder", printed)

    def test_the_test_flag_is_1_or_nothing(self) -> None:
        for flag, called in (("0", True), ("1", True), ("yes", False)):
            code, printed, docker = self.start("scripted", DEMO_LLM_MIXED=flag)
            self.assertEqual((code, docker), (1, called), printed)
            self.assertEqual("a test run" in printed, flag == "1")

    def test_unusable_answers_are_not_asked_of_a_real_model(self) -> None:
        code, printed, called = self.start(
            "anthropic", ANTHROPIC_API_KEY="placeholder", DEMO_LLM_MIXED="1"
        )
        self.assertEqual((code, called), (1, False), printed)


class Tidy(Quiet):
    def test_one_failure_does_not_keep_the_other_from_being_tried(self) -> None:
        world, stack = mock.Mock(), mock.Mock()
        world.release.side_effect = EvidenceError("world is away")
        stack.mend.return_value = ["node-1"]
        tidy(stack, world, Narrator(auto=True))
        self.assertIn("world is away", self.printed.getvalue())
        self.assertIn("node-1", self.printed.getvalue())
        world.release.side_effect, world.release.return_value = None, 3
        stack.mend.side_effect = EvidenceError("no docker")
        tidy(stack, world, Narrator(auto=True))
        self.assertIn("3 held calls", self.printed.getvalue())


if __name__ == "__main__":
    unittest.main()
