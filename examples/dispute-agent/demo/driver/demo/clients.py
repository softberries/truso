"""The clients of the demo: the Rust feeder, the TypeScript portal and the Python SDK."""

import os
import time
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

import truso

from demo.checks import MODEL_WAIT, EvidenceError, Look, NotLanded, scaled, wait_until
from demo.stack import Stack, StackError, json_lines

T = TypeVar("T")

#: How often a note is written that a real model does not answer.
NOTE_TRIES = 3
#: Seconds before it is written again: over all tries, longer than a rate limit of a minute.
NOTE_PAUSE = 35
#: How the checks name this evidence.
LISTING = "the gateway's listing of each dispute's outputs"
#: Outputs that answer a question rather than mark a step.
ANSWERS = ("report", "note_answered")
#: An act that needs cases that wait for their merchant takes them only if the first of them asked
#: at most this many seconds ago: they expire after 60 s.
FRESH = 15
BATCHES = 3
#: Every way through a dispute, to its end.
FOUGHT = ("decided:fight", "submitted")
ACCEPTED = ("decided:accept",)
GATHERED = ("opened", "evidence_gathered")
ASKED = (*GATHERED, "needs_merchant")
#: Left to a person because of what the model answered, or that it did not. The other reasons for
#: ``needs_human`` have to do with the tools, which the acts expect to work in the end.
NO_ASSESSMENT = ("needs_human:assessment_unusable", "needs_human:assessment_failed")
CLOSED_PATHS = {
    (*GATHERED, *ACCEPTED),
    (*GATHERED, *FOUGHT),
    *((*GATHERED, step) for step in NO_ASSESSMENT),
    (*ASKED, "expired"),
    (*ASKED, "merchant_replied", *ACCEPTED),
    (*ASKED, "merchant_replied", *FOUGHT),
}


#: The steps after which a dispute does nothing more by itself.
LAST = {"decided:accept", "submitted", "expired"}


def ended(steps: tuple[str, ...]) -> bool:
    """Whether the dispute has ended, whatever way it took: see ``CLOSED_PATHS``."""
    return bool(steps) and (steps[-1] in LAST or steps[-1].startswith("needs_human:"))


def at_rest(steps: tuple[str, ...]) -> bool:
    """Whether the dispute has ended or waits for its merchant."""
    return ended(steps) or steps[-1:] == ("needs_merchant",)


def each(items: Iterable[str], read: Callable[[str], T]) -> dict[str, T]:
    """``read`` of every item, several at a time."""
    items = list(items)
    with ThreadPoolExecutor(8) as pool:
        return dict(zip(items, pool.map(read, items), strict=True))


def steps_of(outputs: Iterable[dict[str, Any]]) -> tuple[str, ...]:
    """The steps a dispute's outputs show: a decision with its value, ``needs_human`` with why."""
    steps = []
    for output in outputs:
        # The runtime's own output of a wait has no type.
        kind = output.get("type")
        if kind is not None and kind not in ANSWERS:
            detail = output.get({"decided": "decision", "needs_human": "reason"}.get(kind, ""))
            steps.append(f"{kind}:{detail}" if detail else kind)
    return tuple(steps)


class Clients:
    """Sends chargebacks and replies, and reads what the disputes put out."""

    def __init__(self, stack: Stack, llm: str = "scripted", big: bool = False) -> None:
        self._stack = stack
        #: Which LLM the nodes call: ``scripted``, ``anthropic`` or ``openai``.
        self.llm = llm
        #: Whether ``world`` is the LLM, so that its ledger has every request.
        self.scripted = llm == "scripted"
        #: How many chargebacks act 1 sends. The other acts need only a few to aim at.
        self.size = 100 if big else 20 if self.scripted else 10
        self._client = stack.client()
        #: Every dispute fed in this run.
        self.fed: list[str] = []
        self._merchants: dict[str, str] = {}
        # A stack that is kept (--keep) already holds the disputes of seed 0.
        self._base = 1000 * int(os.environ.get("DEMO_SEED") or 0)

    def close(self) -> None:
        """Closes the gateway client."""
        self._client.close()

    def as_token(self, name: str) -> truso.Client:
        """A gateway client with the token ``name``; the caller closes it."""
        return self._stack.client(name)

    def ids(self, batch: int, count: int) -> list[str]:
        """The disputes of ``batch``, which the feeder numbers from 0."""
        return [f"cb-{self._base + batch}-{n}" for n in range(count)]

    def feed(self, batch: int, count: int, *options: str) -> list[dict[str, Any]]:
        """Sends ``count`` chargebacks of ``batch`` with the feeder; returns its lines, also if
        some sends failed."""
        self.fed += [i for i in self.ids(batch, count) if i not in self.fed]
        arguments = ("--count", str(count), "--seed", str(self._base + batch), *options)
        try:
            lines = self._stack.feeder(*arguments)
        except StackError as error:
            lines = json_lines(error.stdout)
            if not lines:
                raise
        self._merchants.update((line["dispute_id"], line["merchant_id"]) for line in lines)
        return lines

    def open(self, batch: int, count: int) -> list[str]:
        """Feeds ``batch`` once and in order; returns its disputes. Fails unless every
        chargeback was accepted."""
        outcomes = {line["dispute_id"]: line["outcome"] for line in self.feed(batch, count)}
        ids = self.ids(batch, count)
        if outcomes != dict.fromkeys(ids, "accepted"):
            raise EvidenceError(f"the feeder's chargebacks were not all accepted: {outcomes}")
        return ids

    def open_waiting(
        self, batch: int, count: int, say: Callable[[str], None]
    ) -> tuple[list[str], dict[str, tuple[str, ...]]]:
        """Feeds ``batch`` and waits until each dispute has ended or waits for its merchant;
        returns the disputes and their steps. If one that the model was slow to answer has kept
        the others waiting for long, or if none waits, another batch is sent, up to ``BATCHES``.
        They are numbered ``batch``, then ``batch`` + 5 and on."""
        aged = "none"
        for n in range(BATCHES):
            ids = self.open(batch + (4 + n if n else 0), count)
            asked: list[float] = []

            def look(ids: list[str] = ids, asked: list[float] = asked) -> Look[dict]:
                steps = self.steps(ids)
                if not asked and ASKED in steps.values():
                    asked.append(time.monotonic())
                behind = {i: " ".join(s) for i, s in steps.items() if not at_rest(s)}
                return Look(not behind, behind or steps)

            what = "every dispute to end or to ask its merchant"
            steps = wait_until(look, what, MODEL_WAIT, LISTING)
            if ASKED in steps.values() and time.monotonic() - asked[0] <= FRESH:
                return ids, steps
            aged = (
                f"the first asked {time.monotonic() - asked[0]:.0f} s before the last case was "
                "assessed, and its merchant's deadline (60 s in the demo) was running"
                if asked
                else "none asked its merchant"
            )
            if n + 1 < BATCHES:
                say(f"No use for this act: {aged}. Another {count} chargebacks are sent.")
        raise NotLanded(
            f"cases that wait for their merchant, the first for at most {FRESH} s",
            f"in the last of {BATCHES} batches, {aged}",
            LISTING,
            scaled(MODEL_WAIT),
        )

    def merchants(self, ids: Iterable[str]) -> dict[str, str]:
        """The merchant of each dispute, as the feeder sent it. One fed by an earlier run on a
        kept stack is asked for it."""
        ids = set(ids)
        unknown = self.reports(ids - self._merchants.keys())
        self._merchants.update((i, report["merchant_id"]) for i, report in unknown.items())
        return {i: self._merchants[i] for i in sorted(ids)}

    def reply(self, disputes: Sequence[str], count: int, decision: str) -> list[str]:
        """Has the portal reply to ``count`` of the waiting ``disputes``; returns which."""
        lines = self._stack.portal(disputes, reply_to=count, decision=decision)
        return [line["dispute_id"] for line in lines]

    def outputs(self, agent_type: str, ids: Iterable[str]) -> dict[str, list[truso.Output]]:
        """The listing of each agent. A listing that fails in passing is read again."""

        def read(agent_id: str) -> list[truso.Output]:
            agent = self._client.agent(agent_type, agent_id)
            return wait_until(
                lambda: Look(True, list(agent.outputs())), f"a listing of {agent_id}", 20, LISTING
            )

        return each(ids, read)

    def steps(self, ids: Iterable[str]) -> dict[str, tuple[str, ...]]:
        """The steps each dispute has put out."""
        listings = self.outputs("dispute", ids)
        return {i: steps_of(o.payload for o in listed) for i, listed in listings.items()}

    def wait_steps(
        self,
        ids: Iterable[str],
        done: Callable[[tuple[str, ...]], bool],
        what: str,
        timeout: float,
    ) -> dict[str, tuple[str, ...]]:
        """Waits until ``done`` holds of the steps of every dispute."""
        ids = list(ids)

        def look() -> Look[dict[str, tuple[str, ...]]]:
            steps = self.steps(ids)
            behind = {i: " ".join(s) for i, s in steps.items() if not done(s)}
            return Look(not behind, behind or steps)

        return wait_until(look, what, timeout, LISTING)

    def note(self, dispute: str, text: str, say: Callable[[str], None]) -> None:
        """Writes the merchant's note to the dispute and waits for the model's answer to it. A real
        model may give none; the app then drops the note, and it is written again. The scripted
        one always answers: if there is none, something is wrong."""
        if self._answer_to(dispute, text) is not None:
            return
        if self.scripted:
            raise EvidenceError(f"{dispute} got no answer to a note, and the script gives one")
        for attempt in range(2, NOTE_TRIES + 1):
            say(
                f"The model gave no answer to a note. It is written again in {NOTE_PAUSE} s, "
                f"try {attempt}."
            )
            time.sleep(NOTE_PAUSE)
            if self._answer_to(dispute, text) is not None:
                return
        raise NotLanded(
            f"an answer of the model to a note to {dispute}",
            f"none in {NOTE_TRIES} tries",
            LISTING,
            scaled(90),
        )

    def _answer_to(self, dispute: str, text: str) -> str | None:
        answered = len(self._answers(dispute))
        outcome = self._client.agent("dispute", dispute).send(
            {"MerchantNote": {"text": text}}, wait="processed", timeout_ms=60_000
        )
        if not isinstance(outcome, truso.Accepted):
            raise EvidenceError(f"{dispute} did not take the note: {outcome}")

        def look() -> Look[list[str | None]]:
            answers = self._answers(dispute)
            return Look(len(answers) > answered, answers)

        return wait_until(look, f"{dispute} to answer a note", 90, LISTING, 0.2)[-1]

    def _answers(self, dispute: str) -> list[str | None]:
        outputs = self._client.agent("dispute", dispute).outputs()
        return [o.payload["answer"] for o in outputs if o.payload.get("type") == "note_answered"]

    def late_event(self, dispute: str) -> None:
        """Sends the dispute another payment event, and does not wait for what becomes of it."""
        event = {
            "event_id": f"evt-late-{dispute}",
            "dispute_id": dispute,
            "merchant_id": self._merchants[dispute],
            "order_id": f"order-{dispute}",
            "amount_cents": 1_000,
            "currency": "EUR",
            "reason": "13.1",
        }
        self._client.agent("dispute", dispute).send({"Open": event})

    def partitions(self, ids: Iterable[str]) -> dict[str, int]:
        """The partition of each dispute that has put anything out."""
        listings = self.outputs("dispute", ids)
        return {i: listed[0].partition for i, listed in listings.items() if listed}

    def reports(self, ids: Iterable[str]) -> dict[str, dict[str, Any]]:
        """Asks each dispute for its report: the app's own account of its state."""

        def ask(agent_id: str) -> dict[str, Any]:
            agent = self._client.agent("dispute", agent_id)
            limit = int(scaled(30) * 1000)
            outcome = agent.send("Report", wait="output", timeout_ms=min(limit, 120_000))
            output = outcome.output if isinstance(outcome, truso.Accepted) else None
            if output is None or output.payload.get("type") != "report":
                raise EvidenceError(f"{agent_id} did not answer with its report: {outcome}")
            return output.payload

        return each(ids, ask)
