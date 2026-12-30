"""Act 6: a rebuild must not redo work."""

import time
from collections import Counter

from demo.acts.act04_once import doubled_or_missing, sent_blind
from demo.checks import Look, Report, scaled, wait_until
from demo.clients import CLOSED_PATHS, LISTING, NO_ASSESSMENT, Clients, ended
from demo.faults import OWNERS
from demo.journal import JOURNAL, llm_calls, read
from demo.stack import Stack
from demo.world import LEDGER, World

TITLE = "a rebuild must not redo work"
PROBLEM = (
    "a node loses its disk. Its state can be computed again from the log of what happened, but "
    "running that log again must not call the model, the carrier or the card network again."
)


DISPUTES = 0
#: How long a real model may take to answer a call the rebuild should not have made.
LATE_ANSWER = 20


def model_calls(stack: Stack, world: World, clients: Clients, ids: list[str]) -> str:
    """What is on record about LLM calls: in the journals and, if ``world`` is the LLM, there."""
    count = llm_calls(read(stack, ids).values())
    journals = ", ".join(f"{n} {kind}" for kind, n in sorted(count.items())) or "nothing"
    if not clients.scripted:
        return f"in the journals {journals}"
    return f"{world.counts().get('llm', 0)} requests received; in the journals {journals}"


def left_to_a_person(world: World, report: Report, steps: dict[str, tuple[str, ...]]) -> None:
    """Holds the cases that ended with a person, for whatever reason, against what the scripted
    model answered. A real model's answers are seen by nobody else, so this is for the scripted
    one."""
    due = world.unusable()
    left = {i: s[-1] for i, s in steps.items() if s[-1].startswith("needs_human:")}
    odd = {
        i: f"{left.get(i, 'not left')}, not {due.get(i, 'left')}"
        for i in sorted(due.keys() | left.keys())
        if due.get(i) != left.get(i)
    }
    report.check(
        "the cases left to a person are those the model gave no usable answer for, or none in time"
        if due
        else "no case was left to a person: the model gave a usable answer for every one",
        source=f"{LEDGER} (what the model answered), against {LISTING}",
        expected=f"{len(due)} of {len(steps)} disputes: {dict(Counter(due.values()))}"
        if due
        else f"none of {len(steps)} disputes left to a person",
        seen=(f"{len(left)}: {dict(Counter(left.values()))}" if left else "none")
        + (f"; not as answered: {odd}" if odd else ", the same ones" if due else ""),
        passed=not odd,
        exercised=bool(steps),
    )


def not_asked_again(
    clients: Clients, report: Report, before: str, after: str, landed: bool
) -> None:
    """Holds what is on record about LLM calls after the rebuild against what was before."""
    report.check(
        "the model was not asked again",
        source=f"{LEDGER}, and {JOURNAL}"
        if clients.scripted
        else f"{JOURNAL}: Truso's own record, not independent",
        expected=f"as before the stop: {before}",
        seen=after,
        passed=after == before,
        exercised=landed and "LlmIntent" in before,
    )
    if not clients.scripted:
        report.note(
            "Limit: nobody outside Truso counts the calls to a real model here. A repeated call "
            "shows in the journal by its answer; one whose answer never arrived would not show."
        )


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Wipes a node's state, has it rebuild, and compares everything outside with before."""
    if not clients.fed:
        clients.open(60, 20)
    ids = sorted(world.disputes() | set(clients.fed))
    report.doing(f"Waiting until nothing is under way: all {len(ids)} disputes so far have ended.")
    steps = clients.wait_steps(ids, ended, "every dispute to end", 120)
    astray = {i: " ".join(s) for i, s in steps.items() if s not in CLOSED_PATHS}
    report.check(
        "every dispute of the run took one of the app's ways to its end, no step missing or doubled",
        source=LISTING,
        expected=f"{len(ids)} disputes",
        seen=f"{len(ids) - len(astray)} of {len(ids)}" + (f"; others: {astray}" if astray else ""),
        passed=not astray,
    )
    handed = Counter(s[-1].partition(":")[2] for s in steps.values() if s[-1] in NO_ASSESSMENT)
    report.note(
        f"{handed.total()} of them ended with a person, for want of a usable answer from the "
        f"model{f': {dict(handed)}' if handed else ''}."
    )
    if clients.scripted:
        left_to_a_person(world, report, steps)
    wrong = doubled_or_missing(world, steps)
    report.check(
        "still one performed submission per fought dispute, over the whole run",
        source=f"{LEDGER}, against {LISTING}",
        expected="1 for each dispute decided 'fight', 0 for the others",
        seen="as expected" if not wrong else f"other numbers: {wrong}",
        passed=not wrong,
        exercised=any("decided:fight" in s for s in steps.values()),
    )
    sends = world.calls("submit", "status")
    submissions = [c for c in sends if c.route == "submit"]
    blind = sent_blind(sends)
    repeats = [c.call_id for c in submissions if c.outcome == "repeat"]
    report.check(
        "no response was sent a second time without asking first, over the whole run",
        source=f"{LEDGER}, in order of arrival",
        expected=f"{len(submissions)} submissions, none again without a status request before it, "
        "none the network had to recognise as a repeat",
        seen=f"without asking: {blind or 'none'}; recognised as a repeat: {repeats or 'none'}",
        passed=not blind and not repeats,
        exercised=bool(submissions),
    )

    owned = Counter(stack.owners("dispute").values())
    node = max(owned, key=lambda name: owned[name])
    reports = clients.reports(ids)
    counts = world.counts()
    llm = model_calls(stack, world, clients, ids)
    report.doing(
        f"Every dispute is asked for its report. Then {node} is stopped and its disk wiped."
    )
    stack.stop(node)
    stack.wipe_state(node)
    left = len(stack.state_files(node))
    report.doing(f"{node} is started with nothing on its disk.")
    stack.start(node)
    stack.wait_ready()

    def recovered() -> Look[dict[int, dict[str, str]]]:
        lines = stack.recoveries(node)
        mine = [p for p, owner in stack.owners("dispute").items() if owner == node]
        found = {p: lines[("dispute", p)] for p in mine if ("dispute", p) in lines}
        return Look(bool(mine) and len(found) == len(mine), found)

    log = f"{node}'s own recovery log lines"
    lines = wait_until(recovered, f"{node} to own and recover partitions", 60, log)
    held = Counter(clients.partitions(ids).values())
    rebuilt = sum(held[p] for p in lines)
    landed = left == 0 and rebuilt > 0
    without = sorted(p for p in lines if held[p] and int(lines[p]["from_snapshots"]) == 0)
    snapshots = sum(int(lines[p]["from_snapshots"]) for p in lines)
    replayed = sum(int(lines[p]["replayed"]) for p in lines)
    report.check(
        "the node rebuilt its disputes from snapshots and the journal",
        source=f"{log}, and {OWNERS}",
        expected=f"no file on its disk at the start; snapshots read for "
        f"every partition with disputes ({rebuilt} disputes in all), then the records after them",
        seen=f"{left} files; {snapshots} snapshots, then {replayed} journal records replayed"
        + (f"; no snapshot in partitions {without}" if without else ""),
        passed=left == 0 and not without and snapshots > 0 and replayed > 0,
        exercised=rebuilt > 0,
    )
    after = clients.reports(ids)
    calls = world.counts()
    report.check(
        "the rebuild called nobody",
        source=LEDGER,
        expected=f"requests received, as before the stop: {counts}",
        seen=calls,
        passed=calls == counts,
        exercised=landed,
    )
    if not clients.scripted:
        report.doing(f"Giving a call that should not be there {scaled(LATE_ANSWER):.0f} s to show.")
        time.sleep(scaled(LATE_ANSWER))
    not_asked_again(clients, report, llm, model_calls(stack, world, clients, ids), landed)
    differ = [i for i in ids if after[i] != reports[i]]
    report.check(
        "every dispute reports what it reported before",
        source="the app's own report: Truso has no query of an agent's state",
        expected=f"{len(ids)} reports equal to those from before the wipe, {rebuilt} of them from "
        "the rebuilt node",
        seen=f"{len(ids) - len(differ)} equal" + (f"; different: {differ}" if differ else ""),
        passed=not differ,
        exercised=landed,
    )
    report.note(
        "Limit: a plain restart does not read snapshots. It replays from the node's local store; "
        "snapshots are for a node that has none."
    )
