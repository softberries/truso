"""Act 6: a rebuild must not redo work."""

from collections import Counter

from demo.acts.act04_once import doubled_or_missing
from demo.checks import Look, Report, wait_until
from demo.clients import CLOSED_PATHS, LISTING, Clients, ended
from demo.faults import OWNERS
from demo.journal import read
from demo.stack import Stack
from demo.world import LEDGER, World

TITLE = "a rebuild must not redo work"
PROBLEM = (
    "a node loses its disk. Its state can be computed again from the log of what happened, but "
    "running that log again must not call the model, the carrier or the card network again."
)


def llm_calls(stack: Stack, world: World, clients: Clients, ids: list[str]) -> tuple[int, str]:
    """How many LLM calls were made, and where that number comes from."""
    if clients.llm == "scripted":
        return world.counts().get("llm", 0), LEDGER
    journals = read(stack, ids)
    count = sum(r.kind == "LlmResult" for records in journals.values() for r in records)
    return count, "the LLM results in the journals (Truso's own record, not independent)"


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
    wrong = doubled_or_missing(world, steps)
    report.check(
        "still one performed submission per fought dispute, over the whole run",
        source=f"{LEDGER}, against {LISTING}",
        expected="1 for each dispute decided 'fight', 0 for the others",
        seen="as expected" if not wrong else f"other numbers: {wrong}",
        passed=not wrong,
        exercised=any("decided:fight" in s for s in steps.values()),
    )

    owned = Counter(stack.owners("dispute").values())
    node = max(owned, key=lambda name: owned[name])
    reports = clients.reports(ids)
    counts = world.counts()
    llm, llm_source = llm_calls(stack, world, clients, ids)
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
        expected=f"no file on its disk at the start; snapshots read for every partition with disputes ({rebuilt} disputes in all)",
        seen=f"{left} files; {snapshots} snapshots, then {replayed} journal records replayed"
        + (f"; no snapshot in partitions {without}" if without else ""),
        passed=left == 0 and not without and snapshots > 0,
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
    llm_after, _ = llm_calls(stack, world, clients, ids)
    report.check(
        "the model was not asked again",
        source=llm_source,
        expected=f"{llm} LLM calls",
        seen=f"{llm_after} LLM calls",
        passed=llm_after == llm and llm > 0,
        exercised=landed,
    )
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
