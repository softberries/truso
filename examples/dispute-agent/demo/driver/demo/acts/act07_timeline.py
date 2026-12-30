"""Act 7: show me exactly what happened."""

import json
from collections import Counter
from pathlib import Path

from demo.checks import EvidenceError, Report
from demo.clients import ASKED, FOUGHT, LISTING, Clients, at_rest
from demo.journal import JOURNAL, lines, parsed
from demo.stack import Stack
from demo.timeline import (
    FOUGHT_AFTER_ASKING,
    MARKER,
    exported,
    milestones,
    out_of_place,
    told,
    tools,
)
from demo.world import LEDGER, World

TITLE = "show me exactly what happened"
PROBLEM = (
    "a merchant disputes a decision, or an auditor asks: who knew what, when, and what was sent to "
    "whom? The answer is spread over the logs of six services, if they were kept."
)
COUNT = 10
DISPUTES = COUNT
#: Where the export goes; compose.yml binds it to ``out/`` beside ``demo.sh``.
OUT = Path("/out")


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Takes one dispute through every kind of step, then reads its journal back."""
    report.doing(
        f"{COUNT} new chargebacks. One merchant replies 'fight', so that one case has every step."
    )
    ids = clients.open(70, COUNT)
    steps = clients.wait_steps(ids, at_rest, "every dispute to end or to ask its merchant", 60)
    waiting = [i for i, s in steps.items() if s == ASKED]
    if not waiting:
        raise EvidenceError("no dispute asked its merchant: nothing to show")
    [dispute] = clients.reply(waiting, 1, "fight")
    way = (*ASKED, "merchant_replied", *FOUGHT)
    clients.wait_steps([dispute], lambda s: s == way, "the replied dispute to be submitted", 60)

    report.doing(f"truso journal dispute {dispute} --json --blob-dir ..., as a timeline:")
    whole = lines(stack, dispute)
    records = [parsed(line) for line in whole]
    stored = {
        line["call"]: line["blob"]["size"]
        for line in lines(stack, dispute, blobs=False)
        if line["blob"] and line["call"]
    }
    report.lines(told(records, stored))
    names = [name for name, _ in milestones(records)]
    wrong = out_of_place(names, FOUGHT_AFTER_ASKING)
    gaps = [r.seq for r in records] != list(range(1, len(records) + 1))
    expected = sum(len(stage) for stage in FOUGHT_AFTER_ASKING)
    report.check(
        "every step is there, once and in order",
        source=JOURNAL,
        expected=f"{expected} steps: event, lookups and answers, model, wait, reply, decision, "
        "submission, messages; records numbered without gaps",
        seen=f"{len(names)} steps in {len(records)} records"
        + (", with gaps" if gaps else "")
        + (f"; out of place: {wrong}" if wrong else ", in order"),
        passed=not wrong and not gaps,
    )

    tool = tools(records)
    journaled = Counter((tool[r.call or ""], r.call) for r in records if r.kind == "ToolIntent")
    received = Counter(
        (c.route, c.call_id)
        for c in world.calls("order", "shipment", "fraud", "submit", disputes=[dispute])
    )
    asked = sum(r.kind == "LlmIntent" for r in records)
    requests = len(world.llm(dispute))
    scripted = clients.scripted
    listed = [o.payload for o in clients.outputs("dispute", [dispute])[dispute]]
    put_out = [r.json() for r in records if r.kind == "OutputEmitted"]
    report.check(
        "the timeline leaves nothing out: what others saw of the dispute is in it, and no more",
        source=f"{LEDGER}, and {LISTING}, against {JOURNAL}",
        expected="the same tool calls by call id"
        + (", as many LLM requests" if scripted else "")
        + ", the same outputs in the same order",
        seen=f"tool calls: {len(received)} received, {len(journaled)} in the journal; "
        + (f"LLM requests: {requests} received, {asked} in the journal; " if scripted else "")
        + f"outputs: {len(listed)} listed, {len(put_out)} in the journal",
        passed=journaled == received and put_out == listed and (not scripted or asked == requests),
        exercised=bool(received),
    )
    if not scripted:
        report.note("Limit: a real model keeps no ledger for us, so its calls are not compared.")

    [shipment] = [r for r in records if r.kind == "ToolResult" and tool[r.call or ""] == "shipment"]
    proof = shipment.json().get("proof_of_delivery", "")
    # After the ledger was compared: this request is in it too.
    sent = stack.ask_world("shipment", {"dispute_id": dispute})["proof_of_delivery"]
    size = stored.get(shipment.call or "", 0)
    report.check(
        "the evidence bundle comes back whole from the blob store",
        source="the CLI with and without the blob directory, against the carrier asked directly",
        expected=f"the journal holds a reference; behind it, the carrier's document of {len(sent)} "
        "characters",
        seen=(f"a reference to {size} bytes" if size else "no reference")
        + f"; {len(proof)} characters, {'equal' if proof == sent else 'different'}",
        passed=size > len(sent) and proof == sent,
    )

    path = OUT / f"timeline-{stack.backend}.json"
    path.write_text(exported(dispute, whole))
    text = path.read_text()
    export = json.loads(text)
    held = sum(MARKER in (r.payload or "") for r in records)
    report.check(
        "the export is complete, and holds no cardholder data",
        source=f"the file out/{path.name}, read back",
        expected=f"{len(records)} records and {len(names)} steps; the cardholder marker, which "
        "the decrypted journal holds, not found",
        seen=f"{len(export['records'])} records, {len(export['steps'])} steps; marker "
        f"{'FOUND' if MARKER in text else 'not found'} (in {held} records of the journal)",
        passed=len(export["records"]) == len(records)
        and [s["step"] for s in export["steps"]] == names
        and MARKER not in text,
        exercised=held > 0,
    )
    report.note(
        "The journal is Truso's own record, written before each effect and in the same transaction "
        "as the state change. The merchant's agent heard of the case through the two messages."
    )
