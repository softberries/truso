"""Act 11: personal data and erasure."""

import textwrap
from collections.abc import Iterable

import truso

from demo.checks import Look, NotSeen, Report, wait_until
from demo.clients import LISTING, Clients, at_rest
from demo.journal import ERASED, JOURNAL, lines, read
from demo.stack import RawRecord, Stack
from demo.timeline import MARKER
from demo.world import LEDGER, World

TITLE = "personal data and erasure"
PROBLEM = (
    "a log that keeps everything keeps personal data too. A cardholder asks for theirs to be "
    "deleted, and the log cannot be edited: other cases, and the proof of what was done, are in it."
)
DISPUTES = 5
STORES = ("journal", "snapshots")
DEAD = "truso dead, the dead letters as the CLI reads them from the backend"
#: What is said on screen about what stays; from the design's list, checked against the code.
NOT_COVERED = (
    "Outputs. They are not encrypted, and they stay.",
    (
        "Commands that clients sent. They are not encrypted either. On PostgreSQL the erasure "
        "empties those of the case; on Kafka they, and the deleted key itself, stay until "
        "compaction or retention removes them."
    ),
    "Messages already sent to another agent: the merchant's agent still knows of the case.",
    (
        "Blobs, such as the delivery document, and cells in the nodes' local stores: they are not "
        "deleted."
    ),
    (
        "Whoever holds the backend: the keys are stored beside the data. This is erasure, not "
        "confidentiality against them."
    ),
)


def found(records: Iterable[RawRecord], dispute: str) -> dict[str, tuple[int, int, int]]:
    """By store: the raw records, those that name ``dispute``, and those with the marker."""
    count = {store: [0, 0, 0] for store in STORES}
    for r in records:
        count[r.store][0] += 1
        count[r.store][1] += dispute.encode() in r
        count[r.store][2] += MARKER.encode() in r
    return {store: (a, b, c) for store, (a, b, c) in count.items()}


def dead_letters(out: str, dispute: str) -> list[str]:
    """The lines of ``truso dead`` about ``dispute``, without a payload shown."""
    mine = [line for line in out.splitlines() if f'key="{dispute}"' in line]
    return [line.partition(" decrypted=")[0] for line in mine]


def erase(clients: Clients, dispute: str) -> str:
    """Orders the erasure and waits for it; returns what the gateway answered."""
    with clients.as_token("admin") as client:
        try:
            outcome = client.agent("dispute", dispute).erase(wait="processed", timeout_ms=30_000)
        except truso.Rejected as refused:
            return f"refused: {refused.reason}"
    return type(outcome).__name__


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Looks for the cardholder in the backend's own files, erases one dispute, writes to it."""
    ids = clients.open(110, DISPUTES)
    clients.wait_steps(ids, at_rest, "every dispute to end", 60)
    dispute = ids[-1]
    whole = read(stack, [dispute])[dispute]
    readable = sum(MARKER in (r.payload or "") for r in whole)
    report.doing(
        "The fraud service's answer names the cardholder. The dispute type is encrypted, one key "
        f"per dispute. The {stack.backend} records are read with the backend's own tools."
    )
    raw = found(stack.raw_records("dispute"), dispute)
    report.check(
        "the stored records do not show the cardholder",
        source=f"every raw journal and snapshot record of the type, not read through Truso; "
        f"{JOURNAL}, as the control",
        expected=f"the marker in no record, though the decrypted journal of {dispute} has it",
        seen=", ".join(
            f"{store}: marker in {marked} of {total} records ({named} of {dispute})"
            for store, (total, named, marked) in raw.items()
        )
        + f"; decrypted: marker in {readable} records",
        passed=not any(marked for _, _, marked in raw.values()),
        # Every record of the dispute was among those read, and its data was there to be found.
        exercised=readable > 0
        and raw["journal"][1] >= len(whole)
        and all(named > 0 for _, named, _ in raw.values()),
    )

    partitions = clients.partitions(sorted(set(clients.fed)))
    others = [
        i for i, p in partitions.items() if i != dispute and (i in ids or p == partitions[dispute])
    ]
    intact = {i: lines(stack, i) for i in others}
    earlier = len(dead_letters(stack.cli("dead", "dispute"), dispute))
    report.doing(f"{dispute} is erased: its key is deleted, and the log is not rewritten.")
    had_key = stack.has_key("dispute", dispute)
    answer = erase(clients, dispute)
    records = read(stack, [dispute])[dispute]
    # The CLI hides an erased dispute whether or not its key is gone, so the key is looked for too.
    has_key = stack.has_key("dispute", dispute)
    secret = [n for n, r in enumerate(whole) if r.payload]
    hidden = [n for n in secret if n < len(records) and records[n].payload == ERASED]
    opened = [r for r in records if r.payload and r.payload != ERASED]
    last = records[-1].kind
    report.check(
        "after the erasure the key is gone, and the CLI cannot read that dispute's journal",
        source=f"{JOURNAL}; the {stack.backend} key store, read with the backend's own tools",
        expected=f"no key; the {len(whole)} records still there, the {len(secret)} with a payload "
        f"shown as {ERASED}, then one that says Erased",
        seen=f"the order was {answer}; {'the key is STILL THERE' if has_key else 'no key'}; "
        f"{len(records)} records, {len(hidden)} {ERASED}, {len(opened)} readable, the last is "
        f"{last}",
        passed=not has_key
        and len(hidden) == len(secret)
        and not opened
        and last == "Erased"
        and len(records) == len(whole) + 1,
        exercised=readable > 0 and had_key,
    )
    changed = [i for i in others if lines(stack, i) != intact[i]]
    report.check(
        "the other disputes are intact",
        source=JOURNAL,
        expected=f"{len(others)} journals, of its batch and its partition, readable and as before",
        seen=f"{len(others) - len(changed)} equal" + (f"; changed: {changed}" if changed else ""),
        passed=not changed,
        exercised=last == "Erased" and bool(others),
    )

    report.doing("Another payment event arrives for the erased dispute.")
    requests = len(world.calls(disputes=[dispute]))
    outputs = len(clients.outputs("dispute", [dispute])[dispute])
    clients.late_event(dispute)

    def look() -> Look[list[str]]:
        letters = dead_letters(stack.cli("dead", "dispute"), dispute)[earlier:]
        return Look(bool(letters), letters)

    try:
        letters = wait_until(look, "a dead letter of the dispute", 30, DEAD, 1)
    except NotSeen:
        letters = []
    later = read(stack, [dispute])[dispute]
    asked = len(world.calls(disputes=[dispute])) - requests
    still = clients.outputs("dispute", [dispute])[dispute]
    report.check(
        "the late event is set aside as a dead letter, without its content",
        source=f"{DEAD}; {JOURNAL}; {LEDGER}; {LISTING}",
        expected="one dead letter, reason erased, payload of 0 bytes; no new journal record, no "
        "call to anybody, no output",
        seen=f"{letters or 'no dead letter'}; {len(later) - len(records)} new records, {asked} "
        f"calls, {len(still) - outputs} outputs",
        passed=len(letters) == 1
        and "reason=erased" in letters[0]
        and "payload=0 bytes" in letters[0]
        and len(later) == len(records)
        and asked == 0
        and len(still) == outputs,
    )
    report.note("What this erasure does not cover:")
    report.lines([line for text in NOT_COVERED for line in clipped(text)])
    report.note(f"So the gateway still lists {len(still)} outputs of {dispute}.")


def clipped(text: str) -> list[str]:
    """``text`` as an item of a list."""
    return textwrap.wrap(text, 92, initial_indent="* ", subsequent_indent="  ")
