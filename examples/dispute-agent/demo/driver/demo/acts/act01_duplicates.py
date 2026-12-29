"""Act 1: the upstream delivers at least once."""

from collections import defaultdict

from demo.checks import Look, Report, wait_until
from demo.clients import LISTING, Clients
from demo.stack import Stack
from demo.world import World

TITLE = "the upstream sends duplicates"
PROBLEM = (
    "the payment system delivers its events at least once. The same chargeback arrives twice, and "
    "not in order. Opening two cases for it is a mistake somebody has to clean up by hand."
)
FEEDER = "the gateway's answer to each send, as the Rust feeder printed it"


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Feeds every chargeback twice, shuffled, with the event's id as the idempotency key."""
    count = clients.size
    ids = clients.ids(10, count)
    report.doing(
        f"The feeder sends {count} chargebacks through the gateway, each one twice, shuffled. The "
        "idempotency key is the payment event's id."
    )
    lines = clients.feed(10, count, "--duplicates", "--shuffle")
    answers = defaultdict(list)
    for line in lines:
        answers[line["dispute_id"]].append(line["outcome"])
    first_seen = list(answers)

    def opened() -> Look[dict[str, int]]:
        listings = clients.outputs("dispute", ids)
        counts = {
            i: sum(o.payload.get("type") == "opened" for o in listed)
            for i, listed in listings.items()
        }
        return Look(all(counts.values()), counts)

    counts = wait_until(opened, "an 'opened' output from every dispute", 60, LISTING)
    wrong = {i: n for i, n in counts.items() if n != 1}
    report.check(
        "each chargeback opened exactly one case",
        source=LISTING,
        expected=f"{count} disputes with one 'opened' output each",
        seen=f"{count - len(wrong)} of {count}" + (f"; others: {wrong}" if wrong else ""),
        passed=not wrong,
        exercised=len(lines) == 2 * count and first_seen != ids,
    )
    good = [i for i in ids if answers[i] == ["accepted", "duplicate"]]
    others = {i: answers[i] for i in ids if i not in good}
    report.check(
        "the second delivery of each event was recognised as a duplicate",
        source=FEEDER,
        expected=f"accepted, then duplicate, for each of {count} events",
        seen=f"{len(good)} of {count}" + (f"; others: {others}" if others else ""),
        passed=len(good) == count,
        exercised=len(lines) == 2 * count and first_seen != ids,
    )
    report.note(
        "Limit: a key is remembered per dispute for 24 hours and its last 1024 keys by default."
    )
