"""Act 1: the upstream delivers at least once."""

from collections import defaultdict

from demo.checks import Look, Report, wait_until
from demo.clients import LISTING, Clients
from demo.journal import DUPLICATE, JOURNAL, Record, read, refused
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
    shuffled = len(lines) == 2 * count and list(answers) != ids
    good = [i for i in ids if answers[i] == ["accepted", "duplicate"]]
    others = {i: answers[i] for i in ids if i not in good}
    report.check(
        "the second delivery of each event was recognised as a duplicate",
        source=FEEDER,
        expected=f"accepted, then duplicate, for each of {count} events",
        seen=f"{len(good)} of {count}" + (f"; others: {others}" if others else ""),
        passed=len(good) == count,
        exercised=shuffled,
    )

    def opened() -> Look[dict[str, int]]:
        listings = clients.outputs("dispute", ids)
        counts = {
            i: sum(o.payload.get("type") == "opened" for o in listed)
            for i, listed in listings.items()
        }
        # One that was never accepted will not open, and is counted below.
        due = [i for i in ids if "accepted" in answers[i]]
        return Look(all(counts[i] for i in due), counts)

    counts = wait_until(opened, "an 'opened' output from every accepted event", 60, LISTING)
    wrong = {i: n for i, n in counts.items() if n != 1}
    report.check(
        "no chargeback was lost: each opened its case",
        source=LISTING,
        expected=f"{count} disputes with one 'opened' output each",
        seen=f"{count - len(wrong)} of {count}" + (f"; others: {wrong}" if wrong else ""),
        passed=not wrong,
        exercised=shuffled,
    )
    journals = read(stack, ids)
    stopped = [i for i in ids if one_opening(journals[i])]
    odd = {i: refused(journals[i]) for i in ids if i not in stopped}
    report.check(
        "each case was asked to open once: Truso stopped the repeat before the app's code saw it",
        source=JOURNAL,
        expected=f"{count} journals with one opening command received and one refused as "
        f"'{DUPLICATE}'",
        seen=f"{len(stopped)} of {count}" + (f"; others, refused as: {odd}" if odd else ""),
        passed=not odd,
        exercised=shuffled,
    )
    report.note(
        "The app would refuse a second opening of its own accord, so one case each is no proof by "
        "itself. The journal tells the two apart."
    )
    report.note(
        "Limit: a key is remembered per dispute for 24 hours and its last 1024 keys by default."
    )


def one_opening(records: list[Record]) -> bool:
    """Whether the app was handed one ``Open``, and its one repeat was refused by the runtime."""
    openings = [r for r in records if r.kind == "InputReceived" and r.command() == "Open"]
    return len(openings) == 1 and refused(records) == [DUPLICATE]
