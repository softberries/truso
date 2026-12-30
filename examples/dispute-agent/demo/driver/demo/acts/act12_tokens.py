"""Act 12: who may do what."""

import re
from collections.abc import Callable, Iterable, Mapping

import truso

from demo.acts.act07_timeline import OUT
from demo.checks import EvidenceError, Report
from demo.clients import ASKED, FOUGHT, LISTING, Clients, at_rest
from demo.journal import JOURNAL, read
from demo.stack import NODES, Stack
from demo.timeline import MARKER
from demo.tokens import NAMES
from demo.world import World

TITLE = "who may do what"
PROBLEM = (
    "the back office answers for merchants. Its credential ends up in a script on somebody's "
    "laptop, and must not be able to delete a case, or to read what is none of its business."
)
GATEWAY = "the gateway's answer to each request"
OFFICE = "back-office"
DISPUTES = 10
#: The shape of an API key of Anthropic or OpenAI.
API_KEY = re.compile(r"\bsk-[A-Za-z0-9_-]{20,}")
#: The shape of a token, whoever it belongs to.
TOKEN = re.compile(r"truso_[0-9a-f]{64}")


def attempt(call: Callable[[], object]) -> str:
    """What the gateway answered: the status of a refusal, else what it gave."""
    try:
        given = call()
    except truso.ApiError as error:
        return str(error.status)
    return f"{len(given)} outputs" if isinstance(given, list) else type(given).__name__


def leaks(texts: Mapping[str, str], secrets: Iterable[str]) -> dict[str, list[str]]:
    """Where a secret, anything shaped like a token or an API key, or cardholder data shows: the
    name of the text and what kind it was, never the value."""
    secrets = list(secrets)
    found = {}
    for name, text in texts.items():
        kinds = []
        if any(secret in text for secret in secrets) or TOKEN.search(text):
            kinds.append("a token")
        if API_KEY.search(text):
            kinds.append("an API key")
        if MARKER in text:
            kinds.append("cardholder data")
        if kinds:
            found[name] = kinds
    return found


def all_read(texts: Mapping[str, str], names: Iterable[str]) -> bool:
    """Whether each of the texts was there and held something: an empty one shows nothing."""
    return all(texts.get(name, "").strip() for name in names)


def run(stack: Stack, world: World, clients: Clients, report: Report) -> None:
    """Uses the back office's token for what it is for, and then for what it is not."""
    ids = clients.open(120, DISPUTES)
    steps = clients.wait_steps(ids, at_rest, "every dispute to end or to ask its merchant", 60)
    waiting = [i for i, s in steps.items() if s == ASKED]
    if not waiting:
        raise EvidenceError("no dispute asked its merchant: nothing to show")
    dispute = waiting[0]
    [wait] = [
        o.payload["wait_id"]
        for o in clients.outputs("dispute", [dispute])[dispute]
        if o.payload.get("type") == "needs_merchant"
    ]
    merchant = clients.merchants([dispute])[dispute]
    report.doing(
        f"The token '{OFFICE}' has the roles reply and read on the type dispute. With it: a reply "
        f"to {dispute}."
    )
    with clients.as_token(OFFICE) as office, clients.as_token("admin") as admin:
        case = office.agent("dispute", dispute)
        reply = attempt(lambda: case.reply(wait, {"decision": "fight"}, wait="processed"))
        way = (*ASKED, "merchant_replied", *FOUGHT)
        after = clients.wait_steps([dispute], moved_on, "the reply to take effect", 60)
        report.check(
            "the token does what it is for: its reply was accepted",
            source=f"{GATEWAY}, and {LISTING}",
            expected="Accepted, and the case decided and submitted on the reply",
            seen=f"{reply}; {' '.join(after[dispute])}",
            passed=reply == "Accepted" and after[dispute] == way,
        )

        report.doing(
            f"With the same token: erase {dispute}, send it a command, read the agent {merchant}."
        )
        # The control: what is refused below is there, and answers a token that may.
        control = attempt(lambda: list(admin.agent("merchant", merchant).outputs()))
        erase = attempt(lambda: case.erase(wait="processed"))
        send = attempt(lambda: case.send("Report", wait="processed"))
        peek = attempt(lambda: list(office.agent("merchant", merchant).outputs()))
    records = read(stack, [dispute])[dispute]
    erased = any(r.kind == "Erased" for r in records)
    commanded = any(r.kind == "InputReceived" and r.command() == "Report" for r in records)
    report.check(
        "the token cannot erase the case, nor send it a command",
        source=f"{GATEWAY}, and {JOURNAL}",
        expected="403 and 403, and neither in the dispute's journal",
        seen=f"erase: {erase}, command: {send}; journal: "
        f"{'ERASED' if erased else 'not erased'}, {'a' if commanded else 'no'} command",
        passed=(erase, send) == ("403", "403") and not erased and not commanded,
    )
    report.check(
        "the token cannot read the other agent type",
        source=GATEWAY,
        expected="403, where a token that may read it gets an answer",
        seen=f"{peek}; the token 'admin': {control}",
        passed=peek == "403",
        exercised=control.endswith("outputs"),
    )

    own = {"the driver's output": report.printed()} | stack.printed()
    exports = {f"out/{path.name}": path.read_text() for path in sorted(OUT.glob("*.json"))}
    logs = stack.all_logs()
    texts = logs | own | exports
    # The nodes that serve now: version 2's, once act 10 has run.
    serving = [node if stack.version(node) == "v1" else f"{node}-v2" for node in NODES]
    tokens = [stack.token(name) for name in NAMES]
    found = leaks(texts, tokens)
    # Act 7 of this run writes it; one from an earlier run says nothing about this one.
    export = f"out/timeline-{stack.backend}.json"
    fresh = 7 in report.finished
    watched = (*serving, "gateway", "world", *own, export)
    report.check(
        "no token and no cardholder data in the logs, the clients' output or the export",
        source="the logs of every container; what the driver, the feeder and the portal printed up "
        "to here; the files in out/",
        expected=f"none of the run's {len(tokens)} tokens, nothing shaped like one or "
        "like an API key, no cardholder marker",
        seen=f"{sum(text.count(chr(10)) for text in texts.values())} lines of {len(texts)} "
        f"sources searched, {'with' if fresh and export in exports else 'WITHOUT'} the export of this "
        f"run; found: {found or 'nothing'}",
        passed=not found,
        exercised=fresh and all_read(texts, watched),
    )
    report.note(
        "Not searched: the CLI's journal output, which is decrypted on purpose and which the driver "
        "keeps to itself. The API key of a real LLM is not known to the driver: it looks for the "
        "shape sk-..., so a key of another shape would not be found."
    )
    report.note(
        "Limit: a token's scope is agent types, not agents. This one can reply for the disputes of "
        "every merchant; there is no scope per merchant."
    )


def moved_on(steps: tuple[str, ...]) -> bool:
    """Whether the reply has run its course, or the case has ended some other way."""
    return at_rest(steps) and steps != ASKED
