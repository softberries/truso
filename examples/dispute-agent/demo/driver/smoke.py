"""Smoke test of the demo stack: ``DEMO_SCRIPT=smoke.py ./demo.sh <backend> --auto``.

Starts the stack, sends ten chargebacks, waits for each to be opened, has the portal answer the four that wait,
exercises the fault methods of ``Stack`` and stops the stack. Exit code 0 only if every check holds.
"""

import argparse
import sys
import time

from demo.stack import NODES, Stack, StackError

COUNT = 10


def check(ok: bool, label: str, seen: object = "") -> None:
    """Prints the result of one check and stops at the first that does not hold."""
    print(f"{'ok  ' if ok else 'FAIL'} {label}" + (f": {seen}" if seen != "" else ""), flush=True)
    if not ok:
        sys.exit(1)


def replied(stack: Stack, ids: list[str], expected: set[str]) -> set[str]:
    """The disputes whose listing has one ``merchant_replied``, once ``expected`` do."""
    for dispute in expected:
        stack.wait_output("dispute", dispute, "merchant_replied")
    found = set()
    for dispute in ids:
        count = sum(o.get("type") == "merchant_replied" for o in stack.outputs("dispute", dispute))
        if count > 1:
            check(False, f"{dispute}: answered once", count)
        if count:
            found.add(dispute)
    return found


def timed(label: str, started: float) -> None:
    print(f"time {label}: {time.monotonic() - started:.1f} s", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", required=True, choices=("kafka", "postgres"))
    parser.add_argument("--keep", action="store_true")
    args, _ = parser.parse_known_args()
    stack = Stack(args.backend)

    started = time.monotonic()
    stack.up()
    timed("up", started)

    ids = [f"cb-1-{n}" for n in range(COUNT)]
    check(
        not any(stack.outputs("dispute", i) for i in ids), "no output of an earlier run is stored"
    )

    started = time.monotonic()
    sent = stack.feeder("--count", str(COUNT), "--seed", "1")
    accepted = [line for line in sent if line["outcome"] == "accepted"]
    check(len(accepted) == COUNT, "feeder: every event accepted", len(accepted))
    for dispute in ids:
        stack.wait_output("dispute", dispute, "opened")
    check(True, "gateway listing: ten disputes have an 'opened' output")
    timed("feed and open", started)

    # Four of the ten wait for the merchant (amount over the threshold).
    started = time.monotonic()
    first = {line["dispute_id"] for line in stack.portal(ids, reply_to=2)}
    check(len(first) == 2, "portal: asked for two of four open waits, two new replies", first)
    check(replied(stack, ids, first) == first, "gateway listings: exactly those two were answered")
    second = stack.portal(ids, reply_to=4, allow_fewer=True)
    others = {line["dispute_id"] for line in second}
    check(
        len(second) == 2 and not others & first,
        "portal, same ids again, four asked: only the two still open",
        others,
    )
    both = first | others
    check(replied(stack, ids, both) == both, "gateway listings: exactly those four were answered")
    third = stack.portal(ids, reply_to=1, allow_fewer=True)
    check(third == [], "portal, same ids again: no new reply, and it says so", third)
    try:
        stack.portal(ids, reply_to=1)
    except StackError as error:
        check("0 new replies of 1" in str(error), "portal: fewer than asked for is an error")
    else:
        check(False, "portal: fewer than asked for is an error")
    timed("portal", started)

    journal = stack.cli("journal", "dispute", ids[0], "--json")
    # The control of the raw-record check below; the journal itself is not printed.
    check("CARDHOLDER-" in journal, "CLI journal, decrypted, holds the cardholder marker")
    owners = stack.owners("dispute")
    check(set(owners.values()) == set(NODES), "CLI owners: three nodes own dispute", owners)
    records = list(stack.raw_records("dispute"))
    for store in ("journal", "snapshots"):
        held = [r for r in records if r.store == store]
        check(
            any(ids[0].encode() in r for r in held),
            f"raw {store} records name the dispute",
            f"{len(held)} records",
        )
    check(
        not any(b"CARDHOLDER-" in r for r in records),
        "raw backend records do not hold the cardholder marker",
    )
    series = stack.metrics("node-1")
    check(
        any(name.startswith("truso_resident_agents") for name in series),
        "node-1 metrics hold truso_resident_agents",
    )
    check(stack.ledger()["calls"] != [], "world's ledger holds calls")
    check("node starting" in stack.logs("node-1"), "node-1 logs are read")

    stack.kill("node-1")
    started = time.monotonic()
    stack.wait_ready(nodes=("node-2", "node-3"))
    timed("takeover after kill -9 of node-1", started)
    time.sleep(3)
    check(not stack.running("node-1"), "a killed node stays down until it is started")
    stack.start("node-1")
    stack.wait_ready()
    check(stack.running("node-1"), "node-1 is back")

    stack.pause("node-2")
    started = time.monotonic()
    stack.wait_ready(nodes=("node-1", "node-3"))
    timed("takeover after pause of node-2", started)
    stack.unpause("node-2")
    stack.wait_ready()
    check(True, "node-2 rejoined after unpause")

    stack.stop("node-3")
    stack.wipe_state("node-3")
    check(stack.state_files("node-3") == [], "node-3 state volume is empty")
    stack.start("node-3")
    stack.wait_ready()
    check(stack.state_files("node-3") != [], "node-3 state volume is filled again")

    started = time.monotonic()
    for node in NODES:
        stack.stop(node)
    for node in NODES:
        stack.start(node, "v2")
    stack.wait_ready()
    check(all(stack.version(n) == "v2" for n in NODES), "all nodes run v2")
    check("state_version=2" in stack.logs("node-1"), "node-1 log says state version 2")
    timed("upgrade to v2", started)

    if not args.keep:
        stack.down()
        check(not any(stack.running(n) for n in NODES), "down: nodes are stopped")
    print("smoke passed", flush=True)


if __name__ == "__main__":
    main()
