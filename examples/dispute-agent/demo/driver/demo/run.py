"""Runs the acts in order and reports."""

import os
import sys
import time
import traceback
from collections.abc import Callable
from typing import TypeVar

import httpx

from demo.acts import ACTS
from demo.checks import EvidenceError, Report
from demo.clients import Clients
from demo.narrate import Narrator
from demo.stack import Stack
from demo.world import World

T = TypeVar("T")


def chosen() -> list[int]:
    """The acts to run: all, or those in ``DEMO_ACTS`` (``2,4``), for developing one."""
    text = os.environ.get("DEMO_ACTS")
    acts = sorted({int(number) for number in text.split(",")}) if text else sorted(ACTS)
    unknown = [act for act in acts if act not in ACTS]
    if unknown:
        raise ValueError(f"DEMO_ACTS names no such act: {unknown}")
    return acts


def mixed(llm: str) -> bool:
    """``DEMO_LLM_MIXED``: whether the scripted LLM is to give some answers the app cannot use."""
    wanted = os.environ.get("DEMO_LLM_MIXED") == "1"
    if wanted and llm != "scripted":
        raise ValueError("DEMO_LLM_MIXED is for the scripted LLM only")
    return wanted


def planned(acts: list[int], size: int) -> int:
    """How many chargebacks the acts send, ``size`` of them act 1: more if act 3 has to repeat its
    fault, an act its batch (``Clients.open_waiting``), or if act 6 has no earlier act's to use."""
    return sum(size if act == 1 else ACTS[act].DISPUTES for act in acts)


def tidy(stack: Stack, world: World, narrator: Narrator) -> None:
    """Undoes the faults an act left when it was cut short, for whoever looks into the stack."""

    def attempt(what: str, undo: Callable[[], T], nothing: T) -> T:
        try:
            return undo()
        except (EvidenceError, httpx.HTTPError) as error:
            narrator.note(f"{what} could not be put right again: {error}")
            return nothing

    # One that fails does not keep the other from being tried.
    released = attempt("the held calls", world.release, 0)
    mended = attempt("the nodes", stack.mend, [])
    if released or mended:
        narrator.note(f"put right again: {released} held calls, nodes {mended or 'none'}")


def asked(world: World, clients: Clients) -> str:
    """How many LLM requests that took, if ``world`` was the LLM."""
    if not clients.scripted:
        return ""
    try:
        return f"; LLM requests that world received: {world.counts().get('llm', 0)}"
    except (EvidenceError, httpx.HTTPError) as error:
        return f"; world's ledger could not be read: {error}"


def run_acts(stack: Stack, llm: str, big: bool, narrator: Narrator) -> Report:
    """Runs the chosen acts on a stack that is up. An act that cannot go on ends the run: it may
    have left the stack broken for the next one."""
    acts = chosen()
    report = Report(narrator, acts)
    world = World(stack)
    clients = Clients(stack, llm, big)
    narrator.note(
        f"Model: {stack.model()}. The {len(acts)} acts send {planned(acts, clients.size)} "
        "chargebacks, or more if a fault or a batch has to be repeated. Each takes an LLM call, or "
        "more after a fault; act 9 adds some of its own."
    )
    if not clients.scripted:
        narrator.note(
            "The model is a real one, so what it answers is not known beforehand: how many "
            "disputes are fought is its choice, and a case it gives no usable answer for is left "
            "to a person. So is one it does not answer in time, slow or over its rate "
            "limit. Its calls are not counted by anybody outside Truso; checks that rest on Truso's "
            "own record of them say so."
        )
    started = time.monotonic()
    try:
        if mixed(llm):
            stack.control("llm", {"mode": "mixed"})
            narrator.note(
                "Test: by the last digit of its number, the model answers a dispute's assessment "
                "with text (0), 90 s late, which is too late (1), with a refusal (3), "
                "with text after 3 s (6), or after 3 s (8)."
            )
        for number in acts:
            act = ACTS[number]
            report.begin(number, act.TITLE, act.PROBLEM)
            act.run(stack, world, clients, report)
            report.finish()
    # Whatever stopped the act, the run must say so and fail.
    except Exception as error:  # noqa: BLE001
        report.abort(error)
        if not isinstance(error, EvidenceError):
            traceback.print_exc(file=sys.stderr)
    finally:
        clients.close()
        tidy(stack, world, narrator)
    seconds = time.monotonic() - started
    report.table(f"Checks on {stack.backend}, LLM: {llm}{', mixed' if mixed(llm) else ''}")
    narrator.note(f"{len(acts)} acts in {seconds:.0f} s, without starting and removing the stack")
    narrator.note(f"{len(clients.fed)} chargebacks sent{asked(world, clients)}")
    if len(acts) < len(ACTS):
        narrator.note(f"only these acts were asked for: {acts}")
    return report
