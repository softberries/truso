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


def run_acts(stack: Stack, llm: str, big: bool, narrator: Narrator) -> Report:
    """Runs the chosen acts on a stack that is up. An act that cannot go on ends the run: it may
    have left the stack broken for the next one."""
    acts = chosen()
    report = Report(narrator, acts)
    world = World(stack)
    clients = Clients(stack, llm, big)
    started = time.monotonic()
    try:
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
    report.table(f"Checks on {stack.backend}, LLM: {llm}")
    narrator.note(f"{len(acts)} acts in {seconds:.0f} s, without starting and removing the stack")
    if len(acts) < len(ACTS):
        narrator.note(f"only these acts were asked for: {acts}")
    return report
