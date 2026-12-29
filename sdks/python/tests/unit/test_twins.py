"""The sync and the async client have the same methods, taking the same arguments."""

import inspect
from typing import Any

import pytest

import truso

PAIRS: list[tuple[type[Any], type[Any]]] = [
    (truso.Client, truso.AsyncClient),
    (truso.Agent, truso.AsyncAgent),
    (truso.AgentType, truso.AsyncAgentType),
    (truso.Pager, truso.AsyncPager),
    (truso.Stream, truso.AsyncStream),
]
# The protocols of the language, and the one name that follows them (``aclosing``).
SYNC_NAMES = {
    "__aenter__": "__enter__",
    "__aexit__": "__exit__",
    "__aiter__": "__iter__",
    "__anext__": "__next__",
    "aclose": "close",
}
# Made by the client only, from a generator of its own kind.
MADE_BY_THE_CLIENT = (truso.Pager, truso.Stream)
AWAITED = {
    truso.Client: {"close", "ready", "__enter__", "__exit__"},
    truso.Agent: {"send", "reply", "erase", "regenerate"},
    truso.AgentType: {"owners"},
    truso.Pager: set(),
    truso.Stream: {"close", "__next__", "__enter__", "__exit__"},
}


def surface(cls: type[Any], skip_init: bool) -> dict[str, tuple[Any, ...]]:
    """The public methods of ``cls`` under their sync names, with what they take and give."""
    found: dict[str, tuple[Any, ...]] = {}
    for name, value in vars(cls).items():
        special = name in SYNC_NAMES or name in SYNC_NAMES.values() or name == "__init__"
        if not inspect.isfunction(value) or (name.startswith("_") and not special):
            continue
        if name == "__init__" and skip_init:
            continue
        signature = inspect.signature(value)
        parameters = [
            (one.name, one.kind, one.default, str(one.annotation).replace("Async", ""))
            for one in signature.parameters.values()
        ]
        returns = str(signature.return_annotation).replace("Async", "")
        found[SYNC_NAMES.get(name, name)] = (*parameters, returns)
    return found


@pytest.mark.parametrize(("sync", "other"), PAIRS, ids=[pair[0].__name__ for pair in PAIRS])
def test_the_twins_have_the_same_public_surface(sync: type[Any], other: type[Any]) -> None:
    skip = sync in MADE_BY_THE_CLIENT
    expected = surface(sync, skip)

    assert expected
    assert surface(other, skip) == expected
    # Attributes that are declared, like a pager's cursor.
    declared = [
        {
            name: str(kind)
            for name, kind in vars(cls).get("__annotations__", {}).items()
            if not name.startswith("_")
        }
        for cls in (sync, other)
    ]
    assert declared[0] == declared[1]


@pytest.mark.parametrize(("sync", "other"), PAIRS, ids=[pair[0].__name__ for pair in PAIRS])
def test_what_does_io_is_awaited(sync: type[Any], other: type[Any]) -> None:
    awaited = {
        SYNC_NAMES.get(name, name)
        for name, value in vars(other).items()
        if inspect.iscoroutinefunction(value) and (name in SYNC_NAMES or not name.startswith("_"))
    }

    assert awaited == AWAITED[sync]


def test_every_public_client_class_has_a_twin() -> None:
    twins = {name for name in truso.__all__ if name.startswith("Async")}

    assert twins == {other.__name__ for _, other in PAIRS}
    assert all(other.__name__ == f"Async{sync.__name__}" for sync, other in PAIRS)
