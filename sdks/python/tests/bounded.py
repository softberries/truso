"""Waits that fail a test instead of hanging it.

A blocking call cannot be cancelled. ``asyncio.to_thread`` runs it on the loop's
executor, which the loop waits for when it shuts down, so a timeout around it
does not end the test run. Here it runs on a daemon thread of its own, which is
left behind if its test gives up on it.

An async wait is bounded by cancelling it, which needs it to suspend now and
then: a scripted transport has to yield to the loop.
"""

import asyncio
import inspect
import threading
from collections.abc import Callable
from contextlib import suppress
from typing import Any

# One item of a stream; a loaded machine with a fresh container stays well below it.
SECONDS = 60.0
# One call: above the longest wait a command of the tests asks the gateway for.
CALL_SECONDS = 180.0

END = object()
"""What :func:`pull` gives for a stream that has ended."""


def in_thread(function: Callable[[], Any]) -> "asyncio.Future[Any]":
    """What ``function`` returns or raises, run on a daemon thread.

    Nothing of the thread refers to ``function`` once the future is done.
    """
    loop = asyncio.get_running_loop()
    future: asyncio.Future[Any] = loop.create_future()
    held = [function]
    del function

    def settle(result: Any, error: Exception | None) -> None:
        if future.done():
            return
        if error is None:
            future.set_result(result)
        else:
            future.set_exception(error)

    def work() -> None:
        running = held.pop()
        result, failure = None, None
        try:
            result = running()
        except Exception as error:  # noqa: BLE001 - handed to whoever waits
            failure = error
        del running
        # The loop is closed if its test gave up long ago.
        with suppress(RuntimeError):
            loop.call_soon_threadsafe(settle, result, failure)

    threading.Thread(target=work, daemon=True).start()
    return future


def pull(stream: Any) -> "asyncio.Future[Any]":
    """Asks a stream of either kind for its next item, or :data:`END`.

    Await it with :func:`within`.
    """
    if not hasattr(stream, "__anext__"):
        return in_thread(lambda: next(stream, END))

    async def following() -> Any:
        try:
            return await stream.__anext__()
        except StopAsyncIteration:
            return END

    return asyncio.ensure_future(following())


async def close(stream: Any, seconds: float = SECONDS) -> None:
    """Closes a stream of either kind."""
    if hasattr(stream, "aclose"):
        await within(stream.aclose(), seconds)
    else:
        await within(in_thread(stream.close), seconds)


async def within(awaitable: Any, seconds: float = SECONDS) -> Any:
    return await asyncio.wait_for(awaitable, seconds)


async def call(function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Calls a method of either client; a sync one on a thread, which has no event loop."""
    if inspect.iscoroutinefunction(function):
        return await within(function(*args, **kwargs), CALL_SECONDS)
    return await within(in_thread(lambda: function(*args, **kwargs)), CALL_SECONDS)


async def items(pager: Any) -> list[Any]:
    """Every item of either pager."""
    if hasattr(pager, "__aiter__"):

        async def read() -> list[Any]:
            return [item async for item in pager]

        return list(await within(read(), CALL_SECONDS))
    return list(await within(in_thread(lambda: list(pager)), CALL_SECONDS))


async def pages(pager: Any) -> list[Any]:
    """Every page of either pager."""
    if hasattr(pager, "__aiter__"):

        async def read() -> list[Any]:
            return [page async for page in pager.pages()]

        return list(await within(read(), CALL_SECONDS))
    return list(await within(in_thread(lambda: list(pager.pages())), CALL_SECONDS))
