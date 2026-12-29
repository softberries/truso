"""The streams of both clients against a real gateway and node.

What the gateway sends is what its own tests show, in
``crates/truso-gateway/tests/read.rs``. Every wait here has a bound: a stream
that yields nothing fails its test (see ``tests/bounded.py``).
"""

import asyncio
import itertools
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
import pytest_asyncio
from bounded import SECONDS, call, close, items, pull, within
from conftest import Clients, Env
from forwarding import Tap, Watch, until

import truso

pytestmark = pytest.mark.asyncio

ADD_1 = {"Add": {"amount": 1}}
LONG = 120_000


@pytest_asyncio.fixture
async def watch(clients: Clients) -> AsyncIterator[Watch]:
    made = Watch(clients.kind)
    yield made
    await made.close()


async def take(stream: Any, count: int) -> list[Any]:
    return [await within(pull(stream)) for _ in range(count)]


async def read_until(stream: Any, done: Callable[[Any], bool], pending: Any = None) -> list[Any]:
    """The items up to the first that is ``done``, all of them within one bound."""

    async def read() -> list[Any]:
        got = [await (pending or pull(stream))]
        while not done(got[-1]):
            got.append(await pull(stream))
        return got

    return list(await within(read()))


def output_from(seq: int) -> Callable[[Any], bool]:
    return lambda item: isinstance(item, truso.Output) and item.seq >= seq


async def add(agent: Any) -> int:
    """Adds 1 to the counter and returns the seq of its output."""
    outcome = await call(agent.send, ADD_1, wait="output", timeout_ms=LONG)
    assert isinstance(outcome, truso.Accepted) and outcome.output is not None
    seq: int = outcome.output.seq
    return seq


def counter(clients: Clients, agent_id: str, env: Env | None = None, **kwargs: Any) -> Any:
    env = env or clients.env
    return clients(env=env, **kwargs).agent(env.types["counter"], agent_id)


def values(got: list[Any]) -> list[Any]:
    """The counter's value of each output; a gap as it is."""
    return [
        (item.payload or {}).get("value") if isinstance(item, truso.Output) else item
        for item in got
    ]


async def restart_gateway(env: Env) -> None:
    await call(env.stop_gateway)
    await call(env.start_gateway)


async def test_stream_yields_new_outputs_in_order(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    agent = counter(clients, agent_id)
    await add(agent)
    stream = counter(clients, agent_id, http=watch.http).stream()
    first = pull(stream)
    await watch.opened()

    sent = [await add(agent) for _ in range(3)]

    got = [await within(first), *await take(stream, 2)]
    assert [out.seq for out in got] == sent
    assert [out.payload for out in got] == [{"value": 2}, {"value": 3}, {"value": 4}]
    await close(stream)


async def test_stream_resumes_after_gateway_restart_without_loss_or_repeat(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    env = clients.env
    agent = counter(clients, agent_id)
    stream = counter(clients, agent_id, http=watch.http).stream()
    first = pull(stream)
    await watch.opened()
    await add(agent)
    await add(agent)
    got = [await within(first), await within(pull(stream))]

    # Commands stored while no node runs are processed once the gateway is gone.
    await call(env.stop_node)
    try:
        for _ in range(3):
            await call(agent.send, ADD_1)
        await call(env.stop_gateway)
        await call(env.start_node)
    finally:
        await call(env.start_node)
        await call(env.start_gateway)

    # One made after the stream is back arrives; until then, send more.
    pending = pull(stream)
    last = 0
    deadline = time.monotonic() + SECONDS
    while not last:
        assert time.monotonic() < deadline, "timed out"
        if watch.streams >= 2:
            last = await add(agent)
        else:
            await asyncio.sleep(0.05)
    got += await read_until(stream, output_from(last), pending)
    # And two more, so that there are neighbours after the reconnect.
    for _ in range(2):
        last = await add(agent)
    got += await read_until(stream, output_from(last))

    outputs = [item for item in got if isinstance(item, truso.Output)]
    seqs = [out.seq for out in outputs]
    assert seqs == sorted(set(seqs)), "none twice, in order"
    assert [getattr(item, "payload", item) for item in got[:2]] == [{"value": 1}, {"value": 2}]
    # The counter adds 1 each time: only a gap may stand where a value is skipped.
    for earlier, later in itertools.pairwise(got):
        if isinstance(earlier, truso.Output) and isinstance(later, truso.Output):
            assert values([later]) == [values([earlier])[0] + 1], values(got)
    await close(stream)


async def test_stream_disconnected_before_its_first_output_yields_gap(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    stream = counter(clients, agent_id, http=watch.http).stream()
    first = pull(stream)
    await watch.opened()

    await restart_gateway(clients.env)

    assert await within(first) == truso.Gap()
    await close(stream)


async def test_type_stream_yields_gap_after_reconnect(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    env = clients.env
    stream = clients(http=watch.http).type(env.types["counter"]).stream()
    pending = pull(stream)
    await watch.opened()

    await restart_gateway(env)

    # Outputs of the type from before the restart may come first.
    await read_until(stream, lambda item: isinstance(item, truso.Gap), pending)
    pending = pull(stream)
    await watch.opened(2)
    sent = await add(counter(clients, agent_id))
    mine = await read_until(
        stream,
        lambda item: isinstance(item, truso.Output) and item.agent_id == agent_id,
        pending,
    )
    assert mine[-1].seq == sent
    await close(stream)


async def test_follow_yields_history_then_live(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    agent = counter(clients, agent_id)
    history = [await add(agent) for _ in range(3)]
    stream = counter(clients, agent_id, http=watch.http).follow()

    got = await take(stream, 3)
    pending = pull(stream)
    await watch.opened()
    live = [await add(agent) for _ in range(2)]
    got += [await within(pending), await within(pull(stream))]

    assert [out.seq for out in got] == history + live
    await close(stream)


async def test_follow_on_an_agent_without_outputs_gets_the_first_one(
    clients: Clients, watch: Watch, agent_id: str
) -> None:
    stream = counter(clients, agent_id, http=watch.http).follow()
    first = pull(stream)
    await watch.opened()

    sent = await add(counter(clients, agent_id))

    assert (await within(first)).seq == sent
    await close(stream)


COMMANDS = 200
RESTART_AT = (60, 130)


async def test_follow_is_complete_under_restart_and_gap(
    clients: Clients, watch: Watch, small_env: Env, agent_id: str
) -> None:
    env = small_env
    writer = counter(clients, agent_id, env=env)
    stream = counter(clients, agent_id, env=env, http=watch.http).follow()
    sent = 0

    async def write() -> None:
        nonlocal sent
        for number in range(COMMANDS):
            if number == COMMANDS - 1:
                # So that the end is not read from a page before the last reconnect.
                await watch.opened(1 + len(RESTART_AT))
            while True:
                try:
                    await call(writer.send, ADD_1, idempotency_key=f"add-{number}")
                    break
                except (truso.TransportError, truso.NotReady, truso.StorageUnavailable):
                    await asyncio.sleep(0.05)
            sent = number + 1

    async def restart() -> None:
        for streams, at in enumerate(RESTART_AT, 1):
            await until(lambda at=at: sent >= at)
            # Each restart ends an open stream.
            await watch.opened(streams)
            await restart_gateway(env)

    async def read() -> list[int]:
        seqs: list[int] = []
        while True:
            out = await pull(stream)
            seqs.append(out.seq)
            # The counter's last value: every command was applied once.
            if out.payload["value"] == COMMANDS:
                return seqs

    tasks = [asyncio.ensure_future(part) for part in (write(), restart(), read())]
    try:
        _, _, seqs = await within(asyncio.gather(*tasks), 3 * SECONDS)
    finally:
        for task in tasks:
            task.cancel()
    await close(stream)

    assert watch.streams >= 1 + len(RESTART_AT), "it did not reconnect after each restart"
    listed = [out.seq for out in await items(writer.outputs())]
    assert len(listed) == COMMANDS
    assert all(earlier < later for earlier, later in itertools.pairwise(seqs))
    assert seqs == listed, f"missing {sorted(set(listed) - set(seqs))}"


@pytest_asyncio.fixture
async def tap(env: Env) -> AsyncIterator[Tap]:
    made = Tap(env.base_url)
    await made.start()
    yield made
    await made.close()


def through(clients: Clients, tap: Tap, watch: Watch, agent_id: str) -> Any:
    made: Any = truso.Client if clients.kind == "sync" else truso.AsyncClient
    client = made(tap.url, clients.env.tokens["all"], http=watch.http)
    return client.agent(clients.env.types["counter"], agent_id)


@pytest.mark.parametrize("method", ["stream", "follow"])
async def test_breaking_out_closes_the_connection(
    clients: Clients, tap: Tap, watch: Watch, agent_id: str, method: str
) -> None:
    agent = counter(clients, agent_id)
    stream = getattr(through(clients, tap, watch, agent_id), method)()
    first = pull(stream)
    await watch.opened()
    await add(agent)
    await within(first)
    assert tap.closed_by_client == 0

    await close(stream)

    await until(lambda: tap.closed_by_client == 1, 10)
    asked = watch.requests
    await add(agent)
    await asyncio.sleep(2)
    assert watch.requests == asked


async def test_stream_replays_what_it_missed_when_only_its_connection_is_cut(
    clients: Clients, tap: Tap, watch: Watch, agent_id: str
) -> None:
    agent = counter(clients, agent_id)
    stream = through(clients, tap, watch, agent_id).stream()
    first = pull(stream)
    await watch.opened()
    await add(agent)
    await add(agent)
    got = [await within(first), *await take(stream, 1)]

    tap.cut()
    pending = pull(stream)
    # Made while the client has no connection; the gateway stays up.
    missed = [await add(agent) for _ in range(3)]
    assert watch.streams == 1
    tap.restore()
    await watch.opened(2)
    missed.append(await add(agent))

    got += await read_until(stream, output_from(missed[-1]), pending)

    # No gap, nothing lost and nothing twice.
    assert values(got) == [1, 2, 3, 4, 5, 6]
    assert [out.seq for out in got[2:]] == missed
    await close(stream)


async def test_async_cancel_closes_the_connection(env: Env, tap: Tap, agent_id: str) -> None:
    watch = Watch("async")
    client = truso.AsyncClient(tap.url, env.tokens["all"], http=watch.http)
    stream = client.agent(env.types["counter"], agent_id).stream()

    async def read() -> None:
        async for _ in stream:
            pass

    reading = asyncio.ensure_future(read())
    try:
        await watch.opened()
        reading.cancel()
        with pytest.raises(asyncio.CancelledError):
            await within(reading)

        await until(lambda: tap.closed_by_client == 1, 10)
        asked = watch.requests
        await asyncio.sleep(2)
        assert watch.requests == asked
    finally:
        await watch.close()


async def test_stream_with_reader_token_only(clients: Clients, watch: Watch, agent_id: str) -> None:
    stream = counter(clients, agent_id, token="reader", http=watch.http).stream()
    first = pull(stream)
    await watch.opened()

    sent = await add(counter(clients, agent_id))

    assert (await within(first)).seq == sent
    await close(stream)


@pytest.mark.parametrize("method", ["stream", "follow"])
async def test_stream_forbidden_raises_not_reconnects(
    clients: Clients, watch: Watch, agent_id: str, method: str
) -> None:
    agent = counter(clients, agent_id, token="sender", http=watch.http)

    with pytest.raises(truso.Forbidden):
        await within(pull(getattr(agent, method)()))

    assert watch.requests == 1
