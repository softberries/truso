"""Attempts to break what the SDK promises, against a real gateway and node.

A command sent with a key is applied once however often it is retried, ``erase``
and ``regenerate`` are never repeated, a repeated reply says that it was one, and
nothing that is printed or logged holds a secret.

The cuts are made by a transport of the test's own: it lets the request reach the
gateway, reads the answer, which shows that the command is stored, and then
raises what a lost connection raises.
"""

import asyncio
import logging
import traceback
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import pytest_asyncio
from bounded import SECONDS, call, close, items, pull, within
from conftest import Clients, Env, body_limit
from forwarding import Tap, until

import truso

pytestmark = pytest.mark.asyncio

ADD_1 = {"Add": {"amount": 1}}
ADD_0 = {"Add": {"amount": 0}}
LONG = 120_000


class Faults:
    """What a client sent, and what is done to it on the way."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.drops = 0
        """How many of the next answers below 500 are lost after the gateway gave them."""
        self.lost: list[int] = []
        """The statuses of the answers that were lost."""
        self.instead: list[httpx.Response | type[httpx.RequestError]] = []
        """What the next requests get without reaching the gateway."""

    @property
    def keys(self) -> list[str]:
        sent = (request.headers.get("Idempotency-Key") for request in self.requests)
        return [key for key in sent if key is not None]

    def failure(self, cause: type[httpx.RequestError], request: httpx.Request) -> Exception:
        # With what the request holds in its message, which the SDK must not pass on.
        return cause(
            f"{request.headers.get('Authorization')} {request.url} {request.content[:200]!r}",
            request=request,
        )

    def before(self, request: httpx.Request) -> httpx.Response | None:
        self.requests.append(request)
        if not self.instead:
            return None
        step = self.instead.pop(0)
        if isinstance(step, httpx.Response):
            return step
        raise self.failure(step, request)

    def after(self, request: httpx.Request, response: httpx.Response) -> None:
        if self.drops:
            self.drops -= 1
            self.lost.append(response.status_code)
            raise self.failure(httpx.ReadError, request)


class SyncFaults(httpx.BaseTransport):
    def __init__(self, faults: Faults) -> None:
        self.faults = faults
        self.inner = httpx.HTTPTransport()

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        instead = self.faults.before(request)
        if instead is not None:
            return instead
        response = self.inner.handle_request(request)
        if self.faults.drops and response.status_code < 500:
            response.read()
            response.close()
            self.faults.after(request, response)
        return response

    def close(self) -> None:
        self.inner.close()


class AsyncFaults(httpx.AsyncBaseTransport):
    def __init__(self, faults: Faults) -> None:
        self.faults = faults
        self.inner = httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        instead = self.faults.before(request)
        if instead is not None:
            return instead
        response = await self.inner.handle_async_request(request)
        if self.faults.drops and response.status_code < 500:
            await response.aread()
            await response.aclose()
            self.faults.after(request, response)
        return response

    async def aclose(self) -> None:
        await self.inner.aclose()


Faulty = Callable[..., tuple[Any, Faults]]


@pytest_asyncio.fixture
async def faulty(clients: Clients) -> AsyncIterator[Faulty]:
    """Makes a client of the kind under test whose transport is a :class:`Faults`."""
    made: list[Any] = []

    def make(
        token: str | None = "all", *, url: str | None = None, **kwargs: Any
    ) -> tuple[Any, Faults]:
        faults = Faults()
        http: Any
        client: Any
        if clients.kind == "sync":
            http = httpx.Client(transport=SyncFaults(faults))
            client = truso.Client
        else:
            http = httpx.AsyncClient(transport=AsyncFaults(faults))
            client = truso.AsyncClient
        made.append(http)
        secret = None if token is None else clients.env.tokens.get(token, token)
        return client(url or clients.env.base_url, secret, http=http, **kwargs), faults

    yield make
    for http in made:
        await call(http.close if clients.kind == "sync" else http.aclose)


WORKERS = 8
COMMANDS = 50
# Of all commands of all workers: when they are this far, this is done.
RESTARTS = (
    (50, "restart-gateway"),
    (110, "stop-node"),
    (170, "restart-gateway"),
    (230, "start-node"),
    (290, "restart-gateway"),
)


def drops_for(number: int) -> int:
    """How many answers of the command of that number are lost."""
    if number % 5 == 0:
        return 1  # One retry of the SDK gets through.
    if number % 10 == 3:
        return 4  # All attempts: the call fails and the test repeats it.
    return 0


async def test_sends_with_retries_through_restarts_are_applied_once(
    clients: Clients, faulty: Faulty, env: Env
) -> None:
    ids = [uuid.uuid4().hex for _ in range(WORKERS)]
    made = [faulty() for _ in ids]
    agents = [
        client.agent(env.types["counter"], id) for (client, _), id in zip(made, ids, strict=True)
    ]
    sent = 0
    raised: list[truso.TrusoError] = []
    restarted_at: list[int] = []

    async def work(agent: Any, faults: Faults) -> None:
        nonlocal sent
        for number in range(COMMANDS):
            faults.drops = drops_for(number)
            key: str | None = None
            while True:
                lost_before = len(faults.lost)
                try:
                    # The first call has the key the SDK makes.
                    await call(agent.send, ADD_1, idempotency_key=key)
                    break
                except (truso.TransportError, truso.ApiError) as error:
                    # Only these say that nothing was stored, and not if an earlier
                    # attempt of the call lost the answer to a stored command.
                    assert error.maybe_stored or (
                        isinstance(error, truso.NotReady | truso.Overloaded)
                        and len(faults.lost) == lost_before
                    ), error
                    raised.append(error)
                    assert error.idempotency_key is not None
                    key = error.idempotency_key
                    await asyncio.sleep(0.05)
            sent += 1

    async def restart() -> None:
        for at, what in RESTARTS:
            await until(lambda at=at: sent >= at)
            restarted_at.append(sent)
            if what == "stop-node":
                await call(env.stop_node)
            elif what == "start-node":
                await call(env.start_node)
            else:
                await call(env.stop_gateway)
                await call(env.start_gateway)

    tasks = [
        asyncio.ensure_future(work(agent, faults))
        for agent, (_, faults) in zip(agents, made, strict=True)
    ]
    tasks.append(asyncio.ensure_future(restart()))
    try:
        await within(asyncio.gather(*tasks), 4 * SECONDS)
    finally:
        for task in tasks:
            task.cancel()
        await call(env.start_node)
        await call(env.start_gateway)

    lost = [status for _, faults in made for status in faults.lost]
    attempts = sum(len(faults.requests) for _, faults in made)
    print(
        f"{clients.kind}: {attempts} attempts, {len(lost)} answers lost after storing, "
        f"{len(raised)} calls raised, restarts at {restarted_at}"
    )
    # Every planned cut was made, on a command the gateway said it had stored.
    cuts = WORKERS * sum(drops_for(n) for n in range(COMMANDS))
    assert lost == [202] * cuts
    # One attempt for each command and one for each cut; the rest met a restart.
    assert attempts > WORKERS * COMMANDS + cuts, "no restart disrupted a request"
    assert max(restarted_at) < WORKERS * COMMANDS

    finals = []
    for agent, (_, faults) in zip(agents, made, strict=True):
        faults.drops = 0
        # Processed after every command before it: its output is the last.
        outcome = await call(agent.send, ADD_0, wait="output", timeout_ms=LONG)
        assert isinstance(outcome, truso.Accepted) and outcome.output is not None
        finals.append((outcome.output.payload or {})["value"])
    assert finals == [COMMANDS] * WORKERS
    for agent in agents:
        values = [(out.payload or {})["value"] for out in await items(agent.outputs())]
        assert values == [*range(1, COMMANDS + 1), COMMANDS]


@pytest.mark.parametrize("method", ["erase", "regenerate"])
async def test_erase_is_not_repeated_after_a_cut_connection(
    clients: Clients, faulty: Faulty, env: Env, agent_id: str, method: str
) -> None:
    client, faults = faulty(max_retries=10)
    agent = client.agent(env.types["sealed"], agent_id)
    await call(agent.send, ADD_1, wait="processed", timeout_ms=LONG)
    before = len(faults.requests)
    faults.drops = 1

    with pytest.raises(truso.TransportError) as raised:
        await call(getattr(agent, method))

    assert len(faults.requests) - before == 1
    assert faults.lost == [202]
    assert raised.value.maybe_stored is True
    if method == "erase":
        # It was stored: the agent takes no more commands.
        later = await call(agent.send, ADD_1, wait="processed", timeout_ms=3_000)
        assert isinstance(later, truso.Pending) and later.seq is None


async def asked_wait(agent: Any, question: str) -> str:
    """Has the clerk open a wait and returns its id."""
    asked = await call(agent.send, {"Ask": question}, wait="output", timeout_ms=LONG)
    assert isinstance(asked, truso.Accepted) and asked.output is not None
    wait: str = (asked.output.payload or {})["wait"]
    return wait


async def test_reply_repeated_after_success_raises_wait_not_open_after_retry(
    faulty: Faulty, env: Env, agent_id: str
) -> None:
    client, faults = faulty()
    agent = client.agent(env.types["clerk"], agent_id)
    wait = await asked_wait(agent, "sure?")
    before = len(faults.requests)
    faults.drops = 1

    with pytest.raises(truso.WaitNotOpen) as raised:
        await call(agent.reply, wait, "yes", wait="processed", timeout_ms=LONG)

    assert raised.value.after_retry is True
    assert raised.value.maybe_stored is True
    # The first attempt was accepted, and the second was the same command.
    assert faults.lost == [200]
    first, second = faults.requests[before:]
    assert first.headers["Idempotency-Key"] == second.headers["Idempotency-Key"]
    answers = [out.payload for out in await items(agent.outputs())]
    assert answers.count({"answered": "yes"}) == 1


AGENT = "SENTINEL-AGENT"
WAIT = "SENTINEL-WAIT"
CURSOR = "SENTINEL-CURSOR"
MARKER = "SENTINEL-PAYLOAD"
STRANGER = "SENTINEL-TOKEN"
MESSAGE = "SENTINEL-MESSAGE"


def answer(status: int, code: str) -> httpx.Response:
    """An error no healthy gateway gives on demand, its message a secret."""
    value = {"error": {"code": code, "message": MESSAGE}}
    return httpx.Response(status, json=value, headers={"Retry-After": "0"})


class Seen:
    """Everything a caller could print."""

    def __init__(self) -> None:
        self.texts: list[str] = []
        self.errors: set[type[BaseException]] = set()
        self.keys: set[str] = set()
        """The idempotency keys the errors hold."""

    def value(self, *values: Any) -> None:
        for value in values:
            self.texts += [repr(value), str(value), f"{value}", repr([value])]

    async def error(
        self, expected: type[BaseException], function: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Any:
        try:
            await call(function, *args, **kwargs)
        except expected as raised:
            assert type(raised) is expected
            self.value(raised)
            self.texts += ["".join(traceback.format_exception(raised)), repr(raised.args)]
            key = getattr(raised, "idempotency_key", None)
            if key is not None:
                self.keys.add(key)
            self.errors.add(expected)
            return raised
        raise AssertionError(f"{expected.__name__} was not raised")


async def first_item(stream: Any) -> Any:
    return await within(pull(stream))


def subclasses(of: type[truso.TrusoError]) -> set[type[BaseException]]:
    found: set[type[BaseException]] = {of}
    for sub in of.__subclasses__():
        found |= subclasses(sub)
    return found


async def test_token_never_appears(
    clients: Clients, faulty: Faulty, env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    for name in (None, "truso", "httpx", "httpcore"):
        caplog.set_level(logging.DEBUG, logger=name)
    seen = Seen()
    agent_id = f"{AGENT}-{uuid.uuid4().hex}"
    made: list[Faults] = []

    def client_of(token: str | None = "all", **kwargs: Any) -> tuple[Any, Faults]:
        client, faults = faulty(token, **kwargs)
        made.append(faults)
        seen.value(client)
        return client, faults

    client, faults = client_of()
    counter = client.agent(env.types["counter"], agent_id)
    clerk = client.agent(env.types["clerk"], agent_id)
    kind = client.type(env.types["counter"])
    seen.value(counter, clerk, kind)

    # Outcomes, the retried one among them.
    faults.drops = 1
    duplicate = await call(counter.send, ADD_1, wait="processed", timeout_ms=LONG)
    assert isinstance(duplicate, truso.Duplicate) and duplicate.after_retry
    accepted = await call(counter.send, ADD_1, wait="output", timeout_ms=LONG)
    stored = await call(counter.send, {"Add": {"amount": 1, "note": MARKER}})
    idle = client.agent(env.types["idle"], agent_id)
    pending = await call(idle.send, {"note": MARKER}, wait="processed", timeout_ms=100)
    assert [type(one) for one in (accepted, stored, pending)] == [
        truso.Accepted,
        truso.Stored,
        truso.Pending,
    ]
    wait_id = await asked_wait(clerk, MARKER)
    replied = await call(clerk.reply, wait_id, MARKER, wait="output", timeout_ms=LONG)
    seen.value(duplicate, accepted, accepted.output, stored, pending, replied, replied.output)

    # Listings: pagers, pages and what is in them.
    pager = counter.outputs(limit=1)
    for listing in (pager, counter.journal(), clerk.journal(), kind.dead(limit=1)):
        seen.value(listing)
        found = await items(listing)
        seen.value(listing, *found)
    assert pager.cursor
    cursors = [pager.cursor]
    seen.value(await call(kind.owners))

    # Every error class, the gateway's own first.
    await seen.error(truso.BadRequest, items, counter.outputs(cursor=CURSOR))
    for token in (None, STRANGER):
        other, _ = client_of(token)
        await seen.error(truso.Unauthorized, other.agent(env.types["counter"], agent_id).send, 1)
    for token in ("reader", "elsewhere"):
        other, _ = client_of(token)
        await seen.error(truso.Forbidden, other.agent(env.types["counter"], agent_id).erase)
    sender, _ = client_of("sender")
    await seen.error(truso.Forbidden, items, sender.agent(env.types["counter"], agent_id).outputs())
    await seen.error(truso.NotFound, client.agent("nothing", agent_id).send, MARKER)
    await seen.error(
        truso.WaitNotOpen, clerk.reply, WAIT, MARKER, wait="processed", timeout_ms=LONG
    )
    large = (MARKER.encode() * (body_limit() // len(MARKER) + 1))[: body_limit() + 1]
    await seen.error(truso.PayloadTooLarge, counter.send, large)
    await seen.error(
        truso.Rejected, clerk.send, {"Nope": MARKER}, wait="processed", timeout_ms=LONG
    )

    # What has to be put in the way. Each is retried to the last attempt.
    for status, code, expected in (
        (500, "storage_error", truso.StorageFailed),
        (503, "overloaded", truso.Overloaded),
        (503, "not_ready", truso.NotReady),
        (503, "storage_unavailable", truso.StorageUnavailable),
        (418, MESSAGE, truso.ApiError),
    ):
        faults.instead = [answer(status, code) for _ in range(4)]
        await seen.error(expected, counter.send, MARKER)
        faults.instead = []
    faults.instead = [httpx.Response(200, text=MESSAGE)]
    await seen.error(truso.UnexpectedResponse, counter.send, MARKER)
    faults.instead = [httpx.ConnectError] * 4
    await seen.error(truso.TransportError, counter.send, MARKER)
    faults.drops = 1
    await seen.error(truso.TransportError, client.agent(env.types["sealed"], agent_id).erase)

    # What the client refuses itself.
    await seen.error(TypeError, counter.send, {MARKER: object()})
    await seen.error(TypeError, clerk.reply, WAIT, MARKER.encode())
    await seen.error(ValueError, counter.send, 1, idempotency_key=f"{MARKER}\n")
    await seen.error(ValueError, truso.Client, env.base_url, f"{STRANGER}\n")

    assert subclasses(truso.TrusoError) - {truso.TrusoError} <= seen.errors

    # Streams: refused, reconnected, and given up.
    refused = sender.agent(env.types["counter"], agent_id).stream()
    seen.value(refused)
    await seen.error(truso.Forbidden, first_item, refused)

    tap = Tap(env.base_url)
    await tap.start()
    try:
        through, stream_faults = client_of(url=tap.url)
        stream = through.agent(env.types["counter"], agent_id).follow(cursor=cursors[0])
        seen.value(stream)

        async def add() -> None:
            await call(counter.send, ADD_1, wait="output", timeout_ms=LONG)

        # The first comes from a page, the second from the stream.
        await add()
        seen.value(await within(pull(stream)))
        following = pull(stream)
        await until(lambda: len(stream_faults.requests) == 2 and tap.opened >= 1)
        await add()
        seen.value(await within(following))
        # The third is made while the stream has no connection.
        tap.cut()
        following = pull(stream)
        await add()
        tap.restore()
        seen.value(await within(following))
        assert "Last-Event-ID" in stream_faults.requests[-1].headers
        assert len(stream_faults.requests) >= 3
        await close(stream)

        brittle, brittle_faults = client_of(url=tap.url, max_reconnects=0)
        ending = brittle.type(env.types["counter"]).stream()
        seen.value(ending)
        opened = tap.opened

        async def cut() -> None:
            await until(lambda: tap.opened > opened and len(brittle_faults.requests) == 1)
            tap.cut()

        cutting = asyncio.ensure_future(cut())
        try:
            await seen.error(truso.TransportError, first_item, ending)
            await within(cutting)
        finally:
            cutting.cancel()
    finally:
        await tap.close()

    requests = [request for one in made for request in one.requests]
    assert any("Last-Event-ID" in request.headers for request in requests)
    keys = [key for one in made for key in one.keys]
    # The errors do hold keys, as attributes only.
    assert seen.keys and seen.keys <= set(keys)
    secrets = [*env.tokens.values(), STRANGER, agent_id, wait_id, WAIT, CURSOR, *cursors]
    secrets += [*keys, MARKER, MESSAGE]
    assert len(env.tokens) == 4
    secrets += [quote(secret, safe="") for secret in secrets]

    records = caplog.get_records("call")
    logged = [caplog.text]
    logged += [record.getMessage() for record in records]
    logged += [repr(record.args) for record in records]
    # Both libraries did log.
    assert any(record.name == "httpx" for record in records)
    assert any(record.name.startswith("httpcore") for record in records)
    for where, texts in (("printed", seen.texts), ("logged", logged)):
        leaked = sorted(
            {
                (number, text[:300])
                for text in texts
                for number, s in enumerate(secrets)
                if s in text
            }
        )
        # By number, so that the failure does not repeat more than it has to.
        assert not leaked, f"{where}: {leaked[:5]}"
