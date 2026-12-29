"""The streams of the two clients against a scripted transport."""

import asyncio
import dataclasses
import gc
import inspect
import json
import socket
import threading
import traceback
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any

import bounded
import httpx
import pytest
from bounded import within

import truso

pytestmark = pytest.mark.asyncio

TOKEN = "SENTINEL-TOKEN"
AGENT_ID = "SENTINEL-ID"
SECONDS = 10


def output(seq: int) -> bytes:
    data = {
        "agent_type": "t",
        "agent_id": AGENT_ID,
        "seq": seq,
        "partition": 0,
        "offset": seq,
        "codec": "json",
        "payload": seq,
    }
    return f"event: output\nid: {seq}\ndata: {json.dumps(data)}\n\n".encode()


GAP = b"event: gap\ndata: {}\n\n"


def page(*seqs: int, next: str = "n", more: bool = False) -> httpx.Response:
    items = [json.loads(output(seq).split(b"data: ")[1]) for seq in seqs]
    return httpx.Response(200, json={"items": items, "more": more, "next": next})


def error(status: int, code: str, **headers: str) -> httpx.Response:
    value = {"error": {"code": code, "message": "m"}}
    return httpx.Response(status, json=value, headers=headers)


class Body(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A response body that says whether it was closed, and may end in an error."""

    def __init__(self, chunks: tuple[bytes, ...], fails: type[httpx.RequestError] | None) -> None:
        self.chunks = chunks
        self.fails = fails
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        yield from self.chunks
        if self.fails is not None:
            raise self.fails(f"{TOKEN} {AGENT_ID}")

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self:
            # So that a client that loops can still be cancelled.
            await asyncio.sleep(0)
            yield chunk

    def close(self) -> None:
        self.closed = True

    async def aclose(self) -> None:
        self.closed = True


Step = Callable[[], httpx.Response] | httpx.Response | type[httpx.RequestError]


class Script:
    """Answers each request with the next step; the last one repeats."""

    def __init__(self, *steps: Step) -> None:
        self.steps = list(steps)
        self.requests: list[httpx.Request] = []
        self.bodies: list[Body] = []

    def events(
        self, *chunks: bytes, fails: type[httpx.RequestError] | None = None
    ) -> Callable[[], httpx.Response]:
        def step() -> httpx.Response:
            body = Body(chunks, fails)
            self.bodies.append(body)
            headers = {"content-type": "text/event-stream"}
            return httpx.Response(200, headers=headers, stream=body)

        return step

    def then(self, *steps: Step) -> "Script":
        self.steps.extend(steps)
        return self

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        step = self.steps.pop(0) if len(self.steps) > 1 else self.steps[0]
        if isinstance(step, httpx.Response):
            return httpx.Response(step.status_code, headers=step.headers, content=step.content)
        if isinstance(step, type):
            raise step(f"{TOKEN} {request.url}", request=request)
        return step()

    def resumed_after(self) -> list[str | None]:
        """The ``Last-Event-ID`` of every stream request."""
        return [
            request.headers.get("last-event-id")
            for request in self.requests
            if request.headers["accept"] == "text/event-stream"
        ]


@pytest.fixture(params=["sync", "async"])
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


def client(kind: str, script: Script, **kwargs: Any) -> Any:
    async def yielding(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0)
        return script(request)

    http: Any = (
        httpx.Client(transport=httpx.MockTransport(script))
        if kind == "sync"
        else httpx.AsyncClient(transport=httpx.MockTransport(yielding))
    )
    made: Any = truso.Client if kind == "sync" else truso.AsyncClient
    return made("http://g", TOKEN, http=http, **kwargs)


async def pull(stream: Any) -> Any:
    """The next item of either stream; ``END`` if there is none."""
    return await within(bounded.pull(stream), SECONDS)


async def close(stream: Any) -> None:
    await bounded.close(stream, SECONDS)


async def ended(stream: Any) -> bool:
    return await pull(stream) is bounded.END


def seqs(*items: Any) -> list[Any]:
    return ["gap" if isinstance(item, truso.Gap) else item.seq for item in items]


async def take(stream: Any, count: int) -> list[Any]:
    return seqs(*[await pull(stream) for _ in range(count)])


def assert_hides_everything(raised: pytest.ExceptionInfo[Any]) -> None:
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    shown = "".join(traceback.format_exception_only(raised.value)) + repr(raised.value)
    assert "SENTINEL" not in shown


async def test_a_reconnect_resumes_after_the_last_output(kind: str) -> None:
    script = Script()
    script.steps = [
        script.events(),
        script.events(GAP, output(4)),
        script.events(output(9), fails=httpx.ReadError),
        script.events(output(12)),
    ]
    stream = client(kind, script).agent("t", AGENT_ID).stream()

    assert await take(stream, 4) == ["gap", 4, 9, 12]
    # None at first; 0 as long as no output was yielded.
    assert script.resumed_after() == [None, "0", "4", "9"]
    await close(stream)
    assert all(body.closed for body in script.bodies)


async def test_last_seq_is_sent_until_an_output_is_yielded(kind: str) -> None:
    script = Script()
    script.steps = [script.events(), script.events(output(8)), script.events(output(9))]
    stream = client(kind, script).agent("t", "a").stream(last_seq=7)

    assert await take(stream, 2) == [8, 9]
    assert script.resumed_after() == ["7", "7", "8"]
    await close(stream)


async def test_a_type_stream_yields_gap_after_a_reconnect_only(kind: str) -> None:
    script = Script()
    # The first attempt gets no answer: nothing was followed, so nothing was missed.
    script.steps = [httpx.ConnectError, script.events(output(1)), script.events(output(2))]
    stream = client(kind, script).type("t").stream()

    assert await take(stream, 3) == [1, "gap", 2]
    assert script.resumed_after() == [None, None, None]
    await close(stream)


async def test_an_unknown_event_is_ignored(kind: str) -> None:
    script = Script()
    script.steps = [script.events(b"event: later\ndata: {not json\n\n", output(1))]
    stream = client(kind, script).agent("t", "a").stream()

    assert await take(stream, 1) == [1]
    await close(stream)


@pytest.mark.parametrize("data", ["{not json", '{"seq": "SENTINEL-ID"}', "[1]"])
async def test_an_unreadable_output_raises(kind: str, data: str) -> None:
    script = Script()
    script.steps = [script.events(f"event: output\ndata: {data}\n\n".encode())]
    stream = client(kind, script).agent("t", AGENT_ID).stream()

    with pytest.raises(truso.UnexpectedResponse) as raised:
        await pull(stream)
    assert_hides_everything(raised)
    assert script.bodies[0].closed


@pytest.mark.parametrize(
    "refusal",
    [
        error(503, "not_ready"),
        error(503, "overloaded", **{"Retry-After": "0"}),
        error(503, "storage_unavailable"),
        httpx.Response(502, content=b"<html>"),
        httpx.Response(504, content=b"<html>"),
        httpx.ConnectError,
        httpx.ReadTimeout,
    ],
)
async def test_reconnects_are_not_bounded_by_max_retries(kind: str, refusal: Step) -> None:
    script = Script(*[refusal] * 3)
    script.then(script.events(output(1)))
    stream = client(kind, script, max_retries=0).agent("t", "a").stream()

    assert await take(stream, 1) == [1]
    assert len(script.requests) == 4
    await close(stream)


@pytest.mark.parametrize(
    ("refusal", "raises"),
    [
        (error(400, "bad_request"), truso.BadRequest),
        (error(401, "unauthorized"), truso.Unauthorized),
        (error(403, "forbidden"), truso.Forbidden),
        (error(404, "not_found"), truso.NotFound),
        (error(500, "storage_error"), truso.StorageFailed),
        (httpx.Response(302, headers={"location": "/x"}), truso.UnexpectedResponse),
        # Something that answers, but not with a stream.
        (httpx.Response(200, content=b"<html>"), truso.UnexpectedResponse),
    ],
)
async def test_a_refusal_raises_and_does_not_reconnect(
    kind: str, refusal: httpx.Response, raises: type[truso.TrusoError]
) -> None:
    script = Script(refusal)
    stream = client(kind, script).agent("t", AGENT_ID).stream()

    with pytest.raises(raises) as raised:
        await pull(stream)
    assert_hides_everything(raised)
    assert len(script.requests) == 1


@pytest.mark.parametrize(
    ("step", "raises"),
    [(httpx.ConnectError, truso.TransportError), (error(503, "not_ready"), truso.NotReady)],
)
async def test_max_reconnects_raises_the_last_error(
    kind: str, step: Step, raises: type[truso.TrusoError]
) -> None:
    script = Script(step)
    stream = client(kind, script, max_reconnects=2).agent("t", AGENT_ID).stream()

    with pytest.raises(raises) as raised:
        await pull(stream)
    assert_hides_everything(raised)
    assert len(script.requests) == 3
    assert await ended(stream)


async def test_a_stream_that_ends_counts_as_a_transport_error(kind: str) -> None:
    script = Script()
    script.steps = [script.events()]
    stream = client(kind, script, max_reconnects=0).agent("t", "a").stream()

    with pytest.raises(truso.TransportError) as raised:
        await pull(stream)
    assert_hides_everything(raised)
    assert script.bodies[0].closed


async def test_an_event_starts_the_count_of_reconnects_again(kind: str) -> None:
    script = Script()
    script.steps = [
        httpx.ConnectError,
        script.events(output(1)),
        httpx.ConnectError,
        script.events(output(2)),
        httpx.ConnectError,
    ]
    stream = client(kind, script, max_reconnects=2).agent("t", "a").stream()

    assert await take(stream, 2) == [1, 2]
    with pytest.raises(truso.TransportError):
        await pull(stream)


async def test_close_stops_the_stream_and_is_repeatable(kind: str) -> None:
    script = Script()
    script.steps = [script.events(output(1), output(2))]
    stream = client(kind, script).agent("t", "a").stream()
    assert await take(stream, 1) == [1]

    await close(stream)
    await close(stream)

    assert script.bodies[0].closed
    assert await ended(stream)
    assert len(script.requests) == 1


async def test_a_stream_closed_before_it_was_read_asks_for_nothing(kind: str) -> None:
    script = Script(error(403, "forbidden"))
    stream = client(kind, script).agent("t", "a").stream()

    await close(stream)

    assert await ended(stream)
    assert script.requests == []


async def test_a_stream_is_a_context_manager(kind: str) -> None:
    script = Script()
    script.steps = [script.events(output(1))]
    stream = client(kind, script).agent("t", "a").stream()

    async def used() -> None:
        async with stream as entered:
            assert await take(entered, 1) == [1]

    if kind == "async":
        await within(used(), SECONDS)
    else:
        with stream as entered:
            assert await take(entered, 1) == [1]

    assert script.bodies[0].closed


async def test_a_sync_stream_that_is_dropped_closes_its_response() -> None:
    script = Script()
    # A refusal first: its error must not keep the stream alive.
    script.steps = [error(503, "not_ready"), script.events(output(1), output(2))]
    stream = client("sync", script).agent("t", "a").stream()
    assert (await pull(stream)).seq == 1

    # Without the collector: dropping the last reference is enough.
    gc.disable()
    try:
        del stream
        assert script.bodies[0].closed
    finally:
        gc.enable()


async def test_follow_pages_then_streams_and_drops_repeats(kind: str) -> None:
    script = Script(page(2, 3, next="c1", more=True), page(5, next="c2"))
    script.then(script.events(output(3), output(5), output(6)))
    stream = client(kind, script).agent("t", "a").follow()

    assert await take(stream, 4) == [2, 3, 5, 6]
    assert [request.url.params.get("cursor") for request in script.requests[:2]] == [None, "c1"]
    assert script.resumed_after() == ["5"]
    await close(stream)


async def test_follow_pages_after_a_gap_and_reads_on_from_the_same_stream(kind: str) -> None:
    script = Script(page(next="c1"))
    script.then(script.events(GAP, output(2), output(3), output(4)), page(1, 2, 3, next="c2"))
    stream = client(kind, script).agent("t", "a").follow(cursor="c0")

    assert await take(stream, 4) == [1, 2, 3, 4]
    assert [request.url.params.get("cursor") for request in script.requests] == ["c0", None, "c1"]
    assert script.resumed_after() == ["0"]
    await close(stream)


async def test_follow_waits_out_a_gateway_that_is_away_while_it_pages(kind: str) -> None:
    script = Script(httpx.ConnectError, error(503, "storage_unavailable"), page(1, next="c1"))
    script.then(script.events(GAP, output(2)), httpx.ConnectError, httpx.ReadError)
    script.then(page(1, 2, next="c2"))
    stream = client(kind, script, max_retries=0).agent("t", "a").follow()

    assert await take(stream, 2) == [1, 2]
    await close(stream)


async def test_follow_reconnects_after_the_last_output(kind: str) -> None:
    script = Script(page(1, next="c1"))
    script.then(script.events(output(2), fails=httpx.ReadError), script.events(output(3)))
    stream = client(kind, script).agent("t", "a").follow()

    assert await take(stream, 3) == [1, 2, 3]
    assert script.resumed_after() == ["1", "2"]
    await close(stream)


@pytest.mark.parametrize("step", [error(403, "forbidden"), httpx.ConnectError])
async def test_follow_raises_what_its_first_page_fails_with(kind: str, step: Step) -> None:
    script = Script(step)
    stream = client(kind, script, max_reconnects=1).agent("t", AGENT_ID).follow()

    with pytest.raises((truso.Forbidden, truso.TransportError)) as raised:
        await pull(stream)
    assert_hides_everything(raised)
    assert len(script.requests) == (1 if isinstance(step, httpx.Response) else 2)


class SilentServer:
    """Answers each connection with the headers of a stream and then nothing."""

    def __init__(self) -> None:
        self.accepted = 0
        self._connections: list[socket.socket] = []
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"http://127.0.0.1:{self._listener.getsockname()[1]}"
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        while True:
            try:
                connection, _ = self._listener.accept()
            except OSError:
                return
            self.accepted += 1
            self._connections.append(connection)
            connection.sendall(self.answer(connection.recv(65536)))

    def answer(self, request: bytes) -> bytes:
        return (
            b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n"
            b"transfer-encoding: chunked\r\n\r\n"
        )

    def close(self) -> None:
        self._listener.close()
        for connection in self._connections:
            connection.close()


async def test_silence_for_the_idle_timeout_reconnects(kind: str) -> None:
    server = SilentServer()
    made: Any = truso.Client if kind == "sync" else truso.AsyncClient
    silent = made(server.url, TOKEN, max_reconnects=1)
    assert silent._options.idle_timeout == 45.0
    silent._options = dataclasses.replace(silent._options, idle_timeout=0.2)
    try:
        stream = silent.agent("t", AGENT_ID).stream()
        with pytest.raises(truso.TransportError) as raised:
            await pull(stream)
        assert raised.value.cause_type == "ReadTimeout"
        assert_hides_everything(raised)
        assert server.accepted == 2
    finally:
        server.close()
        closing = silent.close()
        if inspect.isawaitable(closing):
            await within(closing, SECONDS)


class OneOutputServer(SilentServer):
    """Gives each stream one output and then nothing, and stores each command."""

    def answer(self, request: bytes) -> bytes:
        if request.startswith(b"POST"):
            body = b'{"status":"stored","partition":0,"offset":1}'
            return b"HTTP/1.1 202 Accepted\r\ncontent-length: %d\r\n\r\n%s" % (len(body), body)
        event = output(1)
        return super().answer(request) + b"%x\r\n%s\r\n" % (len(event), event)


async def test_open_streams_do_not_block_a_send(kind: str) -> None:
    server = OneOutputServer()
    made: Any = truso.Client if kind == "sync" else truso.AsyncClient
    one = made(server.url, TOKEN, timeout=2.0, max_retries=0)
    # More than the 100 connections httpx has in a pool by default.
    streams = [one.agent("t", f"a{number}").stream() for number in range(110)]
    try:
        for stream in streams:
            assert (await pull(stream)).seq == 1

        sent = await within(bounded.call(one.agent("t", "a").send, 1), SECONDS)

        assert isinstance(sent, truso.Stored)
        assert server.accepted == 111
    finally:
        server.close()
        for stream in streams:
            await close(stream)
        await bounded.call(one.close)
