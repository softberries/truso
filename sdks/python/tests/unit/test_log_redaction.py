"""No log line holds an id, a cursor, a token or a key, and the wire holds all of them."""

import logging
import threading
from collections.abc import Generator, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx
import pytest
from bounded import call, close, items, pull, within

import truso

pytestmark = pytest.mark.asyncio

AGENT = "SENTINEL-AGENT"
WAIT = "SENTINEL-WAIT"
CURSOR = "SENTINEL-CURSOR"
GENERATOR = "SENTINEL-GENERATOR"
TOKEN = "SENTINEL-TOKEN"
KEY = "SENTINEL-KEY"
AGENTS = f"/v1/types/t/agents/{AGENT}"
SENT = [
    f"{AGENTS}/commands?wait=stored",
    f"{AGENTS}/waits/{WAIT}/reply?wait=stored",
    f"{AGENTS}/regenerate?wait=stored&generator={GENERATOR}",
    f"{AGENTS}/outputs?cursor={CURSOR}&limit=2",
    # Answered with an API error, then not answered at all.
    f"{AGENTS}/journal",
    f"{AGENTS}/erase?wait=stored",
]


EVENT = (
    b'event: output\ndata: {"agent_type":"t","agent_id":"a","seq":5,"partition":0,'
    b'"offset":1,"codec":"json","payload":1}\n\n'
)


class Handler(BaseHTTPRequestHandler):
    """A gateway, or a forward proxy to one, that remembers what it was asked for."""

    paths: list[str]

    def _serve(self) -> None:
        self.rfile.read(int(self.headers.get("content-length", 0)))
        self.paths.append(self.path)
        if "/erase" in self.path:
            self.close_connection = True
            return
        status, body = 202, b'{"status":"stored","partition":0,"offset":1}'
        if self.headers.get("accept") == "text/event-stream":
            status, body = 200, EVENT
        elif "/outputs" in self.path:
            status, body = 200, b'{"items":[],"more":false,"next":"n"}'
        if "/journal" in self.path:
            status, body = 400, b'{"error":{"code":"bad_request","message":"m"}}'
        self.send_response(status)
        if body == EVENT:
            self.send_header("content-type", "text/event-stream")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = _serve

    def log_message(self, format: str, *args: Any) -> None:
        pass


@pytest.fixture
def server() -> Iterator[tuple[str, list[str]]]:
    paths: list[str] = []
    handler = type("Recording", (Handler,), {"paths": paths})
    running = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=running.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{running.server_port}", paths
    finally:
        running.shutdown()
        running.server_close()


async def every_call(client: Any) -> None:
    agent = client.agent("t", AGENT)
    await call(agent.send, 1, idempotency_key=KEY)
    await call(agent.reply, WAIT, 1, idempotency_key=KEY)
    await call(agent.regenerate, generator=GENERATOR)
    assert await items(agent.outputs(cursor=CURSOR, limit=2)) == []
    with pytest.raises(truso.BadRequest):
        await items(agent.journal())
    with pytest.raises(truso.TransportError):
        await call(agent.erase)


async def run(kind: str, base_url: str, **http: Any) -> None:
    """Every call, through httpx's own transport, so that httpcore logs too."""
    if kind == "sync":
        with httpx.Client(trust_env=False, **http) as sync:
            await every_call(truso.Client(base_url, TOKEN, http=sync))
    else:
        async with httpx.AsyncClient(trust_env=False, **http) as other:
            await every_call(truso.AsyncClient(base_url, TOKEN, http=other))


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_no_log_line_holds_an_id_a_cursor_a_token_or_a_key(
    kind: str, server: tuple[str, list[str]], caplog: pytest.LogCaptureFixture
) -> None:
    base_url, paths = server
    for name in (None, "httpx", "httpcore"):
        caplog.set_level(logging.DEBUG, logger=name)

    await run(kind, base_url)

    lines = [record.getMessage() for record in caplog.records]
    # Both libraries did log.
    assert sum(line.startswith("HTTP Request:") for line in lines) == 5
    assert any(record.name.startswith("httpcore") for record in caplog.records)
    assert not [line for line in lines if "SENTINEL" in line]
    assert "SENTINEL" not in caplog.text
    # What a handler that keeps the arguments would keep.
    assert "SENTINEL" not in "".join(repr(record.args) for record in caplog.records)
    assert paths == SENT


class Signing(httpx.Auth):
    """Adds a parameter to the URL, as some proxies ask for."""

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.url = request.url.copy_merge_params({"sig": "1"})
        yield request


def tag(request: httpx.Request) -> None:
    request.url = request.url.copy_with(query=request.url.query + b"&tag=1")


async def tag_async(request: httpx.Request) -> None:
    tag(request)


@pytest.mark.parametrize("kind", ["sync", "async"])
@pytest.mark.parametrize("rewrites", ["auth", "hook"])
async def test_a_url_that_an_auth_or_a_hook_rewrites_is_not_logged(
    kind: str, rewrites: str, server: tuple[str, list[str]], caplog: pytest.LogCaptureFixture
) -> None:
    base_url, paths = server
    for name in (None, "httpx", "httpcore"):
        caplog.set_level(logging.DEBUG, logger=name)

    if rewrites == "auth":
        await run(kind, base_url, auth=Signing())
    else:
        hook = tag if kind == "sync" else tag_async
        await run(kind, base_url, event_hooks={"request": [hook]})

    # It was sent as it was rewritten.
    added = "sig=1" if rewrites == "auth" else "&tag=1"
    assert len(paths) == len(SENT) and all(path.endswith(added) for path in paths)
    lines = [record.getMessage() for record in caplog.records]
    assert sum(line.startswith("HTTP Request:") for line in lines) == 5
    assert not [line for line in lines if "SENTINEL" in line]
    assert "SENTINEL" not in caplog.text
    assert "SENTINEL" not in "".join(repr(record.args) for record in caplog.records)


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_a_forward_proxy_is_asked_for_the_whole_url(
    kind: str, server: tuple[str, list[str]]
) -> None:
    proxy, paths = server

    await run(kind, "http://gateway.invalid", proxy=proxy)

    assert paths == [f"http://gateway.invalid{path}" for path in SENT]


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_a_transport_that_reads_the_url_as_text_sees_all_of_it(kind: str) -> None:
    seen: list[str] = []

    def transport(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(202, json={"status": "stored", "partition": 0, "offset": 1})

    made: Any = httpx.Client if kind == "sync" else httpx.AsyncClient
    client: Any = truso.Client if kind == "sync" else truso.AsyncClient
    agent = client("http://g/p", None, http=made(transport=httpx.MockTransport(transport))).agent(
        "t", AGENT
    )

    await call(agent.regenerate, generator=GENERATOR)

    assert seen == [f"http://g/p{AGENTS}/regenerate?wait=stored&generator={GENERATOR}"]


async def first_of(stream: Any) -> Any:
    """The first item of either stream, which is then closed."""
    item = await within(pull(stream), 10)
    await close(stream, 10)
    return item


async def every_stream(client: Any) -> None:
    agent = client.agent("t", AGENT)
    assert (await first_of(agent.stream(last_seq=4))).seq == 5
    assert (await first_of(client.type(AGENT).stream())).seq == 5
    assert (await first_of(agent.follow(cursor=CURSOR))).seq == 5


@pytest.mark.parametrize("kind", ["sync", "async"])
async def test_no_log_line_of_a_stream_holds_an_id_a_cursor_or_a_token(
    kind: str, server: tuple[str, list[str]], caplog: pytest.LogCaptureFixture
) -> None:
    base_url, paths = server
    for name in (None, "httpx", "httpcore"):
        caplog.set_level(logging.DEBUG, logger=name)

    if kind == "sync":
        with httpx.Client(trust_env=False) as sync:
            await every_stream(truso.Client(base_url, TOKEN, http=sync))
    else:
        async with httpx.AsyncClient(trust_env=False) as other:
            await every_stream(truso.AsyncClient(base_url, TOKEN, http=other))

    lines = [record.getMessage() for record in caplog.records]
    assert sum(line.startswith("HTTP Request:") for line in lines) == 4
    assert any(record.name.startswith("httpcore") for record in caplog.records)
    assert not [line for line in lines if "SENTINEL" in line]
    assert "SENTINEL" not in caplog.text
    assert "SENTINEL" not in "".join(repr(record.args) for record in caplog.records)
    assert paths == [
        f"{AGENTS}/outputs",
        f"/v1/types/{AGENT}/outputs",
        f"{AGENTS}/outputs?cursor={CURSOR}",
        f"{AGENTS}/outputs",
    ]
