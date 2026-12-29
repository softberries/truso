"""The two clients against a scripted transport."""

import asyncio
import time
import traceback
from collections.abc import Callable
from typing import Any

import httpx
import pytest
from bounded import call
from bounded import items as drain

import truso

pytestmark = pytest.mark.asyncio

TOKEN = "SENTINEL-TOKEN"
AGENT_ID = "SENTINEL-ID"
PAYLOAD = "SENTINEL-PAYLOAD"

Step = httpx.Response | type[httpx.RequestError]


def error(status: int, code: str, **headers: str) -> httpx.Response:
    value = {"error": {"code": code, "message": "m"}}
    return httpx.Response(status, json=value, headers=headers)


def stored() -> httpx.Response:
    return httpx.Response(202, json={"status": "stored", "partition": 0, "offset": 1})


def now(status: int, code: str) -> httpx.Response:
    return error(status, code, **{"Retry-After": "0"})


class Script:
    """Answers each request with the next step; the last one repeats."""

    def __init__(self, *steps: Step) -> None:
        self.steps = list(steps)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        step = self.steps.pop(0) if len(self.steps) > 1 else self.steps[0]
        if isinstance(step, httpx.Response):
            return httpx.Response(step.status_code, headers=step.headers, content=step.content)
        raise step(f"{TOKEN} {request.url}", request=request)


class Kind:
    """Makes clients of one kind over a script."""

    def __init__(self, name: str) -> None:
        self.name = name

    def http(self, script: Callable[[httpx.Request], httpx.Response], **kwargs: Any) -> Any:
        if self.name == "sync":
            return httpx.Client(transport=httpx.MockTransport(script), **kwargs)

        async def yielding(request: httpx.Request) -> httpx.Response:
            # So that a client that loops can still be cancelled.
            await asyncio.sleep(0)
            return script(request)

        return httpx.AsyncClient(transport=httpx.MockTransport(yielding), **kwargs)

    def client(self, script: Script, token: str | None = TOKEN, **kwargs: Any) -> Any:
        made: Any = truso.Client if self.name == "sync" else truso.AsyncClient
        kwargs.setdefault("http", self.http(script))
        return made("http://g", token, **kwargs)


@pytest.fixture(params=["sync", "async"])
def kind(request: pytest.FixtureRequest) -> Kind:
    return Kind(request.param)


def shown(raised: BaseException) -> str:
    return "".join(traceback.format_exception(type(raised), raised, raised.__traceback__))


AMBIGUOUS: list[Step] = [
    httpx.ReadTimeout,
    httpx.ConnectError,
    now(503, "storage_unavailable"),
    httpx.Response(502, text="bad gateway", headers={"Retry-After": "0"}),
]


@pytest.mark.parametrize("first", AMBIGUOUS)
@pytest.mark.parametrize(
    ("last", "raised_class"),
    [
        (now(503, "overloaded"), truso.Overloaded),
        (now(503, "not_ready"), truso.NotReady),
        (error(400, "bad_request"), truso.BadRequest),
    ],
)
async def test_maybe_stored_is_carried_over_the_attempts(
    kind: Kind, first: Step, last: httpx.Response, raised_class: type[truso.ApiError]
) -> None:
    script = Script(first, last)
    agent = kind.client(script, max_retries=2).agent("t", "a")

    with pytest.raises(raised_class) as raised:
        await call(agent.send, 1)

    assert raised.value.maybe_stored is True


async def test_maybe_stored_stays_false_when_nothing_was_sent_to_storage(kind: Kind) -> None:
    agent = kind.client(Script(now(503, "overloaded")), max_retries=2).agent("t", "a")

    with pytest.raises(truso.Overloaded) as raised:
        await call(agent.send, 1)

    assert raised.value.maybe_stored is False


async def test_reads_never_have_maybe_stored(kind: Kind) -> None:
    script = Script(httpx.ReadTimeout, now(503, "overloaded"))
    agent = kind.client(script, max_retries=2).agent("t", "a")

    with pytest.raises(truso.Overloaded) as raised:
        await drain(agent.outputs())

    assert raised.value.maybe_stored is False
    assert len(script.requests) == 3


async def test_a_retried_send_keeps_its_key(kind: Kind) -> None:
    script = Script(httpx.ReadTimeout, now(503, "overloaded"), stored())
    agent = kind.client(script).agent("t", "a")

    outcome = await call(agent.send, {"a": 1})

    keys = [request.headers["Idempotency-Key"] for request in script.requests]
    assert keys == [outcome.idempotency_key] * 3
    assert len({request.content for request in script.requests}) == 1


def answer(status: int, code: str) -> httpx.Response:
    """The error of a stored command that was decided against."""
    value = {"status": "rejected", "partition": 0, "offset": 1, "reason": code}
    return httpx.Response(status, json={**value, "error": {"code": code, "message": "m"}})


FAILS: list[tuple[Step, type[truso.TrusoError]]] = [
    (httpx.ReadTimeout, truso.TransportError),
    (now(503, "storage_unavailable"), truso.StorageUnavailable),
    (now(503, "not_ready"), truso.NotReady),
    (error(400, "bad_request"), truso.BadRequest),
    (error(418, "new_code"), truso.ApiError),
    (answer(409, "wait_not_open"), truso.WaitNotOpen),
    (answer(422, "rejected"), truso.Rejected),
    (httpx.Response(200, text="<html>"), truso.UnexpectedResponse),
]


@pytest.mark.parametrize(("step", "raises"), FAILS)
@pytest.mark.parametrize("given", [None, "SENTINEL-KEY"])
@pytest.mark.parametrize("method", ["send", "reply"])
async def test_an_error_holds_the_key_of_its_command_and_does_not_show_it(
    kind: Kind, method: str, given: str | None, step: Step, raises: type[truso.TrusoError]
) -> None:
    script = Script(step)
    agent = kind.client(script, max_retries=1).agent("t", "a")
    args = (1,) if method == "send" else ("w", 1)

    with pytest.raises(raises) as raised:
        await call(getattr(agent, method), *args, idempotency_key=given)

    failure: Any = raised.value
    (key,) = {request.headers["Idempotency-Key"] for request in script.requests}
    assert failure.idempotency_key == key
    assert given in (None, key)
    for text in (repr(failure), str(failure), repr(failure.args), shown(failure)):
        assert key not in text

    # Sent again with that key, it is the same command.
    script.steps = [stored()]
    await call(getattr(agent, method), *args, idempotency_key=failure.idempotency_key)
    assert script.requests[-1].headers["Idempotency-Key"] == key


@pytest.mark.parametrize(("step", "raises"), FAILS)
async def test_an_error_of_a_call_without_a_key_holds_none(
    kind: Kind, step: Step, raises: type[truso.TrusoError]
) -> None:
    client = kind.client(Script(step), max_retries=0, max_reconnects=0)
    agent = client.agent("t", "a")
    for function, args in (
        (agent.erase, ()),
        (agent.regenerate, ()),
        (drain, (agent.outputs(),)),
        (client.type("t").owners, ()),
        (drain, (agent.stream(),)),
    ):
        with pytest.raises(raises) as raised:
            await call(function, *args)
        failure: Any = raised.value
        assert failure.idempotency_key is None


async def test_an_id_or_a_cursor_too_long_for_a_url_is_a_value_error(kind: Kind) -> None:
    script = Script(stored())
    client = kind.client(script)
    long = AGENT_ID + "x" * 70_000
    agent = client.agent("t", long)
    other = client.agent("t", "a")
    for function, args in (
        (agent.send, (1,)),
        (agent.erase, ()),
        (other.reply, (long, 1)),
        (drain, (agent.outputs(),)),
        (drain, (other.outputs(cursor=long),)),
        (drain, (agent.stream(),)),
        (drain, (agent.follow(),)),
        (client.type(long).owners, ()),
    ):
        with pytest.raises(ValueError) as raised:
            await call(function, *args)
        assert raised.value.__cause__ is None
        assert raised.value.__context__ is None
        assert "SENTINEL" not in shown(raised.value) + repr(raised.value)

    assert not script.requests


async def test_a_retried_reply_that_finds_the_wait_closed_says_so(kind: Kind) -> None:
    closed = httpx.Response(
        409,
        json={
            "status": "rejected",
            "partition": 0,
            "offset": 1,
            "reason": "wait_not_open",
            "error": {"code": "wait_not_open", "message": "m"},
        },
    )
    agent = kind.client(Script(httpx.ReadTimeout, closed)).agent("t", "a")

    with pytest.raises(truso.WaitNotOpen) as raised:
        await call(agent.reply, "w", "yes")

    assert (raised.value.after_retry, raised.value.maybe_stored) == (True, True)


@pytest.mark.parametrize("status", [502, 503, 504])
async def test_a_proxys_answer_is_retried(kind: Kind, status: int) -> None:
    proxy = httpx.Response(status, text="<html>")
    for operation in ("send", "outputs"):
        script = Script(proxy, stored() if operation == "send" else proxy)
        agent = kind.client(script, max_retries=1).agent("t", "a")
        if operation == "send":
            assert isinstance(await call(agent.send, 1), truso.Stored)
        else:
            with pytest.raises(truso.UnexpectedResponse) as raised:
                await drain(agent.outputs())
            assert raised.value.maybe_stored is False
        assert len(script.requests) == 2


@pytest.mark.parametrize("method", ["erase", "regenerate"])
@pytest.mark.parametrize("first", AMBIGUOUS)
async def test_erase_and_regenerate_are_not_repeated(kind: Kind, method: str, first: Step) -> None:
    script = Script(first, stored())
    agent = kind.client(script).agent("t", "a")

    with pytest.raises(truso.TrusoError) as raised:
        await call(getattr(agent, method))

    assert len(script.requests) == 1
    assert isinstance(
        raised.value, (truso.ApiError, truso.TransportError, truso.UnexpectedResponse)
    )
    assert raised.value.maybe_stored is True


@pytest.mark.parametrize(
    "answer", [httpx.Response(501, text="<html>"), error(500, "storage_error")]
)
async def test_other_server_errors_are_not_retried(kind: Kind, answer: httpx.Response) -> None:
    script = Script(answer)

    with pytest.raises(truso.TrusoError):
        await call(kind.client(script).agent("t", "a").send, 1)

    assert len(script.requests) == 1


@pytest.mark.parametrize("cause", [httpx.ReadTimeout, httpx.ConnectError, httpx.DecodingError])
async def test_a_transport_error_shows_nothing_of_the_request(
    kind: Kind, cause: type[httpx.RequestError]
) -> None:
    agent = kind.client(Script(cause), max_retries=0).agent("t", AGENT_ID)

    with pytest.raises(truso.TransportError) as raised:
        await call(agent.send, PAYLOAD)

    assert raised.value.cause_type == cause.__name__
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None
    assert "SENTINEL" not in shown(raised.value)


async def test_a_retried_transport_error_has_no_context(kind: Kind) -> None:
    agent = kind.client(Script(httpx.ConnectError), max_retries=1).agent("t", AGENT_ID)

    with pytest.raises(truso.TransportError) as raised:
        await drain(agent.outputs())

    assert raised.value.__context__ is None
    assert "SENTINEL" not in shown(raised.value)


async def test_redirects_are_not_followed(kind: Kind) -> None:
    script = Script(httpx.Response(307, headers={"Location": "http://elsewhere/"}), stored())
    http = kind.http(script, follow_redirects=True)
    agent = kind.client(script, http=http).agent("t", "a")

    with pytest.raises(truso.UnexpectedResponse) as raised:
        await call(agent.send, 1)

    assert raised.value.status == 307
    assert len(script.requests) == 1


async def test_a_callers_http_client_is_not_closed(kind: Kind) -> None:
    http = kind.http(Script(stored()))
    client = kind.client(Script(stored()), http=http)

    await call(client.close)

    assert not http.is_closed


async def test_its_own_http_client_is_closed(kind: Kind) -> None:
    made: Any = truso.Client if kind.name == "sync" else truso.AsyncClient
    client = made("http://g", None)

    await call(client.close)

    assert client._http.is_closed


async def test_the_context_manager_closes(kind: Kind) -> None:
    if kind.name == "sync":
        with truso.Client("http://g", None) as client:
            pass
        assert client._http.is_closed
    else:
        async with truso.AsyncClient("http://g", None) as other:
            pass
        assert other._http.is_closed


@pytest.mark.parametrize(
    ("answer", "expected"),
    [(httpx.Response(200), True), (error(503, "not_ready"), False), (httpx.ConnectError, False)],
)
async def test_ready_is_one_attempt_without_the_token(
    kind: Kind, answer: Step, expected: bool
) -> None:
    script = Script(answer)

    assert await call(kind.client(script).ready) is expected

    assert [request.url.path for request in script.requests] == ["/readyz"]
    assert "Authorization" not in script.requests[0].headers


async def test_a_base_url_below_a_path_is_kept(kind: Kind) -> None:
    script = Script(stored())
    made: Any = truso.Client if kind.name == "sync" else truso.AsyncClient
    client = made("http://g/truso/", None, http=kind.http(script))

    await call(client.agent("t", "a/b ..").send, 1)

    assert (
        script.requests[0].url.raw_path
        == b"/truso/v1/types/t/agents/a%2Fb%20../commands?wait=stored"
    )


@pytest.mark.parametrize("args", [("", "a"), ("t", "")])
async def test_an_empty_name_is_refused(kind: Kind, args: tuple[str, str]) -> None:
    with pytest.raises(ValueError):
        kind.client(Script(stored())).agent(*args)


async def test_an_empty_type_or_wait_id_is_refused(kind: Kind) -> None:
    script = Script(stored())
    client = kind.client(script)

    with pytest.raises(ValueError):
        client.type("")
    with pytest.raises(ValueError):
        await call(client.agent("t", "a").reply, "", 1)

    assert not script.requests


@pytest.mark.parametrize(
    ("timeout_ms", "raised"),
    [(-1, ValueError), (1.5, TypeError), ("5", TypeError), (True, TypeError)],
)
@pytest.mark.parametrize("method", ["send", "reply", "erase", "regenerate"])
async def test_a_bad_timeout_ms_is_refused(
    kind: Kind, method: str, timeout_ms: Any, raised: type[Exception]
) -> None:
    script = Script(stored())
    agent = kind.client(script).agent("t", "a")
    args = {"send": (1,), "reply": ("w", 1)}.get(method, ())

    with pytest.raises(raised):
        await call(getattr(agent, method), *args, wait="processed", timeout_ms=timeout_ms)

    assert not script.requests


@pytest.mark.parametrize(
    "url", ["http://user:SENTINEL@g", "http://SENTINEL@g/x", "http://user:SENTINEL/x@g"]
)
async def test_a_base_url_with_user_info_is_refused(kind: Kind, url: str) -> None:
    made: Any = truso.Client if kind.name == "sync" else truso.AsyncClient

    with pytest.raises(ValueError) as raised:
        made(url, None)

    assert "SENTINEL" not in shown(raised.value)


@pytest.mark.parametrize(
    "url", ["g:8080", "ftp://g", "http://", "http://g?a=1", "http://[g", "http://g:port"]
)
async def test_a_base_url_that_cannot_be_used_is_refused(kind: Kind, url: str) -> None:
    made: Any = truso.Client if kind.name == "sync" else truso.AsyncClient

    with pytest.raises(ValueError):
        made(url, None)


async def test_no_repr_shows_a_token_an_id_or_a_cursor(kind: Kind) -> None:
    client = kind.client(Script(stored()))
    agent = client.agent("t", AGENT_ID)
    objects = [
        client,
        agent,
        client.type("t"),
        agent.outputs(cursor="SENTINEL-CURSOR"),
        agent.journal(cursor="SENTINEL-CURSOR"),
        client.type("t").dead(cursor="SENTINEL-CURSOR"),
    ]

    for made in objects:
        assert "SENTINEL" not in f"{made!r}{made}"


async def test_the_async_client_does_not_block_the_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(seconds: float) -> None:
        raise AssertionError("time.sleep")

    monkeypatch.setattr(time, "sleep", refuse)
    script = Script(error(503, "overloaded", **{"Retry-After": "1"}), stored())
    agent = Kind("async").client(script).agent("t", "a")

    sending = asyncio.create_task(call(agent.send, 1))
    ticks = 0
    while not sending.done():
        await asyncio.sleep(0.05)
        ticks += 1

    assert isinstance(await sending, truso.Stored)
    assert ticks >= 10
