"""The asynchronous client: :mod:`truso.client` with ``await``.

It moves bytes and sleeps. What is sent, how an answer is read and what is
retried is decided in :mod:`truso._core`.
"""

from __future__ import annotations

import asyncio
import builtins
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar

import httpx

from truso import _core, _models, _wire, errors, outcomes
from truso._sse import SseParser

if TYPE_CHECKING:
    # 3.10 has no typing.Self; only the type checker reads this.
    from typing_extensions import Self

_T = TypeVar("_T")
_Wait = Literal["stored", "processed", "output"]
# Status, headers, body and the number of the attempt, from 0.
_Read = Callable[[int, Mapping[str, str], bytes, int], _T]
_Item = _models.Output | outcomes.Gap


class AsyncPager(Generic[_T]):
    """The items of a listing, read page by page until there is no more for now.

    Iterating again starts over from the cursor it was made with.
    """

    cursor: str | None
    """Where to read on from: the ``next`` of the last page read.

    It is past every item of that page, whether or not they were all taken.
    """

    def __init__(
        self, fetch: Callable[[str | None], Awaitable[_core.Page[_T]]], cursor: str | None
    ) -> None:
        self._fetch = fetch
        self._start = cursor
        self.cursor = cursor

    async def pages(self) -> AsyncIterator[_core.Page[_T]]:
        """The pages, each with ``items``, ``next`` and ``more``."""
        cursor = self._start
        while True:
            page = await self._fetch(cursor)
            cursor = self.cursor = page.next
            yield page
            if not page.more:
                return

    async def __aiter__(self) -> AsyncIterator[_T]:
        async for page in self.pages():
            for item in page.items:
                yield item


class AsyncStream(AsyncIterator[_T]):
    """A stream read with ``async for``; it ends only when it is closed or fails.

    It connects when it is first read. Close it, or use it in an ``async with``
    block: a ``break`` alone leaves it open. Cancelling the task that reads it
    closes it too.
    """

    def __init__(self, items: AsyncGenerator[_T, None]) -> None:
        self._items = items

    async def __anext__(self) -> _T:
        return await self._items.__anext__()

    async def aclose(self) -> None:
        """Closes the connection. Nothing is asked of the gateway afterwards."""
        await self._items.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class AsyncClient:
    """A client of one gateway.

    ``timeout`` is the longest an attempt waits for a connection or for data, in
    seconds; an attempt as a whole can take longer. A waiting command is given
    longer than its ``timeout_ms``, and never less than ``timeout``.

    ``max_reconnects`` is how often in a row a stream, or a page read of
    ``follow``, tries again without hearing anything. By default there is no
    limit: with a wrong host, a stream blocks and raises nothing.

    A client passed as ``http`` is used and not closed. Its pool needs a
    connection for each open stream, two for each ``follow``, and one for each
    call made at the same time.
    """

    def __init__(
        self,
        base_url: str,
        token: str | None,
        *,
        timeout: float = 30.0,
        max_retries: int = 3,
        max_reconnects: int | None = None,
        http: httpx.AsyncClient | None = None,
    ) -> None:
        self._options = _core.Options(
            base_url=_core.base_url(base_url),
            timeout=timeout,
            max_retries=max_retries,
            max_reconnects=max_reconnects,
            token=None if token is None else _core.Token(token),
        )
        self._policy = _core.RetryPolicy(max_retries)
        self._owned = http is None
        self._http = httpx.AsyncClient(limits=_wire.LIMITS) if http is None else http

    async def close(self) -> None:
        """Closes the connections, unless the HTTP client was passed in."""
        if self._owned:
            await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def ready(self) -> bool:
        """Whether the gateway answers that it is ready. One attempt."""
        try:
            status, _, _ = await self._once(_core.ready_request(options=self._options))
        except errors.TransportError:
            return False
        return status == 200

    def agent(self, type: str, id: str) -> AsyncAgent:
        """One agent. Nothing is asked of the gateway."""
        return AsyncAgent(self, type, id)

    def type(self, type: str) -> AsyncAgentType:
        """An agent type. Nothing is asked of the gateway."""
        return AsyncAgentType(self, type)

    def _build(self, request: _core.Request) -> httpx.Request:
        try:
            sent = self._http.build_request(
                request.method,
                self._options.base_url + request.path,
                params=request.query,
                headers=request.headers,
                content=request.content,
                timeout=request.timeout,
            )
        except httpx.InvalidURL:
            sent = None
        if sent is None:
            raise ValueError(_core.URL_REFUSED)
        return _wire.redact_in_logs(sent)

    async def _once(self, request: _core.Request) -> tuple[int, Mapping[str, str], bytes]:
        sent = self._build(request)
        try:
            response = await self._http.send(sent, follow_redirects=False)
        except httpx.RequestError as cause:
            failure = errors.TransportError(cause, maybe_stored=request.mutating)
        else:
            return response.status_code, response.headers, response.content
        # Out here the error of the library, which holds the token, is not its context.
        raise failure

    async def _call(self, request: _core.Request, read: _Read[_T]) -> _T:
        attempt = 0
        maybe_stored = False
        while True:
            try:
                status, headers, body = await self._once(request)
                return read(status, headers, body, attempt)
            except errors.TrusoError as error:
                failure = error
            maybe_stored = _core.carry_maybe_stored(failure, maybe_stored)
            delay = self._policy.next_delay(request, attempt, failure)
            if delay is None:
                raise failure
            await asyncio.sleep(delay)
            attempt += 1

    async def _command(self, request: _core.Request) -> outcomes.SendOutcome:
        key = request.headers.get("Idempotency-Key")
        try:
            return await self._call(
                request,
                lambda status, headers, body, attempt: _core.parse_send(
                    status, headers, body, key=key, attempt=attempt
                ),
            )
        except _core.FAILURES as error:
            # Without it, the caller could only send the command as another one.
            error.idempotency_key = key
            raise

    def _pager(
        self,
        model: builtins.type[Any],
        kind: str,
        type: str,
        id: str | None,
        cursor: str | None,
        limit: int | None,
    ) -> AsyncPager[Any]:
        async def fetch(cursor: str | None) -> Any:
            request = _core.page_request(kind, type, id, cursor, limit, options=self._options)
            return await self._call(
                request,
                lambda status, headers, body, _: _core.parse_page(model, status, headers, body),
            )

        return AsyncPager(fetch, cursor)

    async def _open(self, request: _core.Request) -> httpx.Response:
        """The response of a stream, its body unread. The caller closes it."""
        sent = self._build(request)
        try:
            response = await self._http.send(sent, stream=True, follow_redirects=False)
            if _core.is_event_stream(response.status_code, response.headers):
                return response
            try:
                body = await response.aread()
            finally:
                await response.aclose()
        except httpx.RequestError as cause:
            failure: errors.TrusoError = errors.TransportError(cause, maybe_stored=False)
        else:
            failure = _core.parse_error(
                response.status_code, response.headers, body, mutating=False
            )
        raise failure

    async def _live(
        self,
        reconnects: _core.Reconnects,
        request_for: Callable[[bool], _core.Request],
        *,
        gap_on_reconnect: bool = False,
    ) -> AsyncGenerator[_Item, None]:
        """What a stream says, over as many connections as it takes.

        ``request_for`` is told whether a connection was open before.
        """
        connected = False
        while True:
            request = request_for(connected)
            response = None
            try:
                response = await self._open(request)
                if connected and gap_on_reconnect:
                    yield outcomes.Gap()
                connected = True
                parser = SseParser()
                async for chunk in response.aiter_bytes():
                    for event in parser.feed(chunk):
                        reconnects.received()
                        item = _core.parse_event(event)
                        if item is not None:
                            yield item
                failure: errors.TrusoError = errors.TransportError(
                    _core.StreamEnded(), maybe_stored=False
                )
            except httpx.RequestError as cause:
                failure = errors.TransportError(cause, maybe_stored=False)
            except errors.TrusoError as error:
                failure = error
            finally:
                if response is not None:
                    await response.aclose()
            delay = reconnects.next_delay(request, failure)
            if delay is None:
                raise failure
            await asyncio.sleep(delay)

    async def _agent_stream(
        self, type: str, id: str, last_seq: int | None
    ) -> AsyncGenerator[_Item, None]:
        def request_for(connected: bool) -> _core.Request:
            after = _core.resume_after(last_seq, connected)
            return _core.stream_request(type, id, after, options=self._options)

        live = self._live(_core.Reconnects(self._options.max_reconnects), request_for)
        try:
            async for item in live:
                if isinstance(item, _models.Output):
                    last_seq = item.seq
                yield item
        finally:
            await live.aclose()

    def _type_stream(self, type: str) -> AsyncGenerator[_Item, None]:
        def request_for(connected: bool) -> _core.Request:
            return _core.stream_request(type, None, None, options=self._options)

        reconnects = _core.Reconnects(self._options.max_reconnects)
        return self._live(reconnects, request_for, gap_on_reconnect=True)

    async def _outputs_page(
        self, reconnects: _core.Reconnects, type: str, id: str, cursor: str | None
    ) -> _models.OutputPage:
        """A page for a ``follow``, which waits out what a stream would."""
        request = _core.page_request("outputs", type, id, cursor, None, options=self._options)
        while True:
            try:
                status, headers, body = await self._once(request)
                page = _core.parse_page(_models.OutputPage, status, headers, body)
            except errors.TrusoError as error:
                failure = error
            else:
                reconnects.received()
                return page
            delay = reconnects.next_delay(request, failure)
            if delay is None:
                raise failure
            await asyncio.sleep(delay)

    async def _follow(
        self, type: str, id: str, cursor: str | None
    ) -> AsyncGenerator[_models.Output, None]:
        state = _core.FollowState(cursor)
        reconnects = _core.Reconnects(self._options.max_reconnects)

        def request_for(connected: bool) -> _core.Request:
            return _core.stream_request(type, id, state.last_event_id, options=self._options)

        # Opened when first read, after the first pages.
        live = self._live(reconnects, request_for)
        try:
            while True:
                while state.paging:
                    page = await self._outputs_page(reconnects, type, id, state.cursor)
                    for output in state.paged(page):
                        yield output
                item = await live.__anext__()
                if isinstance(item, outcomes.Gap):
                    state.gap()
                elif state.take(item):
                    yield item
        finally:
            await live.aclose()


class AsyncAgent:
    """One agent of a type."""

    def __init__(self, client: AsyncClient, type: str, id: str) -> None:
        _core.path(type, id)
        self._client = client
        self._type = type
        self._id = id

    async def send(
        self,
        payload: Any,
        *,
        wait: _Wait = "stored",
        timeout_ms: int | None = None,
        idempotency_key: str | None = None,
    ) -> outcomes.SendOutcome:
        """Sends a command: ``bytes`` as they are, anything else as JSON.

        If it fails, the error's ``idempotency_key`` is the key to send it again with.
        """
        return await self._client._command(
            _core.send_request(
                self._type,
                self._id,
                payload,
                wait=wait,
                timeout_ms=timeout_ms,
                idempotency_key=idempotency_key,
                options=self._client._options,
            )
        )

    async def reply(
        self,
        wait_id: str,
        body: Any,
        *,
        wait: _Wait = "stored",
        timeout_ms: int | None = None,
        idempotency_key: str | None = None,
    ) -> outcomes.SendOutcome:
        """Answers an open wait of the agent with JSON.

        If it fails, the error's ``idempotency_key`` is the key to send it again with.
        """
        return await self._client._command(
            _core.reply_request(
                self._type,
                self._id,
                wait_id,
                body,
                wait=wait,
                timeout_ms=timeout_ms,
                idempotency_key=idempotency_key,
                options=self._client._options,
            )
        )

    async def erase(
        self, *, wait: _Wait = "stored", timeout_ms: int | None = None
    ) -> outcomes.SendOutcome:
        """Erases the agent's data. Not repeated if it may have been stored."""
        return await self._client._command(
            _core.erase_request(
                self._type,
                self._id,
                wait=wait,
                timeout_ms=timeout_ms,
                options=self._client._options,
            )
        )

    async def regenerate(
        self,
        *,
        generator: str | None = None,
        wait: _Wait = "stored",
        timeout_ms: int | None = None,
    ) -> outcomes.SendOutcome:
        """Rebuilds the context view. Not repeated if it may have been stored."""
        return await self._client._command(
            _core.regenerate_request(
                self._type,
                self._id,
                generator=generator,
                wait=wait,
                timeout_ms=timeout_ms,
                options=self._client._options,
            )
        )

    def outputs(
        self, *, cursor: str | None = None, limit: int | None = None
    ) -> AsyncPager[_models.Output]:
        """What the agent put out; ``limit`` is of one page."""
        return self._client._pager(
            _models.OutputPage, "outputs", self._type, self._id, cursor, limit
        )

    def stream(self, *, last_seq: int | None = None) -> AsyncStream[_models.Output | outcomes.Gap]:
        """The agent's outputs as they are made, after ``last_seq`` if it is given.

        It reconnects after the last output it yielded. A
        :class:`~truso.outcomes.Gap` says that outputs may have been left out;
        ``follow`` reads those.

        Reading it blocks until there is an output. It reconnects without limit, and
        without a word, unless the client has ``max_reconnects``.
        """
        return AsyncStream(self._client._agent_stream(self._type, self._id, last_seq))

    def follow(self, *, cursor: str | None = None) -> AsyncStream[_models.Output]:
        """Every output the gateway still holds after ``cursor``, and then each new one.

        Each comes once, in the order of its ``seq``. Reading it blocks until there is
        an output. It reconnects without limit, and without a word, unless the client
        has ``max_reconnects``. That limit, not ``max_retries``, is also the one of its
        page reads. A page read that is answered 500 ends it.
        """
        return AsyncStream(self._client._follow(self._type, self._id, cursor))

    def journal(
        self, *, cursor: str | None = None, limit: int | None = None
    ) -> AsyncPager[_models.Record]:
        """The agent's journal; ``limit`` is of one page."""
        return self._client._pager(
            _models.RecordPage, "journal", self._type, self._id, cursor, limit
        )


class AsyncAgentType:
    """An agent type."""

    def __init__(self, client: AsyncClient, type: str) -> None:
        _core.path(type)
        self._client = client
        self._type = type

    def stream(self) -> AsyncStream[_models.Output | outcomes.Gap]:
        """The outputs of every agent of the type as they are made.

        It cannot be resumed: after a reconnect it yields a
        :class:`~truso.outcomes.Gap`, for outputs may have been left out. It blocks and
        reconnects as the stream of an agent does.
        """
        return AsyncStream(self._client._type_stream(self._type))

    def dead(
        self, *, cursor: str | None = None, limit: int | None = None
    ) -> AsyncPager[_models.DeadLetter]:
        """The type's dead letters; ``limit`` is of one page."""
        return self._client._pager(_models.DeadLetterPage, "dead", self._type, None, cursor, limit)

    async def owners(self) -> _models.Owners:
        """Which node runs each partition."""
        return await self._client._call(
            _core.owners_request(self._type, options=self._client._options),
            lambda status, headers, body, _: _core.parse_page(
                _models.Owners, status, headers, body
            ),
        )
