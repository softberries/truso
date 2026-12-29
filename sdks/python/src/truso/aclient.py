"""The asynchronous client: :mod:`truso.client` with ``await``.

It moves bytes and sleeps. What is sent, how an answer is read and what is
retried is decided in :mod:`truso._core`.
"""

from __future__ import annotations

import asyncio
import builtins
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, Literal, TypeVar

import httpx

from truso import _core, _models, _wire, errors, outcomes

if TYPE_CHECKING:
    # 3.10 has no typing.Self; only the type checker reads this.
    from typing_extensions import Self

_T = TypeVar("_T")
_Wait = Literal["stored", "processed", "output"]
# Status, headers, body and the number of the attempt, from 0.
_Read = Callable[[int, Mapping[str, str], bytes, int], _T]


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


class AsyncClient:
    """A client of one gateway.

    ``timeout`` is in seconds, for each attempt of an ordinary call; a waiting
    command is given longer than its ``timeout_ms``. A client passed as
    ``http`` is used and not closed.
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
        self._http = httpx.AsyncClient() if http is None else http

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

    async def _once(self, request: _core.Request) -> tuple[int, Mapping[str, str], bytes]:
        sent = self._http.build_request(
            request.method,
            self._options.base_url + request.path,
            params=request.query,
            headers=request.headers,
            content=request.content,
            timeout=request.timeout,
        )
        _wire.redact_in_logs(sent)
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
        return await self._call(
            request,
            lambda status, headers, body, attempt: _core.parse_send(
                status, headers, body, key=key, attempt=attempt
            ),
        )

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
        """Sends a command: ``bytes`` as they are, anything else as JSON."""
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
        """Answers an open wait of the agent with JSON."""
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
