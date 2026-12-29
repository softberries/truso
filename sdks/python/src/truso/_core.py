"""The part of the client that does no I/O.

It turns a call into a :class:`Request`, an HTTP answer into an outcome or an
error, and decides what is retried. The sync and async clients only move bytes.

The envelope of an answer (``status``, ``error.code`` and the like) is read with
explicit checks, not through the generated models, which are closed: a newer
gateway may send a code this version does not know. The models read the data
only.

A ``ValidationError`` or ``JSONDecodeError`` holds what it refused, so none is
ever chained to an error raised here.
"""

from __future__ import annotations

import json
import random
import re
import sys
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol, TypeVar
from urllib.parse import quote, urlsplit

from pydantic import ValidationError

from truso import _models, errors, outcomes
from truso._base import RedactedModel
from truso._sse import SseEvent

_USER_AGENT = "truso-python/0.0.0"

# The gateway's request timeout, which storing a waiting command is given, its
# default wait, and a margin, so that it answers before the client gives up.
_STORE_SECONDS = 30.0
_DEFAULT_WAIT_MS = 30_000
_MARGIN_SECONDS = 5.0
_STREAM_IDLE_SECONDS = 45.0

_BACKOFF_FIRST = 0.1
_BACKOFF_CAP = 5.0
_RETRY_AFTER_CAP = 30.0
# Far above any wait, and keeps a huge header from reading as infinity.
_RETRY_AFTER_READ_CAP = float(2**31)
# What something between the client and the gateway answers when it is away.
_PROXY_STATUSES = (502, 503, 504)

# What can be a header value as it is: visible ASCII, with spaces inside. An
# HTTP library refuses other values with an error that quotes them.
_HEADER_VALUE = re.compile(r"[!-~]([ -~]*[!-~])?")
_SECONDS = re.compile(r"[0-9]+")

_ERRORS: dict[str, type[errors.ApiError]] = {
    "bad_request": errors.BadRequest,
    "unauthorized": errors.Unauthorized,
    "forbidden": errors.Forbidden,
    "not_found": errors.NotFound,
    "wait_not_open": errors.WaitNotOpen,
    "payload_too_large": errors.PayloadTooLarge,
    "rejected": errors.Rejected,
    "storage_error": errors.StorageFailed,
    "overloaded": errors.Overloaded,
    "not_ready": errors.NotReady,
    "storage_unavailable": errors.StorageUnavailable,
}
# Answered before anything is sent to storage.
_NOTHING_STORED = (errors.Overloaded, errors.NotReady)

_Model = TypeVar("_Model", bound=RedactedModel)
_Item = TypeVar("_Item")


class Page(Protocol[_Item]):
    """What a page of any listing holds."""

    items: list[_Item]
    more: bool
    next: str


class Token:
    """A bearer token, which is never printed."""

    def __init__(self, value: str) -> None:
        if not _HEADER_VALUE.fullmatch(value):
            raise ValueError("the token must be visible ASCII, without surrounding spaces")
        self._value = value

    def reveal(self) -> str:
        """The token itself, for the ``Authorization`` header."""
        return self._value

    def __repr__(self) -> str:
        return "<token>"


@dataclass(frozen=True)
class Options:
    """How a client calls the gateway."""

    base_url: str
    timeout: float = 30.0
    """The longest wait, in seconds, of an attempt for a connection or for data.

    An attempt as a whole can take longer. A waiting command is given more.
    """
    max_retries: int = 3
    max_reconnects: int | None = None
    """Of a stream; ``None`` for no limit."""
    idle_timeout: float = _STREAM_IDLE_SECONDS
    """Seconds without a byte after which a stream reconnects."""
    user_agent: str = _USER_AGENT
    token: Token | None = None


@dataclass(frozen=True, repr=False)
class Request:
    """One HTTP request, to be sent as it is, and again on a retry."""

    method: str
    path: str
    """Below the base URL, already percent-encoded."""
    query: dict[str, str]
    headers: dict[str, str]
    content: bytes | None
    timeout: float
    """Seconds, as :attr:`Options.timeout`; of a stream, the longest silence."""
    mutating: bool
    """Whether it may store a command or an order."""
    keyed: bool
    """Whether it has an ``Idempotency-Key``, so that a repeat is not applied twice."""

    def __repr__(self) -> str:
        # It holds the token, the payload and ids.
        return f"Request(method='{self.method}', <redacted>)"


def path(*segments: str) -> str:
    """``/v1/`` and the segments, each percent-encoded so that it stays one segment."""
    if "" in segments:
        raise ValueError("an agent type, an agent id and a wait id may not be empty")
    encoded: list[str] | None
    try:
        encoded = [quote(segment, safe="") for segment in segments]
    except UnicodeEncodeError:
        encoded = None
    if encoded is None:
        # The error would hold the segment.
        raise ValueError("a path segment is not valid Unicode") from None
    # An HTTP library resolves `.` and `..` away unless they are encoded.
    return "/v1/" + "/".join(
        part.replace(".", "%2E") if part in (".", "..") else part for part in encoded
    )


def _headers(options: Options, accept: str = "application/json") -> dict[str, str]:
    headers = {"Accept": accept, "User-Agent": options.user_agent}
    if options.token is not None:
        headers["Authorization"] = f"Bearer {options.token.reveal()}"
    return headers


def _is_bytes(value: object) -> bool:
    return isinstance(value, (bytes, bytearray, memoryview))


def _encode(payload: Any) -> bytes:
    try:
        return json.dumps(payload, allow_nan=False, separators=(",", ":")).encode()
    except (TypeError, ValueError, RecursionError):
        pass
    # The error would quote the payload's keys or values.
    raise TypeError("the payload is not JSON serializable") from None


def _command(
    segments: tuple[str, ...],
    *,
    wait: str | None,
    timeout_ms: int | None,
    options: Options,
    content: bytes | None = None,
    content_type: str | None = None,
    key: str | None = None,
    generator: str | None = None,
) -> Request:
    query: dict[str, str] = {}
    if wait is not None:
        query["wait"] = wait
    if timeout_ms is not None:
        # A bool is an int to Python only.
        if type(timeout_ms) is not int:
            raise TypeError("timeout_ms is an int")
        if timeout_ms < 0:
            raise ValueError("timeout_ms may not be negative")
        query["timeout_ms"] = str(timeout_ms)
    if generator is not None:
        query["generator"] = generator
    headers = _headers(options)
    if content_type is not None:
        headers["Content-Type"] = content_type
    if key is not None:
        headers["Idempotency-Key"] = key
    timeout = options.timeout
    if wait not in (None, "stored"):
        waited_ms = _DEFAULT_WAIT_MS if timeout_ms is None else timeout_ms
        timeout = max(timeout, _STORE_SECONDS + waited_ms / 1000 + _MARGIN_SECONDS)
    return Request(
        method="POST",
        path=path(*segments),
        query=query,
        headers=headers,
        content=content,
        timeout=timeout,
        mutating=True,
        keyed=key is not None,
    )


def _key(given: str | None) -> str:
    if given is None:
        return str(uuid.uuid4())
    if len(given) > 256 or not _HEADER_VALUE.fullmatch(given):
        raise ValueError(
            "an idempotency key is 1 to 256 visible ASCII characters, with spaces only inside"
        )
    return given


def send_request(
    type: str,
    id: str,
    payload: Any,
    *,
    wait: str | None = None,
    timeout_ms: int | None = None,
    idempotency_key: str | None = None,
    options: Options,
) -> Request:
    """``sendCommand``. Bytes are sent as they are, anything else as JSON."""
    if _is_bytes(payload):
        content, content_type = bytes(payload), "application/octet-stream"
    else:
        content, content_type = _encode(payload), "application/json"
    return _command(
        ("types", type, "agents", id, "commands"),
        wait=wait,
        timeout_ms=timeout_ms,
        options=options,
        content=content,
        content_type=content_type,
        key=_key(idempotency_key),
    )


def reply_request(
    type: str,
    id: str,
    wait_id: str,
    body: Any,
    *,
    wait: str | None = None,
    timeout_ms: int | None = None,
    idempotency_key: str | None = None,
    options: Options,
) -> Request:
    """``reply``. The body is JSON; bytes are refused with ``TypeError``."""
    if _is_bytes(body):
        raise TypeError("a reply is JSON, not bytes")
    return _command(
        ("types", type, "agents", id, "waits", wait_id, "reply"),
        wait=wait,
        timeout_ms=timeout_ms,
        options=options,
        content=_encode(body),
        content_type="application/json",
        key=_key(idempotency_key),
    )


def erase_request(
    type: str,
    id: str,
    *,
    wait: str | None = None,
    timeout_ms: int | None = None,
    options: Options,
) -> Request:
    """``erase``, which takes no body and no key."""
    return _command(
        ("types", type, "agents", id, "erase"),
        wait=wait,
        timeout_ms=timeout_ms,
        options=options,
    )


def regenerate_request(
    type: str,
    id: str,
    *,
    generator: str | None = None,
    wait: str | None = None,
    timeout_ms: int | None = None,
    options: Options,
) -> Request:
    """``regenerate``, which takes no body and no key."""
    return _command(
        ("types", type, "agents", id, "regenerate"),
        wait=wait,
        timeout_ms=timeout_ms,
        options=options,
        generator=generator,
    )


def _get(
    segments: tuple[str, ...],
    *,
    options: Options,
    query: dict[str, str] | None = None,
) -> Request:
    return Request(
        method="GET",
        path=path(*segments),
        query=query or {},
        headers=_headers(options),
        content=None,
        timeout=options.timeout,
        mutating=False,
        keyed=False,
    )


def page_request(
    kind: str,
    type: str,
    id: str | None,
    cursor: str | None,
    limit: int | None,
    *,
    options: Options,
) -> Request:
    """A page of ``outputs`` or ``journal`` of an agent, or of ``dead`` of a type."""
    if kind in ("outputs", "journal") and id is not None:
        segments: tuple[str, ...] = ("types", type, "agents", id, kind)
    elif kind == "dead" and id is None:
        segments = ("types", type, kind)
    else:
        raise ValueError("outputs and journal are of an agent, dead is of an agent type")
    query: dict[str, str] = {}
    if cursor is not None:
        query["cursor"] = cursor
    if limit is not None:
        query["limit"] = str(limit)
    return _get(segments, options=options, query=query)


def owners_request(type: str, *, options: Options) -> Request:
    """``owners``."""
    return _get(("types", type, "owners"), options=options)


def stream_request(
    type: str, id: str | None, last_event_id: int | None, *, options: Options
) -> Request:
    """The output stream of an agent, or with no ``id`` of a whole type.

    A type's stream has no event ids, so it cannot be resumed.
    """
    if id is None and last_event_id is not None:
        raise ValueError("the stream of an agent type cannot be resumed")
    segments: tuple[str, ...] = ("types", type)
    if id is not None:
        segments += ("agents", id)
    headers = _headers(options, accept="text/event-stream")
    if last_event_id is not None:
        headers["Last-Event-ID"] = str(last_event_id)
    return Request(
        method="GET",
        path=path(*segments, "outputs"),
        query={},
        headers=headers,
        content=None,
        timeout=options.idle_timeout,
        mutating=False,
        keyed=False,
    )


def base_url(url: str) -> str:
    """``url`` without a trailing slash, if requests can be made below it.

    No message quotes it: it may hold a password.
    """
    # Anywhere: with an unencoded `/` in a password the `@` is not in the host part.
    if "@" in url:
        raise ValueError("the base URL may not hold a user or a password: pass a token")
    try:
        parts = urlsplit(url)
        # Read for its check: a port that is no number is refused here.
        _ = parts.port
    except ValueError:
        parts = None
    if (
        parts is None
        or parts.scheme not in ("http", "https")
        or not parts.netloc
        or "?" in url
        or "#" in url
    ):
        raise ValueError("the base URL is http:// or https://, a host, and at most a path")
    return url.rstrip("/")


def ready_request(*, options: Options) -> Request:
    """``GET /readyz``, which needs no token."""
    return Request(
        method="GET",
        path="/readyz",
        query={},
        headers={"User-Agent": options.user_agent},
        content=None,
        timeout=options.timeout,
        mutating=False,
        keyed=False,
    )


# The errors of a call that failed, which say what became of its command.
FAILURES = (errors.ApiError, errors.TransportError, errors.UnexpectedResponse)
# Of a ``ValueError``. The error of the HTTP library is not chained: it may quote the URL.
URL_REFUSED = (
    "the URL of the request is not valid: a type, an id or a cursor is too long, "
    "or the base URL is malformed"
)


def carry_maybe_stored(failure: errors.TrusoError, earlier: bool) -> bool:
    """Marks ``failure`` as ``maybe_stored`` if an ``earlier`` attempt of its call was.

    Returns whether any attempt up to this one was.
    """
    if not isinstance(failure, FAILURES):
        return earlier
    failure.maybe_stored = failure.maybe_stored or earlier
    return failure.maybe_stored


def _object(body: bytes) -> dict[str, Any] | None:
    """The body as a JSON object, or ``None``."""
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _model(model: type[_Model], value: object) -> _Model | None:
    try:
        return model.model_validate(value)
    except ValidationError:
        return None


def _int(value: object) -> int | None:
    # A bool is an int to Python, not to the wire.
    return value if type(value) is int else None


def _retry_after(headers: Mapping[str, str]) -> float | None:
    """The seconds of ``Retry-After``. A date is not read: there is no clock here."""
    for name, value in headers.items():
        if name.lower() == "retry-after":
            seconds = value.strip()
            if not _SECONDS.fullmatch(seconds):
                return None
            return min(float(seconds), _RETRY_AFTER_READ_CAP)
    return None


def _unexpected(status: int, mutating: bool) -> errors.UnexpectedResponse:
    # Only a 4xx says that nothing was done.
    return errors.UnexpectedResponse(status, maybe_stored=mutating and not 400 <= status < 500)


def parse_error(
    status: int, headers: Mapping[str, str], body: bytes, *, mutating: bool
) -> errors.TrusoError:
    """The error of an answer that is not a success."""
    value = _object(body) if status >= 400 else None
    error = None if value is None else value.get("error")
    if value is None or not isinstance(error, dict):
        return _unexpected(status, mutating)
    code, message = error.get("code"), error.get("message")
    if not isinstance(code, str) or not isinstance(message, str):
        return _unexpected(status, mutating)

    cls = _ERRORS.get(code, errors.ApiError)
    retry_after = _retry_after(headers)
    nothing_stored = status == 503 and cls in _NOTHING_STORED
    maybe_stored = mutating and status >= 500 and not nothing_stored
    if cls is errors.Rejected:
        reason = value.get("reason")
        partition, offset = _int(value.get("partition")), _int(value.get("offset"))
        if not isinstance(reason, str) or partition is None or offset is None:
            return _unexpected(status, mutating)
        return errors.Rejected(
            status,
            code,
            message,
            reason=reason,
            partition=partition,
            offset=offset,
            retry_after=retry_after,
            maybe_stored=maybe_stored,
        )
    return cls(status, code, message, retry_after=retry_after, maybe_stored=maybe_stored)


def _outcome(
    status: int, value: dict[str, Any], key: str | None, attempt: int
) -> outcomes.SendOutcome | None:
    """The outcome of a 200 or 202, or ``None`` if it cannot be read."""
    partition, offset = _int(value.get("partition")), _int(value.get("offset"))
    if partition is None or offset is None:
        return None
    seq = _int(value.get("seq"))
    if seq is None and value.get("seq") is not None:
        return None
    match status, value.get("status"):
        case 202, "stored":
            return outcomes.Stored(partition, offset, key)
        case 202, "pending":
            return outcomes.Pending(partition, offset, key, seq)
        case 200, "duplicate":
            return outcomes.Duplicate(partition, offset, key, after_retry=attempt > 0)
        case 200, "accepted" if seq is not None:
            output = None
            if value.get("output") is not None:
                output = _model(_models.Output, value["output"])
                if output is None:
                    return None
            return outcomes.Accepted(partition, offset, key, seq, output)
    return None


def parse_send(
    status: int,
    headers: Mapping[str, str],
    body: bytes,
    *,
    key: str | None,
    attempt: int,
) -> outcomes.SendOutcome:
    """The outcome of ``send``, ``reply``, ``erase`` or ``regenerate``.

    ``attempt`` counts from 0. Raises an :class:`~truso.errors.ApiError` or
    :class:`~truso.errors.UnexpectedResponse`.
    """
    if status in (200, 202):
        value = _object(body)
        outcome = None if value is None else _outcome(status, value, key, attempt)
        if outcome is None:
            raise _unexpected(status, mutating=True) from None
        return outcome
    error = parse_error(status, headers, body, mutating=True)
    if isinstance(error, errors.WaitNotOpen):
        error.after_retry = attempt > 0
    raise error from None


def parse_page(model: type[_Model], status: int, headers: Mapping[str, str], body: bytes) -> _Model:
    """A page or the owners, read as ``model``."""
    if status != 200:
        raise parse_error(status, headers, body, mutating=False) from None
    value = _object(body)
    page = None if value is None else _model(model, value)
    if page is None:
        raise _unexpected(status, mutating=False) from None
    return page


def backoff(attempt: int, rng: random.Random) -> float:
    """100 ms doubling to 5 s, with full jitter; ``attempt`` counts from 0."""
    # The exponent is bounded: the cap is reached long before.
    ceiling = min(_BACKOFF_CAP, _BACKOFF_FIRST * 2 ** min(attempt, 16))
    return rng.uniform(0, ceiling)


class RetryPolicy:
    """What is retried, and after how long."""

    def __init__(self, max_retries: int, rng: random.Random | None = None) -> None:
        self.max_retries = max_retries
        self._random = rng or random.Random()

    def next_delay(
        self, request: Request, attempt: int, failure: errors.TrusoError
    ) -> float | None:
        """Seconds to wait before the next attempt, or ``None`` not to retry.

        ``attempt`` is that of the attempt that failed, from 0.
        """
        if attempt >= self.max_retries:
            return None
        # A repeat of a read, or of a command with a key, does no harm.
        repeatable = not request.mutating or request.keyed
        retry_after = None
        match failure:
            case errors.Overloaded(status=503) | errors.NotReady(status=503):
                retry_after = failure.retry_after
            case errors.StorageUnavailable(status=503) if repeatable:
                retry_after = failure.retry_after
            case errors.TransportError() if repeatable:
                pass
            case errors.UnexpectedResponse() if repeatable and failure.status in _PROXY_STATUSES:
                pass
            case _:
                return None
        if retry_after is not None:
            return min(retry_after, _RETRY_AFTER_CAP)
        return backoff(attempt, self._random)


class StreamEnded(Exception):
    """The gateway, or something in between, ended a stream."""


def is_event_stream(status: int, headers: Mapping[str, str]) -> bool:
    """Whether an answer is the stream that was asked for."""
    for name, value in headers.items():
        if name.lower() == "content-type":
            essence = value.partition(";")[0].strip().lower()
            return status == 200 and essence == "text/event-stream"
    return False


def parse_event(event: SseEvent) -> _models.Output | outcomes.Gap | None:
    """What an event of an output stream says; ``None`` for a kind not known here."""
    if event.event == "gap":
        return outcomes.Gap()
    if event.event != "output":
        return None
    value = _object(event.data.encode())
    output = None if value is None else _model(_models.Output, value)
    if output is None:
        # Skipped, it would be missing without a word.
        raise _unexpected(200, mutating=False) from None
    return output


def resume_after(last_seq: int | None, connected: bool) -> int | None:
    """The ``Last-Event-ID`` to open an agent's stream with.

    With no output to resume after, a stream that was open before asks from 0,
    which the gateway answers with a gap.
    """
    return 0 if last_seq is None and connected else last_seq


class Reconnects:
    """When a stream connects again, and how often without hearing anything."""

    def __init__(self, max_reconnects: int | None, rng: random.Random | None = None) -> None:
        self._max = max_reconnects
        # What a read is retried on, without its limit.
        self._rules = RetryPolicy(sys.maxsize, rng)
        self._attempts = 0

    def received(self) -> None:
        """Something arrived, so the next failure is the first one again."""
        self._attempts = 0

    def next_delay(self, request: Request, failure: errors.TrusoError) -> float | None:
        """Seconds to wait before connecting again, or ``None`` to give up."""
        if self._max is not None and self._attempts >= self._max:
            return None
        delay = self._rules.next_delay(request, self._attempts, failure)
        if delay is not None:
            self._attempts += 1
        return delay


class FollowState:
    """Where a ``follow`` is: paging through what is stored, or reading the stream.

    It pages until there is no more, then reads the stream. A gap in the stream
    makes it page again, after which it reads on from the same stream. No output
    is passed on whose seq is not above the last one that was.
    """

    def __init__(self, cursor: str | None) -> None:
        self.cursor = cursor
        """Where the next page is read from."""
        self.paging = True
        """Whether a page is to be read before the stream is."""
        self._last_seq: int | None = None

    @property
    def last_event_id(self) -> int:
        """What the stream is opened after: 0, which finds a gap, with nothing seen."""
        return 0 if self._last_seq is None else self._last_seq

    def take(self, output: _models.Output) -> bool:
        """Whether ``output`` is new, and so to be passed on."""
        if self._last_seq is not None and output.seq <= self._last_seq:
            return False
        self._last_seq = output.seq
        return True

    def paged(self, page: Page[_models.Output]) -> list[_models.Output]:
        """Moves past a page that was read; returns its new outputs."""
        self.cursor, self.paging = page.next, page.more
        return [output for output in page.items if self.take(output)]

    def gap(self) -> None:
        """The stream may have left something out."""
        self.paging = True
