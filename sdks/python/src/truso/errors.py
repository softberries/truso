"""What a call fails with.

No error prints anything that came from a request or from the body of an answer:
``repr``, ``str`` and ``args`` hold the class, the status and the code. The rest
is read from the attributes.

``maybe_stored`` is true if the command or order of the failed attempt may have
been stored all the same. It is false for every read.
"""

from __future__ import annotations

import re

# What a code of the gateway looks like. Anything else is not printed.
_PRINTABLE_CODE = re.compile(r"[a-z_]{1,64}")


class TrusoError(Exception):
    """The base of every error of this client."""


class ApiError(TrusoError):
    """The gateway answered with an error.

    The class itself is raised for a code this version does not know; the codes
    it knows each have a subclass.
    """

    status: int
    """The HTTP status."""
    code: str
    """The gateway's error code."""
    message: str
    """The gateway's message, as it was sent."""
    retry_after: float | None
    """The seconds of the ``Retry-After`` header, if it held a number of them."""
    maybe_stored: bool
    """Whether the command may have been stored all the same."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        retry_after: float | None = None,
        maybe_stored: bool = False,
    ) -> None:
        shown = code if _PRINTABLE_CODE.fullmatch(code) else "?"
        super().__init__(f"{type(self).__name__}(status={status}, code='{shown}')")
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after
        self.maybe_stored = maybe_stored

    def __repr__(self) -> str:
        return str(self)


class BadRequest(ApiError):
    """400 ``bad_request``: the request is not valid."""


class Unauthorized(ApiError):
    """401 ``unauthorized``: the token is missing or not known."""


class Forbidden(ApiError):
    """403 ``forbidden``: the token does not allow this request."""


class NotFound(ApiError):
    """404 ``not_found``: the agent type is not served."""


class WaitNotOpen(ApiError):
    """409 ``wait_not_open``: the reply's wait is not open."""

    after_retry: bool
    """Whether this answered a retry: an earlier attempt may then have closed the wait."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        retry_after: float | None = None,
        maybe_stored: bool = False,
        after_retry: bool = False,
    ) -> None:
        super().__init__(status, code, message, retry_after=retry_after, maybe_stored=maybe_stored)
        self.after_retry = after_retry


class PayloadTooLarge(ApiError):
    """413 ``payload_too_large``: the request body is too large."""


class Rejected(ApiError):
    """422 ``rejected``: the command was stored and the agent rejected it."""

    reason: str
    """The runtime's code for why; ``agent`` if the agent rejected it or failed on it."""
    partition: int
    """Where the command is stored."""
    offset: int
    """Where the command is stored."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        reason: str,
        partition: int,
        offset: int,
        retry_after: float | None = None,
        maybe_stored: bool = False,
    ) -> None:
        super().__init__(status, code, message, retry_after=retry_after, maybe_stored=maybe_stored)
        self.reason = reason
        self.partition = partition
        self.offset = offset


class StorageFailed(ApiError):
    """500 ``storage_error``: storage failed."""


class Overloaded(ApiError):
    """503 ``overloaded``: the gateway is at capacity. Nothing was stored."""


class NotReady(ApiError):
    """503 ``not_ready``: the gateway is not ready. Nothing was stored."""


class StorageUnavailable(ApiError):
    """503 ``storage_unavailable``: storage is away."""


class TransportError(TrusoError):
    """No answer: the connection failed or the attempt timed out."""

    cause_type: str
    """The class name of what the HTTP library raised."""
    maybe_stored: bool
    """Whether the command may have been stored all the same."""

    def __init__(self, cause: BaseException, *, maybe_stored: bool) -> None:
        # The cause itself is not kept: it holds the request, and that the token.
        self.cause_type = type(cause).__name__
        self.maybe_stored = maybe_stored
        super().__init__(self.cause_type)

    def __str__(self) -> str:
        # ``maybe_stored`` is set again if an earlier attempt may have stored.
        return f"TransportError(cause={self.cause_type}, maybe_stored={self.maybe_stored})"

    def __repr__(self) -> str:
        return str(self)


class UnexpectedResponse(TrusoError):
    """An answer this client cannot read, from the gateway or from something in between."""

    status: int
    """The HTTP status."""
    maybe_stored: bool
    """Whether the command may have been stored all the same."""

    def __init__(self, status: int, *, maybe_stored: bool = False) -> None:
        super().__init__(f"UnexpectedResponse(status={status})")
        self.status = status
        self.maybe_stored = maybe_stored

    def __repr__(self) -> str:
        return str(self)
