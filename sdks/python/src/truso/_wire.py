"""What both clients do with ``httpx`` before a request is sent."""

from __future__ import annotations

import sys
from typing import Any

import httpx

# Every stream holds a connection for as long as it is open, so their number is not
# limited; httpx allows 100, and then lets a call wait for one until it fails.
LIMITS = httpx.Limits(max_connections=None, max_keepalive_connections=20)


class _LogSafeURL(httpx.URL):
    """A URL that does not give its path and query to a log line.

    ``httpx`` logs the URL of every request at ``INFO``, and both hold ids. Only
    ``str`` called by the ``getMessage`` of a log record, and ``repr``, are cut
    short. Everything else reads the whole URL: ``httpx`` itself (cookies), and
    a transport or an authentication that works on the URL as text.

    A changed copy (``copy_with`` and the ``copy_*_param`` methods, which call it)
    is cut short too. What ``join`` gives, or a URL made from the text, is not.
    """

    def copy_with(self, **kwargs: Any) -> httpx.URL:
        return _LogSafeURL(self, **kwargs)

    def __str__(self) -> str:
        if sys._getframe(1).f_code.co_name == "getMessage":
            return repr(self)
        return super().__str__()

    def __repr__(self) -> str:
        return f"{self.scheme}://{self.netloc.decode('ascii')}/<redacted>"


def redact_in_logs(request: httpx.Request) -> httpx.Request:
    """``request``, to be sent where it was to be, and logged without ids."""
    request.url = _LogSafeURL(request.url)
    return request
