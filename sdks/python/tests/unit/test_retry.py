"""The retry policy."""

import json
import math
import random
from typing import Any

import pytest

from truso import _core, errors

OPTIONS = _core.Options(base_url="http://g")

REQUESTS: dict[str, _core.Request] = {
    "send": _core.send_request("t", "a", 1, options=OPTIONS),
    "reply": _core.reply_request("t", "a", "w", 1, options=OPTIONS),
    "erase": _core.erase_request("t", "a", options=OPTIONS),
    "regenerate": _core.regenerate_request("t", "a", options=OPTIONS),
    "outputs": _core.page_request("outputs", "t", "a", None, None, options=OPTIONS),
    "journal": _core.page_request("journal", "t", "a", None, None, options=OPTIONS),
    "dead": _core.page_request("dead", "t", None, None, None, options=OPTIONS),
    "owners": _core.owners_request("t", options=OPTIONS),
}
REPEATABLE = [name for name in REQUESTS if name not in ("erase", "regenerate")]


def failure(status: int, code: str, retry_after: str | None = None) -> errors.TrusoError:
    value: dict[str, Any] = {"error": {"code": code, "message": "m"}}
    value.update(reason="agent", partition=0, offset=0)
    headers = {} if retry_after is None else {"Retry-After": retry_after}
    return _core.parse_error(status, headers, json.dumps(value).encode(), mutating=True)


FAILURES: list[tuple[str, errors.TrusoError, list[str]]] = [
    ("not_ready", failure(503, "not_ready"), list(REQUESTS)),
    ("overloaded", failure(503, "overloaded"), list(REQUESTS)),
    ("transport", errors.TransportError(OSError(), maybe_stored=True), REPEATABLE),
    ("timeout", errors.TransportError(TimeoutError(), maybe_stored=True), REPEATABLE),
    ("storage_unavailable", failure(503, "storage_unavailable"), REPEATABLE),
    ("storage_error", failure(500, "storage_error"), []),
    ("bad_request", failure(400, "bad_request"), []),
    ("unauthorized", failure(401, "unauthorized"), []),
    ("forbidden", failure(403, "forbidden"), []),
    ("not_found", failure(404, "not_found"), []),
    ("wait_not_open", failure(409, "wait_not_open"), []),
    ("payload_too_large", failure(413, "payload_too_large"), []),
    ("rejected", failure(422, "rejected"), []),
    ("unknown 503", failure(503, "brand_new"), []),
    ("unknown 429", failure(429, "brand_new"), []),
    ("not_ready under 500", failure(500, "not_ready"), []),
    ("overloaded under 400", failure(400, "overloaded"), []),
    ("storage_unavailable under 500", failure(500, "storage_unavailable"), []),
    ("html 503", _core.parse_error(503, {}, b"<html>", mutating=True), REPEATABLE),
    ("html 500", _core.parse_error(500, {}, b"<html>", mutating=True), []),
    ("plain", errors.TrusoError(), []),
]


@pytest.mark.parametrize("operation", list(REQUESTS))
@pytest.mark.parametrize(("name", "error", "retried"), FAILURES, ids=[f[0] for f in FAILURES])
def test_what_is_retried(
    operation: str, name: str, error: errors.TrusoError, retried: list[str]
) -> None:
    delay = _core.RetryPolicy(3, random.Random(1)).next_delay(REQUESTS[operation], 0, error)

    assert (delay is not None) is (operation in retried)


def test_backoff_doubles_to_the_cap_with_full_jitter() -> None:
    policy = _core.RetryPolicy(100, random.Random(7))
    expected = random.Random(7)
    ceilings = [0.1, 0.2, 0.4, 0.8, 1.6, 3.2, 5.0, 5.0, 5.0]
    error = failure(503, "not_ready")

    for attempt, ceiling in enumerate(ceilings):
        delay = policy.next_delay(REQUESTS["send"], attempt, error)
        assert delay == expected.uniform(0, ceiling)


def test_backoff_of_a_huge_attempt_stays_at_the_cap() -> None:
    policy = _core.RetryPolicy(10**9, random.Random(1))

    delay = policy.next_delay(REQUESTS["send"], 100_000, failure(503, "not_ready"))

    assert delay is not None
    assert 0 <= delay <= 5.0


@pytest.mark.parametrize(
    ("header", "honoured"),
    [
        ("0", 0.0),
        ("1", 1.0),
        ("30", 30.0),
        ("31", 30.0),
        ("999999999999", 30.0),
        ("9" * 5000, 30.0),
        (None, None),
        ("", None),
        ("soon", None),
        ("-1", None),
        ("1.5", None),
        ("1, 1", None),
        ("nan", None),
        ("inf", None),
        ("1e999", None),
        ("١", None),
        ("²", None),
        ("Wed, 21 Oct 2026 07:28:00 GMT", None),
    ],
)
def test_retry_after_absent_zero_huge_and_garbage(
    header: str | None, honoured: float | None
) -> None:
    policy = _core.RetryPolicy(3, random.Random(3))

    delay = policy.next_delay(REQUESTS["send"], 0, failure(503, "overloaded", header))

    assert delay is not None and math.isfinite(delay)
    if honoured is None:
        assert delay == random.Random(3).uniform(0, 0.1)
    else:
        assert delay == honoured


def test_stops_after_max_retries() -> None:
    policy = _core.RetryPolicy(3, None)
    error = failure(503, "not_ready")

    delays = [policy.next_delay(REQUESTS["send"], attempt, error) for attempt in range(5)]

    assert [delay is not None for delay in delays] == [True, True, True, False, False]


def test_max_retries_zero_never_retries() -> None:
    policy = _core.RetryPolicy(0, None)

    for _, error, _retried in FAILURES:
        for request in REQUESTS.values():
            assert policy.next_delay(request, 0, error) is None


@pytest.mark.parametrize("operation", list(REQUESTS))
@pytest.mark.parametrize("status", [502, 503, 504])
def test_a_proxys_answer_is_retried_like_a_transport_error(operation: str, status: int) -> None:
    error = _core.parse_error(status, {"Retry-After": "7"}, b"<html>", mutating=True)

    delay = _core.RetryPolicy(3, random.Random(3)).next_delay(REQUESTS[operation], 0, error)

    if operation in REPEATABLE:
        # The backoff: a proxy's header is not the gateway's.
        assert delay == random.Random(3).uniform(0, 0.1)
    else:
        assert delay is None


@pytest.mark.parametrize("status", [200, 302, 418, 500, 501, 505])
def test_no_other_unreadable_answer_is_retried(status: int) -> None:
    error = errors.UnexpectedResponse(status)

    assert _core.RetryPolicy(3, None).next_delay(REQUESTS["outputs"], 0, error) is None


@pytest.mark.parametrize("header", ["9" * 400, "9" * 5000])
def test_retry_after_is_always_finite(header: str) -> None:
    error = failure(503, "overloaded", header)

    assert isinstance(error, errors.ApiError)
    assert error.retry_after is not None and math.isfinite(error.retry_after)
