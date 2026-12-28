"""Error answers read by the sans-IO core."""

import json
import traceback
from typing import Any

import pytest

from truso import _core, errors

CODES: list[tuple[str, int, type[errors.ApiError]]] = [
    ("bad_request", 400, errors.BadRequest),
    ("unauthorized", 401, errors.Unauthorized),
    ("forbidden", 403, errors.Forbidden),
    ("not_found", 404, errors.NotFound),
    ("wait_not_open", 409, errors.WaitNotOpen),
    ("payload_too_large", 413, errors.PayloadTooLarge),
    ("rejected", 422, errors.Rejected),
    ("storage_error", 500, errors.StorageFailed),
    ("overloaded", 503, errors.Overloaded),
    ("not_ready", 503, errors.NotReady),
    ("storage_unavailable", 503, errors.StorageUnavailable),
]


def body(code: str, message: str = "m") -> bytes:
    value: dict[str, Any] = {"error": {"code": code, "message": message}}
    if code in ("rejected", "wait_not_open"):
        value.update(status="rejected", reason="agent", partition=2, offset=5)
    return json.dumps(value).encode()


def parse(status: int, raw: bytes, *, mutating: bool = True, **headers: str) -> errors.TrusoError:
    return _core.parse_error(status, headers, raw, mutating=mutating)


@pytest.mark.parametrize(("code", "status", "cls"), CODES)
def test_each_code_is_its_class(code: str, status: int, cls: type[errors.ApiError]) -> None:
    error = _core.parse_error(status, {"Retry-After": "1"}, body(code, "why"), mutating=True)

    assert type(error) is cls
    assert isinstance(error, errors.TrusoError)
    assert (error.status, error.code, error.message) == (status, code, "why")
    assert error.retry_after == 1.0
    plain = parse(status, body(code))
    assert isinstance(plain, errors.ApiError)
    assert plain.retry_after is None


def test_retry_after_is_read_whatever_the_header_case() -> None:
    for name in ["retry-after", "Retry-After", "RETRY-AFTER"]:
        error = _core.parse_error(503, {name: " 2 "}, body("overloaded"), mutating=False)
        assert isinstance(error, errors.ApiError)
        assert error.retry_after == 2.0


@pytest.mark.parametrize(("attempt", "after_retry"), [(0, False), (1, True), (2, True)])
def test_409_is_wait_not_open_with_after_retry(attempt: int, after_retry: bool) -> None:
    with pytest.raises(errors.WaitNotOpen) as raised:
        _core.parse_send(409, {}, body("wait_not_open"), key="k", attempt=attempt)

    assert raised.value.status == 409
    assert raised.value.after_retry is after_retry
    assert not raised.value.maybe_stored


def test_422_is_rejected_with_reason() -> None:
    with pytest.raises(errors.Rejected) as raised:
        _core.parse_send(422, {}, body("rejected"), key="k", attempt=0)

    error = raised.value
    assert (error.status, error.reason, error.partition, error.offset) == (422, "agent", 2, 5)
    assert not error.maybe_stored


@pytest.mark.parametrize(("code", "status", "cls"), CODES)
@pytest.mark.parametrize("mutating", [True, False])
def test_maybe_stored_only_on_mutating_ambiguous_failures(
    code: str, status: int, cls: type[errors.ApiError], mutating: bool
) -> None:
    error = parse(status, body(code), mutating=mutating)

    assert isinstance(error, errors.ApiError)
    assert error.maybe_stored is (mutating and code in ("storage_error", "storage_unavailable"))


@pytest.mark.parametrize(
    ("status", "maybe"), [(400, False), (429, False), (500, True), (503, True)]
)
@pytest.mark.parametrize("mutating", [True, False])
def test_a_code_this_client_does_not_know_is_a_plain_api_error(
    status: int, maybe: bool, mutating: bool
) -> None:
    error = parse(status, body("brand_new_code"), mutating=mutating)

    assert type(error) is errors.ApiError
    assert (error.status, error.code) == (status, "brand_new_code")
    assert error.maybe_stored is (maybe and mutating)


def test_a_code_under_another_status_keeps_the_status_rule() -> None:
    error = parse(500, body("overloaded"))

    assert isinstance(error, errors.Overloaded)
    assert error.maybe_stored


@pytest.mark.parametrize(
    ("status", "raw"),
    [
        (502, b"<html>SENTINEL Bad Gateway</html>"),
        (502, b""),
        (500, b'{"error": {"code": "SENTINEL'),
        (400, b"SENTINEL"),
        (400, b'["SENTINEL"]'),
        (400, b'{"error": "SENTINEL"}'),
        (400, b'{"error": {"code": 7, "message": "SENTINEL"}}'),
        (400, b'{"error": {"code": "SENTINEL"}}'),
        (503, b"\xff\xfeSENTINEL"),
        (500, b"[" * 100_000),
        (422, b'{"error": {"code": "rejected", "message": "SENTINEL"}}'),
        (
            422,
            (
                b'{"error": {"code": "rejected", "message": "m"}, "reason": "SENTINEL", '
                b'"partition": "1", "offset": 2}'
            ),
        ),
        (200, body("bad_request", "SENTINEL")),
    ],
)
@pytest.mark.parametrize("mutating", [True, False])
def test_html_502_empty_body_and_truncated_json_are_unexpected_response(
    status: int, raw: bytes, mutating: bool
) -> None:
    error = parse(status, raw, mutating=mutating)

    assert type(error) is errors.UnexpectedResponse
    assert error.status == status
    assert error.maybe_stored is (mutating and not 400 <= status < 500)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert "SENTINEL" not in f"{error!r}{error}{vars(error)}{error.args}"
    with pytest.raises(errors.UnexpectedResponse) as raised:
        _core.parse_send(status, {}, raw, key=None, attempt=0)
    assert raised.value.__suppress_context__
    assert raised.value.__cause__ is None
    assert raised.value.__context__ is None


class _WithRequest(Exception):
    """Like an ``httpx`` error, which holds the request and its token."""

    def __init__(self) -> None:
        super().__init__("SENTINEL-URL")
        self.request = "SENTINEL-TOKEN"


@pytest.mark.parametrize("maybe", [True, False])
def test_transport_error_keeps_the_kind_of_its_cause_and_nothing_else(maybe: bool) -> None:
    error = errors.TransportError(_WithRequest(), maybe_stored=maybe)

    assert error.maybe_stored is maybe
    assert error.cause_type == "_WithRequest"
    assert "_WithRequest" in str(error)
    assert error.__cause__ is None
    assert "SENTINEL" not in f"{error!r}{error}{vars(error)}{error.args}"


def test_no_error_repr_or_str_holds_token_key_payload_or_body() -> None:
    options = _core.Options(base_url="http://g", token=_core.Token("SENTINEL-TOKEN"))
    request = _core.send_request(
        "t", "SENTINEL-ID", "SENTINEL-PAYLOAD", idempotency_key="SENTINEL-KEY", options=options
    )
    failures: list[errors.TrusoError] = [
        errors.TransportError(OSError("SENTINEL-TOKEN"), maybe_stored=request.mutating),
        parse(502, b"SENTINEL-BODY"),
    ]
    for code, status, _ in [*CODES, ("SENTINEL-CODE", 400, errors.ApiError)]:
        value = json.loads(body(code, "SENTINEL-MESSAGE"))
        value["extra"] = "SENTINEL-EXTRA"
        if "reason" in value:
            value["reason"] = "SENTINEL-REASON"
        failures.append(parse(status, json.dumps(value).encode()))

    for error in failures:
        shown = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        shown += f"{error!r}{error}{error.args}"
        assert "SENTINEL" not in shown, type(error).__name__


def test_an_error_shows_its_class_status_and_code() -> None:
    error = parse(404, body("not_found"))

    assert repr(error) == str(error) == "NotFound(status=404, code='not_found')"
