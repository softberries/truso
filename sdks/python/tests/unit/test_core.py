"""Requests built and successful answers read by the sans-IO core."""

import json
import uuid
from typing import Any
from urllib.parse import unquote

import pytest

from truso import _core, _models, errors, outcomes
from truso._base import RedactedModel

OPTIONS = _core.Options(base_url="http://gateway", token=_core.Token("SECRET-TOKEN"))
ANONYMOUS = _core.Options(base_url="http://gateway")


def send(payload: Any = None, **kwargs: Any) -> _core.Request:
    return _core.send_request("counter", "a", payload, options=OPTIONS, **kwargs)


def answer(status: int, value: Any, *, key: str | None = "k", attempt: int = 0) -> Any:
    body = json.dumps(value).encode()
    return _core.parse_send(status, {}, body, key=key, attempt=attempt)


@pytest.mark.parametrize("agent_id", ["a/b", "50%", "x y", "zażółć", "q?#", "a%2Fb", ".", ".."])
def test_agent_id_with_slash_percent_space_and_unicode_is_one_segment(agent_id: str) -> None:
    built = _core.path("types", "counter", "agents", agent_id, "journal")

    parts = built.split("/")
    assert parts[:5] == ["", "v1", "types", "counter", "agents"]
    assert parts[6:] == ["journal"]
    assert unquote(parts[5]) == agent_id
    assert parts[5] not in (".", "..")
    assert parts[5].isascii()
    assert not set(" ?#") & set(parts[5])


def test_a_segment_that_cannot_be_encoded_is_refused_without_showing_it() -> None:
    with pytest.raises(ValueError) as refused:
        _core.path("types", "counter", "agents", "SENTINEL\ud800")

    assert "SENTINEL" not in str(refused.value)
    assert refused.value.__context__ is None or refused.value.__suppress_context__


def test_every_route_has_its_method_path_and_query() -> None:
    o = OPTIONS
    cases = [
        (send(), "POST", "/v1/types/counter/agents/a/commands", {}),
        (
            send(wait="output", timeout_ms=5),
            "POST",
            "/v1/types/counter/agents/a/commands",
            {"wait": "output", "timeout_ms": "5"},
        ),
        (
            _core.reply_request("t", "a", "w/1", 1, options=o),
            "POST",
            "/v1/types/t/agents/a/waits/w%2F1/reply",
            {},
        ),
        (_core.erase_request("t", "a", options=o), "POST", "/v1/types/t/agents/a/erase", {}),
        (
            _core.regenerate_request("t", "a", generator="g", wait="processed", options=o),
            "POST",
            "/v1/types/t/agents/a/regenerate",
            {"wait": "processed", "generator": "g"},
        ),
        (
            _core.page_request("outputs", "t", "a", None, None, options=o),
            "GET",
            "/v1/types/t/agents/a/outputs",
            {},
        ),
        (
            _core.page_request("journal", "t", "a", "c", 2, options=o),
            "GET",
            "/v1/types/t/agents/a/journal",
            {"cursor": "c", "limit": "2"},
        ),
        (
            _core.page_request("dead", "t", None, "", None, options=o),
            "GET",
            "/v1/types/t/dead",
            {"cursor": ""},
        ),
        (_core.owners_request("t", options=o), "GET", "/v1/types/t/owners", {}),
        (
            _core.stream_request("t", "a", None, options=o),
            "GET",
            "/v1/types/t/agents/a/outputs",
            {},
        ),
        (_core.stream_request("t", None, None, options=o), "GET", "/v1/types/t/outputs", {}),
    ]

    for request, method, path, query in cases:
        assert (request.method, request.path, request.query) == (method, path, query)
        assert request.mutating == (method == "POST")


@pytest.mark.parametrize(
    ("kind", "agent_id"), [("outputs", None), ("journal", None), ("dead", "a"), ("owners", "a")]
)
def test_page_request_refuses_a_listing_that_does_not_exist(
    kind: str, agent_id: str | None
) -> None:
    with pytest.raises(ValueError):
        _core.page_request(kind, "t", agent_id, None, None, options=OPTIONS)


def test_json_payload_and_bytes_payload_content_types() -> None:
    for payload in [{"a": [1, "ż"]}, [1], "text", 3, True, None]:
        request = send(payload)
        assert request.headers["Content-Type"] == "application/json"
        assert request.content is not None
        assert json.loads(request.content) == payload
    for raw in [b"\x00\xff", bytearray(b"\x00\xff"), memoryview(b"\x00\xff")]:
        request = send(raw)
        assert request.headers["Content-Type"] == "application/octet-stream"
        assert request.content == b"\x00\xff"
        assert type(request.content) is bytes


@pytest.mark.parametrize(
    "payload", [{"SENTINEL": object()}, {"SENTINEL": float("nan")}, {("SENTINEL",): 1}]
)
def test_a_payload_that_is_not_json_is_refused_without_showing_it(payload: Any) -> None:
    with pytest.raises(TypeError) as refused:
        send(payload)

    assert "SENTINEL" not in str(refused.value)
    assert refused.value.__suppress_context__
    assert refused.value.__cause__ is None
    assert not getattr(refused.value, "__notes__", None)


@pytest.mark.parametrize("body", [b"x", bytearray(b"x"), memoryview(b"x")])
def test_reply_refuses_bytes(body: Any) -> None:
    with pytest.raises(TypeError):
        _core.reply_request("t", "a", "w", body, options=OPTIONS)


def test_send_sets_a_uuid4_key_and_keeps_a_given_one() -> None:
    reply = _core.reply_request("t", "a", "w", 1, options=OPTIONS)
    for request in [send(), reply]:
        key = request.headers["Idempotency-Key"]
        assert uuid.UUID(key).version == 4
        assert str(uuid.UUID(key)) == key
        assert request.keyed
    assert send().headers["Idempotency-Key"] != send().headers["Idempotency-Key"]

    assert send(idempotency_key="my key 1").headers["Idempotency-Key"] == "my key 1"
    assert send(idempotency_key="k" * 256).headers["Idempotency-Key"] == "k" * 256
    given = _core.reply_request("t", "a", "w", 1, idempotency_key="r", options=OPTIONS)
    assert given.headers["Idempotency-Key"] == "r"


@pytest.mark.parametrize("key", ["", "SENTINEL\n", "SENTINELż", " SENTINEL", "SENTINEL " * 40])
def test_a_key_that_cannot_be_a_header_is_refused_without_showing_it(key: str) -> None:
    with pytest.raises(ValueError) as refused:
        send(idempotency_key=key)

    assert "SENTINEL" not in str(refused.value)


@pytest.mark.parametrize("token", ["", "SENTINEL\n", "SENTINELż", "SENTINEL "])
def test_a_token_that_cannot_be_a_header_is_refused_without_showing_it(token: str) -> None:
    with pytest.raises(ValueError) as refused:
        _core.Token(token)

    assert "SENTINEL" not in str(refused.value)


def test_waiting_send_timeout_is_30_plus_wait_plus_5_or_the_clients_if_longer() -> None:
    slow = _core.Options(base_url="http://gateway", timeout=7.0)
    for wait in ["processed", "output"]:
        assert send(wait=wait).timeout == 65.0
        assert send(wait=wait, timeout_ms=1500).timeout == 36.5
        assert send(wait=wait, timeout_ms=120_000).timeout == 155.0
        builders = [
            _core.send_request("t", "a", 1, wait=wait, options=slow),
            _core.reply_request("t", "a", "w", 1, wait=wait, options=slow),
            _core.erase_request("t", "a", wait=wait, options=slow),
            _core.regenerate_request("t", "a", wait=wait, options=slow),
        ]
        assert [request.timeout for request in builders] == [65.0] * 4
    for wait_value in [None, "stored"]:
        assert send(wait=wait_value, timeout_ms=1500).timeout == 30.0
        assert _core.send_request("t", "a", 1, wait=wait_value, options=slow).timeout == 7.0
    # A longer timeout of the client's is not cut.
    patient = _core.Options(base_url="http://gateway", timeout=100.0)
    assert _core.send_request("t", "a", 1, wait="output", options=patient).timeout == 100.0
    assert _core.erase_request("t", "a", wait="processed", options=patient).timeout == 100.0
    longer = _core.reply_request(
        "t", "a", "w", 1, wait="processed", timeout_ms=120_000, options=patient
    )
    assert longer.timeout == 155.0
    assert _core.owners_request("t", options=slow).timeout == 7.0
    assert _core.page_request("dead", "t", None, None, None, options=slow).timeout == 7.0


def test_erase_and_regenerate_carry_no_key() -> None:
    for request in [
        _core.erase_request("t", "a", options=OPTIONS),
        _core.regenerate_request("t", "a", options=OPTIONS),
    ]:
        assert "Idempotency-Key" not in request.headers
        assert "Content-Type" not in request.headers
        assert request.content is None
        assert request.mutating
        assert not request.keyed


def test_stream_request_headers() -> None:
    first = _core.stream_request("t", "a", None, options=OPTIONS)
    assert first.headers["Accept"] == "text/event-stream"
    assert "Last-Event-ID" not in first.headers
    assert first.timeout == 45.0
    assert not first.mutating
    for last in [0, 12]:
        resumed = _core.stream_request("t", "a", last, options=OPTIONS)
        assert resumed.headers["Last-Event-ID"] == str(last)
    # The gateway answers 400 to a resumption of a type's stream.
    with pytest.raises(ValueError):
        _core.stream_request("t", None, 1, options=OPTIONS)


def test_authorization_and_user_agent_headers() -> None:
    requests = [
        send(),
        _core.owners_request("t", options=OPTIONS),
        _core.stream_request("t", "a", None, options=OPTIONS),
    ]
    for request in requests:
        assert request.headers["Authorization"] == "Bearer SECRET-TOKEN"
        assert request.headers["User-Agent"] == "truso-python/0.0.0"
    anonymous = _core.owners_request("t", options=ANONYMOUS)
    assert "Authorization" not in anonymous.headers
    assert anonymous.headers["Accept"] == "application/json"


def test_defaults_of_the_options() -> None:
    options = _core.Options(base_url="http://gateway")

    assert options.timeout == 30.0
    assert options.max_retries == 3
    assert options.max_reconnects is None
    assert options.user_agent == "truso-python/0.0.0"


def test_reprs_of_request_token_and_options_show_no_secret() -> None:
    request = _core.send_request(
        "SENTINEL-TYPE",
        "SENTINEL-ID",
        "SENTINEL-PAYLOAD",
        idempotency_key="SENTINEL-KEY",
        wait="output",
        options=OPTIONS,
    )

    assert repr(request) == str(request) == "Request(method='POST', <redacted>)"
    assert repr(_core.Token("SECRET-TOKEN")) == str(_core.Token("SECRET-TOKEN")) == "<token>"
    assert f"{_core.Token('SECRET-TOKEN')}" == "<token>"
    assert "SECRET-TOKEN" not in repr(OPTIONS)


PLACE = {"partition": 3, "offset": 41}
OUTPUT = {"agent_id": "a", "codec": "json", "seq": 9, "payload": {"v": 1}, **PLACE}


def test_202_stored() -> None:
    outcome = answer(202, {"status": "stored", **PLACE})

    assert outcome == outcomes.Stored(partition=3, offset=41, idempotency_key="k")


@pytest.mark.parametrize(("extra", "seq"), [({}, None), ({"seq": 7}, 7)])
def test_202_pending_with_and_without_seq(extra: dict[str, int], seq: int | None) -> None:
    outcome = answer(202, {"status": "pending", **PLACE, **extra})

    assert outcome == outcomes.Pending(partition=3, offset=41, idempotency_key="k", seq=seq)


def test_200_accepted_without_output() -> None:
    outcome = answer(200, {"status": "accepted", "seq": 7, **PLACE}, key=None)

    assert outcome == outcomes.Accepted(
        partition=3, offset=41, idempotency_key=None, seq=7, output=None
    )


def test_200_accepted_with_output() -> None:
    outcome = answer(200, {"status": "accepted", "seq": 7, "output": OUTPUT, **PLACE})

    assert isinstance(outcome, outcomes.Accepted)
    assert isinstance(outcome.output, _models.Output)
    assert (outcome.output.seq, outcome.output.payload) == (9, {"v": 1})


@pytest.mark.parametrize(("attempt", "after_retry"), [(0, False), (1, True), (3, True)])
def test_200_duplicate(attempt: int, after_retry: bool) -> None:
    outcome = answer(200, {"status": "duplicate", **PLACE}, attempt=attempt)

    assert outcome == outcomes.Duplicate(
        partition=3, offset=41, idempotency_key="k", after_retry=after_retry
    )


def test_outcomes_show_their_position_only_and_are_frozen() -> None:
    accepted = answer(
        200, {"status": "accepted", "seq": 7, "output": OUTPUT, **PLACE}, key="SENTINEL-KEY"
    )
    cases = [
        (answer(202, {"status": "stored", **PLACE}), "Stored(partition=3, offset=41)"),
        (accepted, "Accepted(partition=3, offset=41, seq=7)"),
        (
            answer(200, {"status": "duplicate", **PLACE}, attempt=1),
            "Duplicate(partition=3, offset=41)",
        ),
        (answer(202, {"status": "pending", **PLACE}), "Pending(partition=3, offset=41, seq=None)"),
    ]

    for outcome, shown in cases:
        assert repr(outcome) == str(outcome) == shown
    assert accepted.idempotency_key == "SENTINEL-KEY"
    with pytest.raises(AttributeError):
        accepted.offset = 0


@pytest.mark.parametrize(
    ("status", "value"),
    [
        (200, {"status": "SENTINEL-new", **PLACE}),
        (202, {"status": "SENTINEL-new", **PLACE}),
        # A status of the other HTTP status.
        (200, {"status": "stored", **PLACE}),
        (202, {"status": "accepted", "seq": 1, **PLACE}),
        (200, {"status": "rejected", **PLACE}),
        (200, {**PLACE}),
        (200, {"status": ["accepted"], **PLACE}),
        (201, {"status": "stored", **PLACE}),
        (204, None),
        (302, None),
        (202, []),
        (202, {"status": "stored", "partition": "3", "offset": 41}),
        (202, {"status": "stored", "partition": True, "offset": 41}),
        (202, {"status": "stored", "partition": 3}),
        (202, {"status": "pending", "seq": "7", **PLACE}),
        (200, {"status": "accepted", **PLACE}),
        (200, {"status": "accepted", "seq": 7, "output": {"agent_id": "SENTINEL"}, **PLACE}),
        (200, {"status": "accepted", "seq": 7, "output": "SENTINEL", **PLACE}),
    ],
)
def test_an_answer_this_client_does_not_know_is_unexpected(status: int, value: Any) -> None:
    with pytest.raises(errors.UnexpectedResponse) as raised:
        answer(status, value)

    error = raised.value
    assert error.status == status
    assert error.maybe_stored
    assert error.__cause__ is None
    assert error.__context__ is None
    assert error.__suppress_context__
    assert "SENTINEL" not in f"{error!r}{error}{vars(error)}{error.args}"


PAGE = {"items": [OUTPUT], "next": "n", "more": False}


@pytest.mark.parametrize(
    ("model", "value"),
    [
        (_models.OutputPage, PAGE),
        (_models.RecordPage, {"items": [], "next": "n", "more": True}),
        (_models.DeadLetterPage, {"items": [], "next": "n", "more": False}),
        (_models.Owners, {"owners": [], "partitions": 4}),
    ],
)
def test_parse_page_reads_each_page(model: type[RedactedModel], value: Any) -> None:
    page = _core.parse_page(model, 200, {}, json.dumps(value).encode())

    assert type(page) is model
    assert page == model.model_validate(value)


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"<html>SENTINEL</html>",
        b'{"items": [SENTINEL',
        b'{"items": "SENTINEL", "next": "n", "more": false}',
        b'["SENTINEL"]',
        b"\xff\xfeSENTINEL",
        b"[" * 100_000,
    ],
)
def test_a_page_that_cannot_be_read_is_unexpected(body: bytes) -> None:
    with pytest.raises(errors.UnexpectedResponse) as raised:
        _core.parse_page(_models.OutputPage, 200, {}, body)

    error = raised.value
    assert (error.status, error.maybe_stored) == (200, False)
    assert error.__cause__ is None
    assert error.__context__ is None
    assert error.__suppress_context__
    assert "SENTINEL" not in f"{error!r}{error}{vars(error)}{error.args}"


def test_parse_page_raises_the_error_of_an_error_status() -> None:
    body = json.dumps({"error": {"code": "storage_error", "message": "m"}}).encode()

    with pytest.raises(errors.StorageFailed) as raised:
        _core.parse_page(_models.OutputPage, 500, {}, body)

    assert not raised.value.maybe_stored
    with pytest.raises(errors.UnexpectedResponse):
        _core.parse_page(_models.OutputPage, 202, {}, json.dumps(PAGE).encode())


def output(seq: int) -> Any:
    return _models.Output.model_validate(
        {"agent_id": "a", "codec": "json", "partition": 0, "offset": seq, "seq": seq}
    )


def test_follow_state_drops_repeats_and_orders() -> None:
    state = _core.FollowState("start")
    assert (state.paging, state.cursor, state.last_event_id) == (True, "start", 0)

    first = _models.OutputPage.model_validate({"items": [], "more": True, "next": "c1"})
    first.items = [output(3), output(5)]
    assert [out.seq for out in state.paged(first)] == [3, 5]
    assert (state.paging, state.cursor, state.last_event_id) == (True, "c1", 5)

    second = _models.OutputPage.model_validate({"items": [], "more": False, "next": "c2"})
    second.items = [output(5), output(8)]
    assert [out.seq for out in state.paged(second)] == [8]
    assert (state.paging, state.cursor, state.last_event_id) == (False, "c2", 8)

    # Live: what was paged already is dropped.
    assert [state.take(output(seq)) for seq in (5, 8, 9, 9, 4, 12)] == [
        False,
        False,
        True,
        False,
        False,
        True,
    ]

    # A gap: page again from the cursor.
    state.gap()
    assert (state.paging, state.cursor, state.last_event_id) == (True, "c2", 12)
