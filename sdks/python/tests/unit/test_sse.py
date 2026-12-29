"""The server-sent-event parser."""

from truso._sse import SseEvent, SseParser

STREAM = (
    b": hello\n\n"
    b'event: output\nid: 7\ndata: {"seq": 7, "payload": "za\xc5\xbc\xc3\xb3\xc5\x82\xc4\x87"}\n\n'
    b"event: gap\r\ndata: {}\r\n\r\n"
    b"data: a\rdata: b\r\r"
)
EVENTS = [
    SseEvent("output", '{"seq": 7, "payload": "zażółć"}', "7"),
    SseEvent("gap", "{}", None),
    SseEvent("message", "a\nb", None),
]


def parse(*chunks: bytes) -> list[SseEvent]:
    parser = SseParser()
    return [event for chunk in chunks for event in parser.feed(chunk)]


def test_event_split_at_every_byte() -> None:
    assert parse(STREAM) == EVENTS
    for at in range(len(STREAM) + 1):
        assert parse(STREAM[:at], STREAM[at:]) == EVENTS, at
    assert parse(*[STREAM[at : at + 1] for at in range(len(STREAM))]) == EVENTS


def test_utf8_character_split_across_chunks() -> None:
    encoded = "data: \U0001f600\n\n".encode()

    assert parse(encoded[:8], encoded[8:]) == [SseEvent("message", "\U0001f600", None)]


def test_crlf_split_across_chunks() -> None:
    # Were the `\n` read as a line of its own, it would end the event early.
    assert parse(b"data: a\r", b"\ndata: b\r", b"\n\r", b"\n") == [
        SseEvent("message", "a\nb", None)
    ]


def test_comment_only_chunk_yields_nothing() -> None:
    assert parse(b":\n\n", b": keep-alive\r\n\r\n") == []


def test_multi_line_data() -> None:
    assert parse(b"data: one\ndata:two\ndata:\ndata:  three\n\n") == [
        SseEvent("message", "one\ntwo\n\n three", None)
    ]


def test_event_without_id_keeps_no_id() -> None:
    events = parse(b"id: 1\ndata: a\n\ndata: b\n\n")

    assert [event.id for event in events] == ["1", None]


def test_field_without_colon() -> None:
    assert parse(b"event\ndata\nid\nunknown\n\n") == [SseEvent("message", "", "")]


def test_an_event_without_data_is_not_one_and_leaves_nothing_behind() -> None:
    assert parse(b"event: gap\n\ndata: x\n\n") == [SseEvent("message", "x", None)]


def test_a_byte_order_mark_is_skipped() -> None:
    assert parse(b"\xef\xbb", b"\xbfdata: x\n\n") == [SseEvent("message", "x", None)]
