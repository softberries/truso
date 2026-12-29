//! Server-sent events read from bytes, as they arrive. No I/O.
//!
//! Lines end with `\n`, `\r` or `\r\n`. A line is decoded once it is whole, so
//! a chunk may end anywhere: inside a character, or between `\r` and `\n`.

use std::fmt;
use std::mem::take;

const BYTE_ORDER_MARK: &[u8] = b"\xef\xbb\xbf";

/// One event. It holds a payload and ids, so `Debug` prints nothing of it.
#[derive(PartialEq, Eq)]
pub struct SseEvent {
    /// `message` if the event did not name itself.
    pub event: String,
    /// Its lines of data, with a `\n` between two.
    pub data: String,
    /// Of this event only; `None` if it had none.
    pub id: Option<String>,
}

impl fmt::Debug for SseEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SseEvent(..)")
    }
}

/// The events of one response. Comments are dropped.
#[derive(Default)]
pub struct SseParser {
    /// What there is of the line that has not ended.
    line: Vec<u8>,
    /// The last chunk ended with a `\r`: a `\n` that comes next belongs to it.
    after_cr: bool,
    /// The first line, which may have a byte order mark, was read.
    started: bool,
    event: String,
    data: Option<String>,
    id: Option<String>,
}

impl fmt::Debug for SseParser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SseParser(..)")
    }
}

impl SseParser {
    /// The events that `chunk` completes.
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        let mut events = Vec::new();
        if chunk.is_empty() {
            return events;
        }
        let mut rest = chunk;
        if take(&mut self.after_cr) {
            rest = rest.strip_prefix(b"\n").unwrap_or(rest);
        }
        while let Some(end) = rest.iter().position(|b| matches!(b, b'\n' | b'\r')) {
            self.line.extend_from_slice(&rest[..end]);
            let cr = rest[end] == b'\r';
            rest = &rest[end + 1..];
            if cr {
                self.after_cr = rest.is_empty();
                rest = rest.strip_prefix(b"\n").unwrap_or(rest);
            }
            let line = take(&mut self.line);
            events.extend(self.read(&line));
        }
        self.line.extend_from_slice(rest);
        events
    }

    /// Takes a whole line in; the empty one ends an event.
    fn read(&mut self, mut line: &[u8]) -> Option<SseEvent> {
        if !self.started {
            self.started = true;
            line = line.strip_prefix(BYTE_ORDER_MARK).unwrap_or(line);
        }
        if line.is_empty() {
            return self.dispatch();
        }
        let line = String::from_utf8_lossy(line);
        let (name, value) = line.split_once(':').unwrap_or((&line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match name {
            "event" => value.clone_into(&mut self.event),
            "data" => match &mut self.data {
                None => self.data = Some(value.to_owned()),
                Some(data) => {
                    data.push('\n');
                    data.push_str(value);
                }
            },
            "id" if !value.contains('\0') => self.id = Some(value.to_owned()),
            // A comment has no name.
            _ => {}
        }
        None
    }

    fn dispatch(&mut self) -> Option<SseEvent> {
        let (mut event, id) = (take(&mut self.event), self.id.take());
        if event.is_empty() {
            "message".clone_into(&mut event);
        }
        let data = self.data.take()?;
        Some(SseEvent { event, data, id })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STREAM: &[u8] = ": hello\n\n\
        event: output\nid: 7\ndata: {\"seq\": 7, \"payload\": \"zażółć\"}\n\n\
        event: gap\r\ndata: {}\r\n\r\n\
        data: a\rdata: b\r\r"
        .as_bytes();

    fn event(event: &str, data: &str, id: Option<&str>) -> SseEvent {
        SseEvent {
            event: event.to_owned(),
            data: data.to_owned(),
            id: id.map(str::to_owned),
        }
    }

    fn events() -> Vec<SseEvent> {
        vec![
            event("output", "{\"seq\": 7, \"payload\": \"zażółć\"}", Some("7")),
            event("gap", "{}", None),
            event("message", "a\nb", None),
        ]
    }

    fn parse<'a>(chunks: impl IntoIterator<Item = &'a [u8]>) -> Vec<SseEvent> {
        let mut parser = SseParser::default();
        let chunks = chunks.into_iter();
        chunks.flat_map(|chunk| parser.feed(chunk)).collect()
    }

    #[test]
    fn an_event_split_at_every_byte() {
        assert_eq!(parse([STREAM]), events());
        for at in 0..=STREAM.len() {
            let (head, tail) = STREAM.split_at(at);
            assert_eq!(parse([head, tail]), events(), "at {at}");
        }
        assert_eq!(parse(STREAM.chunks(1)), events());
    }

    #[test]
    fn a_utf8_character_split_across_chunks() {
        let encoded = "data: \u{1f600}\n\n".as_bytes();
        for at in [7, 8, 9] {
            let (head, tail) = encoded.split_at(at);
            assert_eq!(
                parse([head, tail]),
                [event("message", "\u{1f600}", None)],
                "at {at}"
            );
        }
    }

    #[test]
    fn crlf_split_across_chunks() {
        // Were the `\n` read as a line of its own, it would end the event early.
        let chunks: [&[u8]; 5] = [b"data: a\r", b"\ndata: b\r", b"", b"\n\r", b"\n"];
        assert_eq!(parse(chunks), [event("message", "a\nb", None)]);
    }

    #[test]
    fn a_comment_only_chunk_yields_nothing() {
        let chunks: [&[u8]; 2] = [b":\n\n", b": keep-alive\r\n\r\n"];
        assert_eq!(parse(chunks), []);
    }

    #[test]
    fn multi_line_data() {
        assert_eq!(
            parse([&b"data: one\ndata:two\ndata:\ndata:  three\n\n"[..]]),
            [event("message", "one\ntwo\n\n three", None)]
        );
    }

    #[test]
    fn an_event_without_an_id_keeps_no_id() {
        assert_eq!(
            parse([&b"id: 1\ndata: a\n\ndata: b\n\n"[..]]),
            [
                event("message", "a", Some("1")),
                event("message", "b", None)
            ]
        );
        // One with a NUL is no id.
        assert_eq!(
            parse([&b"id: 1\0\ndata: a\n\n"[..]]),
            [event("message", "a", None)]
        );
    }

    #[test]
    fn a_field_without_a_colon() {
        assert_eq!(
            parse([&b"event\ndata\nid\nunknown\n\n"[..]]),
            [event("message", "", Some(""))]
        );
    }

    #[test]
    fn an_event_without_data_is_not_one_and_leaves_nothing_behind() {
        assert_eq!(
            parse([&b"event: gap\nid: 1\n\ndata: x\n\n"[..]]),
            [event("message", "x", None)]
        );
    }

    #[test]
    fn a_byte_order_mark_is_skipped_at_the_start_only() {
        let chunks: [&[u8]; 3] = [b"\xef\xbb", b"\xbf", b"data: x\n\n"];
        assert_eq!(parse(chunks), [event("message", "x", None)]);
        let later = "data: x\n\u{feff}data: y\n\n".as_bytes();
        assert_eq!(parse([later]), [event("message", "x", None)]);
    }

    #[test]
    fn what_is_not_utf8_is_replaced() {
        assert_eq!(
            parse([&b"data: a\xff\n\n"[..]]),
            [event("message", "a\u{fffd}", None)]
        );
    }

    #[test]
    fn debug_shows_nothing_of_the_stream() {
        let mut parser = SseParser::default();
        let read = parser.feed(b"event: SENTINEL\nid: SENTINEL\ndata: SENTINEL\n\ndata: SENTINEL");
        assert_eq!(read.len(), 1);
        let shown = format!("{read:?} {parser:?}");
        assert!(!shown.contains("SENTINEL"), "{shown}");
    }
}
