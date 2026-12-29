//! Where a `follow` is, and when a stream connects again. No I/O.

use std::time::Duration;

use crate::core::Request;
use crate::error::Error;
use crate::models::{Output, OutputPage};
use crate::retry::RetryPolicy;

/// Where a `follow` is: paging through what is stored, or reading the stream.
///
/// It pages until there is no more, then reads the stream. A gap in the stream
/// makes it page again, after which it reads on from the same stream. No output
/// is passed on whose seq is not above that of the last one that was.
pub struct FollowState {
    /// Where the next page is read from.
    pub cursor: Option<String>,
    /// Whether a page is to be read before the stream is.
    pub paging: bool,
    last_seq: Option<u64>,
}

impl FollowState {
    /// One that starts with the page at `cursor`.
    pub fn new(cursor: Option<String>) -> Self {
        Self {
            cursor,
            paging: true,
            last_seq: None,
        }
    }

    /// What the stream is opened after: 0, which finds a gap, with nothing
    /// seen.
    pub fn last_event_id(&self) -> u64 {
        self.last_seq.unwrap_or(0)
    }

    /// Whether `output` is new, and so to be passed on.
    pub fn take(&mut self, output: &Output) -> bool {
        if self.last_seq.is_some_and(|last| output.seq <= last) {
            return false;
        }
        self.last_seq = Some(output.seq);
        true
    }

    /// Moves past a page that was read; returns its new outputs.
    pub fn paged(&mut self, page: OutputPage) -> Vec<Output> {
        self.cursor = Some(page.next);
        self.paging = page.more;
        let mut items = page.items;
        items.retain(|output| self.take(output));
        items
    }

    /// The stream may have left something out.
    pub fn gap(&mut self) {
        self.paging = true;
    }
}

/// The `Last-Event-ID` to open an agent's stream with. With no output to resume
/// after, a stream that was open before asks from 0, which the gateway answers
/// with a gap.
pub fn resume_after(last_seq: Option<u64>, connected: bool) -> Option<u64> {
    last_seq.or(connected.then_some(0))
}

/// When a stream connects again, and how often without an event or a page.
pub struct Reconnects {
    max: Option<u32>,
    /// What a read is retried on, without its limit.
    rules: RetryPolicy,
    attempts: u32,
}

impl Reconnects {
    /// At most `max` in a row; `None` for no limit.
    pub fn new(max: Option<u32>) -> Self {
        Self {
            max,
            rules: RetryPolicy::new(u32::MAX),
            attempts: 0,
        }
    }

    /// An event or a page arrived, so the next failure is the first one again.
    pub fn received(&mut self) {
        self.attempts = 0;
    }

    /// How long to wait before connecting again, or `None` to give up.
    /// `random` is as of [`RetryPolicy::next_delay`].
    pub fn next_delay(
        &mut self,
        request: &Request,
        failure: &Error,
        random: f64,
    ) -> Option<Duration> {
        if self.max.is_some_and(|max| self.attempts >= max) {
            return None;
        }
        let delay = self
            .rules
            .next_delay(request, self.attempts, failure, random)?;
        // Short of the limit of the rules, which there is none of here.
        self.attempts = (self.attempts + 1).min(u32::MAX - 1);
        Some(delay)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::core::tests::options;
    use crate::core::{Request, parse_error, stream_request, transport_error};
    use crate::error::{Error, TransportKind};
    use crate::models::{Output, OutputPage};

    fn output(seq: u64) -> Output {
        let output = json!({
            "agent_type": "t", "agent_id": "a", "seq": seq, "partition": 0, "offset": seq,
            "codec": "json", "payload": null,
        });
        serde_json::from_value(output).unwrap()
    }

    fn page(seqs: &[u64], next: &str, more: bool) -> OutputPage {
        OutputPage {
            items: seqs.iter().copied().map(output).collect(),
            next: next.to_owned(),
            more,
        }
    }

    fn seqs(outputs: &[Output]) -> Vec<u64> {
        outputs.iter().map(|output| output.seq).collect()
    }

    fn at(state: &FollowState) -> (bool, Option<&str>, u64) {
        (state.paging, state.cursor.as_deref(), state.last_event_id())
    }

    #[test]
    fn follow_state_drops_repeats_and_keeps_order() {
        let mut state = FollowState::new(Some("start".to_owned()));
        assert_eq!(at(&state), (true, Some("start"), 0));

        assert_eq!(seqs(&state.paged(page(&[3, 5], "c1", true))), [3, 5]);
        assert_eq!(at(&state), (true, Some("c1"), 5));
        assert_eq!(seqs(&state.paged(page(&[5, 8], "c2", false))), [8]);
        assert_eq!(at(&state), (false, Some("c2"), 8));

        // Live: what was paged already is dropped.
        let taken = [5, 8, 9, 9, 4, 12].map(|seq| state.take(&output(seq)));
        assert_eq!(taken, [false, false, true, false, false, true]);

        // A gap: page again from the cursor.
        state.gap();
        assert_eq!(at(&state), (true, Some("c2"), 12));
    }

    #[test]
    fn follow_state_with_no_cursor_and_an_output_of_seq_0() {
        let mut state = FollowState::new(None);
        assert_eq!(at(&state), (true, None, 0));
        assert!(state.take(&output(0)));
        assert!(!state.take(&output(0)));
    }

    #[test]
    fn it_asks_from_0_once_a_stream_was_open_and_nothing_was_seen() {
        assert_eq!(resume_after(None, false), None);
        assert_eq!(resume_after(None, true), Some(0));
        assert_eq!(resume_after(Some(7), false), Some(7));
        assert_eq!(resume_after(Some(7), true), Some(7));
        assert_eq!(resume_after(Some(0), false), Some(0));
    }

    fn request() -> Request {
        stream_request("t", Some("a"), None, &options()).unwrap()
    }

    fn lost() -> Error {
        transport_error(TransportKind::Connect, &request())
    }

    fn ms(milliseconds: u64) -> Option<Duration> {
        Some(Duration::from_millis(milliseconds))
    }

    #[test]
    fn it_backs_off_from_100_ms_doubling_to_5_s_without_a_limit_by_default() {
        let mut reconnects = Reconnects::new(None);
        let delays: Vec<_> = (0..2_000)
            .map(|_| reconnects.next_delay(&request(), &lost(), 1.0))
            .collect();
        let first = [100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000].map(ms);
        assert_eq!(delays[..8], first);
        assert_eq!(delays[1_999], ms(5_000));
    }

    #[test]
    fn it_gives_up_after_max_reconnects_and_counts_again_after_something_arrived() {
        let mut reconnects = Reconnects::new(Some(2));
        let mut three = |received| {
            if received {
                reconnects.received();
            }
            [(); 3].map(|()| reconnects.next_delay(&request(), &lost(), 1.0))
        };
        assert_eq!(three(false), [ms(100), ms(200), None]);
        assert_eq!(three(true), [ms(100), ms(200), None]);
        let never = Reconnects::new(Some(0)).next_delay(&request(), &lost(), 1.0);
        assert_eq!(never, None);
    }

    #[test]
    fn it_honours_retry_after_up_to_30_s() {
        let body = json!({"error": {"code": "not_ready", "message": "m"}}).to_string();
        let failure = parse_error(503, Some("60"), body.as_bytes(), false);
        let delay = Reconnects::new(None).next_delay(&request(), &failure, 1.0);
        assert_eq!(delay, ms(30_000));
    }

    #[test]
    fn it_connects_again_only_after_what_may_pass() {
        let coded = |status, code: &str| {
            let body = json!({"error": {"code": code, "message": "m"}}).to_string();
            parse_error(status, None, body.as_bytes(), false)
        };
        let html = |status| parse_error(status, None, b"<html>", false);
        let delay = |failure: &Error| Reconnects::new(None).next_delay(&request(), failure, 1.0);
        for failure in [
            coded(500, "storage_error"),
            coded(400, "bad_request"),
            coded(403, "forbidden"),
            html(200),
            html(302),
            html(500),
        ] {
            assert_eq!(delay(&failure), None, "{failure:?}");
        }
        for failure in [
            coded(503, "not_ready"),
            coded(503, "overloaded"),
            coded(503, "storage_unavailable"),
            html(502),
            html(503),
            html(504),
        ] {
            assert_eq!(delay(&failure), ms(100), "{failure:?}");
        }
    }
}
