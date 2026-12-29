//! What is retried, and after how long.

use std::time::Duration;

use crate::core::Request;
use crate::error::{ApiErrorKind, Error};

const BACKOFF_FIRST: Duration = Duration::from_millis(100);
const BACKOFF_CAP: Duration = Duration::from_secs(5);
const RETRY_AFTER_CAP: Duration = Duration::from_secs(30);
/// What something between the client and the gateway answers when it is away.
const PROXY_STATUSES: [u16; 3] = [502, 503, 504];

/// What is retried, and after how long.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// The most attempts after the first one.
    pub max_retries: u32,
}

impl RetryPolicy {
    /// A policy of at most `max_retries` attempts after the first one.
    pub fn new(max_retries: u32) -> Self {
        Self { max_retries }
    }

    /// How long to wait before the next attempt, or `None` not to retry.
    /// `attempt` is that of the attempt that failed, from 0; `random` is a
    /// number from 0 to 1, drawn by the caller, for the jitter.
    pub fn next_delay(
        &self,
        request: &Request,
        attempt: u32,
        failure: &Error,
        random: f64,
    ) -> Option<Duration> {
        if attempt >= self.max_retries {
            return None;
        }
        // A repeat of a read, or of a command with a key, does no harm.
        let repeatable = !request.mutating || request.keyed;
        let retry_after = match failure {
            Error::Api(e) if e.status == 503 => match e.kind {
                ApiErrorKind::Overloaded | ApiErrorKind::NotReady => e.retry_after,
                ApiErrorKind::StorageUnavailable if repeatable => e.retry_after,
                _ => return None,
            },
            Error::Transport(_) if repeatable => None,
            Error::Unexpected(e) if repeatable && PROXY_STATUSES.contains(&e.status) => None,
            _ => return None,
        };
        Some(match retry_after {
            Some(after) => after.min(RETRY_AFTER_CAP),
            None => backoff(attempt, random),
        })
    }
}

/// 100 ms doubling to 5 s, with full jitter.
fn backoff(attempt: u32, random: f64) -> Duration {
    // The exponent is bounded: the cap is reached long before.
    let ceiling = BACKOFF_CAP.min(BACKOFF_FIRST * (1 << attempt.min(16)));
    // `mul_f64` panics on what is negative or not a number.
    let random = if random.is_nan() {
        0.0
    } else {
        random.clamp(0.0, 1.0)
    };
    ceiling.mul_f64(random)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::core::tests::options;
    use crate::core::{
        Listing, Request, Waiting, erase_request, owners_request, page_request, parse_error,
        regenerate_request, reply_request, send_request, stream_request, transport_error,
    };
    use crate::error::{Error, TransportKind};

    /// Every operation, with whether a repeat of it does no harm.
    fn requests() -> Vec<(&'static str, Request, bool)> {
        let o = options();
        let w = Waiting::default();
        let page = |listing| page_request(listing, "t", None, None, &o);
        [
            (
                "send",
                send_request("t", "a", &json!(1).into(), w, None, &o),
                true,
            ),
            (
                "reply",
                reply_request("t", "a", "w", &json!(1), w, None, &o),
                true,
            ),
            ("erase", erase_request("t", "a", w, &o), false),
            (
                "regenerate",
                regenerate_request("t", "a", None, w, &o),
                false,
            ),
            ("outputs", page(Listing::Outputs("a")), true),
            ("journal", page(Listing::Journal("a")), true),
            ("dead", page(Listing::Dead), true),
            ("owners", owners_request("t", &o), true),
            (
                "agent stream",
                stream_request("t", Some("a"), None, &o),
                true,
            ),
            ("type stream", stream_request("t", None, None, &o), true),
        ]
        .into_iter()
        .map(|(name, request, repeatable)| (name, request.expect("a request"), repeatable))
        .collect()
    }

    fn failure(status: u16, code: &str, retry_after: Option<&str>) -> Error {
        let body = json!({
            "error": {"code": code, "message": "m"},
            "reason": "agent", "partition": 0, "offset": 0,
        });
        parse_error(status, retry_after, body.to_string().as_bytes(), true)
    }

    #[derive(Clone, Copy)]
    enum Retried {
        Always,
        IfRepeatable,
        Never,
    }

    #[test]
    fn what_is_retried() {
        use Retried::{Always, IfRepeatable, Never};
        let html = |status| parse_error(status, None, b"<html>", true);
        for (name, request, repeatable) in requests() {
            let lost = |kind| transport_error(kind, &request);
            let rows = [
                ("not_ready", failure(503, "not_ready", None), Always),
                ("overloaded", failure(503, "overloaded", None), Always),
                ("connect", lost(TransportKind::Connect), IfRepeatable),
                ("timeout", lost(TransportKind::Timeout), IfRepeatable),
                ("body", lost(TransportKind::Body), IfRepeatable),
                ("other", lost(TransportKind::Other), IfRepeatable),
                (
                    "storage_unavailable",
                    failure(503, "storage_unavailable", None),
                    IfRepeatable,
                ),
                ("storage_error", failure(500, "storage_error", None), Never),
                ("bad_request", failure(400, "bad_request", None), Never),
                ("unauthorized", failure(401, "unauthorized", None), Never),
                ("forbidden", failure(403, "forbidden", None), Never),
                ("not_found", failure(404, "not_found", None), Never),
                ("wait_not_open", failure(409, "wait_not_open", None), Never),
                (
                    "payload_too_large",
                    failure(413, "payload_too_large", None),
                    Never,
                ),
                ("rejected", failure(422, "rejected", None), Never),
                ("unknown 503", failure(503, "brand_new", None), Never),
                ("unknown 429", failure(429, "brand_new", None), Never),
                ("not_ready 500", failure(500, "not_ready", None), Never),
                ("overloaded 400", failure(400, "overloaded", None), Never),
                (
                    "storage_unavailable 500",
                    failure(500, "storage_unavailable", None),
                    Never,
                ),
                ("html 502", html(502), IfRepeatable),
                ("html 503", html(503), IfRepeatable),
                ("html 504", html(504), IfRepeatable),
                ("html 200", html(200), Never),
                ("html 302", html(302), Never),
                ("html 418", html(418), Never),
                ("html 500", html(500), Never),
                ("html 501", html(501), Never),
                ("html 505", html(505), Never),
                (
                    "invalid",
                    owners_request("", &options()).unwrap_err(),
                    Never,
                ),
            ];
            for (failed, error, retried) in rows {
                let delay = RetryPolicy::new(3).next_delay(&request, 0, &error, 0.5);
                let expected = match retried {
                    Always => true,
                    IfRepeatable => repeatable,
                    Never => false,
                };
                assert_eq!(delay.is_some(), expected, "{name}: {failed}");
                let none = RetryPolicy::new(0).next_delay(&request, 0, &error, 0.5);
                assert_eq!(none, None, "{name}: {failed}");
            }
        }
    }

    fn delay(policy: RetryPolicy, attempt: u32, error: &Error, random: f64) -> Option<Duration> {
        let (_, request, _) = requests().remove(0);
        policy.next_delay(&request, attempt, error, random)
    }

    #[test]
    fn the_backoff_doubles_to_the_cap_with_full_jitter() {
        let error = failure(503, "not_ready", None);
        let ceilings = [100, 200, 400, 800, 1600, 3200, 5000, 5000, 5000];
        for (attempt, ceiling) in (0..).zip(ceilings) {
            let of = |random| delay(RetryPolicy::new(100), attempt, &error, random);
            assert_eq!(of(0.0), Some(Duration::ZERO));
            assert_eq!(of(0.5), Some(Duration::from_millis(ceiling) / 2));
            assert_eq!(of(1.0), Some(Duration::from_millis(ceiling)));
        }
        // A number outside 0 to 1 neither panics nor passes the cap.
        for random in [-1.0, 2.0, f64::NAN, f64::INFINITY] {
            let delay = delay(RetryPolicy::new(1), 0, &error, random).expect("a retry");
            assert!(delay <= Duration::from_millis(100));
        }
        let huge = delay(RetryPolicy::new(u32::MAX), u32::MAX - 1, &error, 1.0);
        assert_eq!(huge, Some(Duration::from_secs(5)));
    }

    #[test]
    fn retry_after_is_honoured_to_30_seconds() {
        let huge = "9".repeat(5000);
        for (header, seconds) in [
            ("0", 0),
            ("1", 1),
            ("30", 30),
            ("31", 30),
            ("999999999999", 30),
            (&huge, 30),
        ] {
            let error = failure(503, "overloaded", Some(header));
            let delay = delay(RetryPolicy::new(3), 0, &error, 0.5);
            assert_eq!(delay, Some(Duration::from_secs(seconds)));
        }
        for header in [None, Some(""), Some("soon"), Some("1.5"), Some("1, 1")] {
            let error = failure(503, "storage_unavailable", header);
            let delay = delay(RetryPolicy::new(3), 0, &error, 0.5);
            assert_eq!(delay, Some(Duration::from_millis(50)), "{header:?}");
        }
        // A proxy's header is not the gateway's.
        let error = parse_error(503, Some("7"), b"<html>", true);
        let delay = delay(RetryPolicy::new(3), 0, &error, 0.5);
        assert_eq!(delay, Some(Duration::from_millis(50)));
    }

    #[test]
    fn it_stops_after_max_retries() {
        let error = failure(503, "not_ready", None);
        let retried: Vec<bool> = (0..5)
            .map(|attempt| delay(RetryPolicy::new(3), attempt, &error, 0.5).is_some())
            .collect();
        assert_eq!(retried, [true, true, true, false, false]);
    }
}
