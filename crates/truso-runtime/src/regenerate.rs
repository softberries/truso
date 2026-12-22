//! The regeneration effect: rebuilding an agent's context view from its
//! journal.
//!
//! A regeneration reads the agent's journal partition from its first
//! offset, keeps the agent's records up to the regeneration's `cut_seq`,
//! resolves and decrypts their conversation changes and folds them into the
//! turns the view covers ([`rebuild`]). It then summarises the turns in
//! chunks, oldest first, each chunk's summary folded into the next request
//! ([`summarise`]), and sends the last chunk's output as the regeneration's
//! `llm_result`, where `step` reads the summary from it. A regeneration that
//! cannot finish sends an `llm_failed` whose reason is one of the fixed
//! strings of [`RegenError::reason`]; one whose journal or blobs cannot be
//! read sends nothing, and stays pending.
//!
//! Turns and summaries are content: no log line, error or `Debug` output of
//! this module prints them.

use std::panic::{self, AssertUnwindSafe};

use truso_blob::{BlobError, BlobStore};
use truso_core::{AgentId, ConversationChange, Envelope, Kind, LlmOutput, Message, Summariser};
use truso_crypt::AgentKey;
use truso_effects::LlmProvider;
use truso_storage::{AgentKeys, JournalRead, StorageError};

use crate::blobs;
use crate::clock::Clock;
use crate::crypt::{self, Opened, Shown};
use crate::dispatch::{LLM_RETRY_BACKOFF, complete_with_retry, llm_error_kind};

/// Why a regeneration failed; sent as the `truso-reason` of its
/// `llm_failed` outcome ([`RegenError::reason`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegenError {
    /// The journal no longer holds every record up to the cut.
    Truncated,
    /// The summariser found no summary in a chunk's output, or panicked.
    Unusable,
    /// The policy has no summariser of the regeneration's name.
    UnknownGenerator,
    /// A record the rebuild reads cannot be opened.
    KeyMissing,
    /// There are no turns to summarise.
    Nothing,
    /// A payload the rebuild reads is in the blob store and no retry can
    /// fetch it: missing, corrupt, over the limit, an invalid reference, or
    /// a reference with no blob store configured.
    Unreadable,
    /// A summary call failed after its retries.
    Provider,
}

impl RegenError {
    /// The failure's `truso-reason`: a fixed string, never content.
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            RegenError::Truncated => "journal_truncated",
            RegenError::Unusable => "summary_unusable",
            RegenError::UnknownGenerator => "unknown_generator",
            RegenError::KeyMissing => "key_missing",
            RegenError::Nothing => "nothing_to_summarise",
            RegenError::Unreadable => "journal_unreadable",
            RegenError::Provider => "provider_failed",
        }
    }
}

/// Why the records a regeneration rebuilds from could not be read for now:
/// the regeneration then stays pending, as after a failed outcome send, and
/// runs again at the next recovery.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ReadError {
    /// The journal could not be read.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// The blob store is unavailable (after its retries) or misconfigured.
    #[error("a journal payload could not be fetched from the blob store: {0}")]
    Blob(#[from] BlobError),
}

/// The turns the view of `agent_id` covers up to `cut_seq`, rebuilt from
/// journal partition `partition` of agent type `agent_type` read from its
/// first offset. The agent's records are sorted by seq; those at or below
/// `cut_seq` that are conversation changes are resolved from `blobs` and
/// opened with `key` (the agent's), then [`rebuild`] folds them.
///
/// The inner `Err` is the regeneration's failure: [`RegenError::Truncated`]
/// if the journal's first stored offset is above 0 or the rebuild finds a
/// gap, [`RegenError::KeyMissing`] if a record cannot be opened,
/// [`RegenError::Unreadable`] if a payload in the blob store cannot be
/// fetched by any retry ([`blob_failure`]) or a record references a blob
/// with no blob store configured. The outer `Err` is a read that may
/// succeed later: the journal's, after its retries ([`read_journal`]), or a
/// blob store unavailable after its retries or misconfigured.
pub(crate) async fn read_turns(
    journal: &dyn JournalRead,
    blobs: Option<&dyn BlobStore>,
    agent_type: &str,
    partition: i32,
    agent_id: &AgentId,
    cut_seq: u64,
    key: Option<&AgentKey>,
) -> Result<Result<Vec<Message>, RegenError>, ReadError> {
    let Some(partition_records) = read_journal(journal, agent_type, partition).await? else {
        return Ok(Err(RegenError::Truncated));
    };
    let mut records: Vec<Envelope> = partition_records
        .into_iter()
        .map(|(_, env)| env)
        .filter(|env| env.agent_id == agent_id.as_str() && env.seq <= cut_seq)
        .collect();
    records.sort_by_key(|env| env.seq);
    let keys: AgentKeys = key
        .map(|key| (agent_id.to_string(), key.clone()))
        .into_iter()
        .collect();
    for env in &mut records {
        if env.kind() != Kind::ConversationChanged {
            continue;
        }
        if env.blob.is_some() {
            let Some(store) = blobs else {
                return Ok(Err(RegenError::Unreadable));
            };
            if let Err(error) = blobs::resolve(store, env).await {
                return blob_failure(error).map(Err);
            }
        }
        // A record that names another key, or does not open, cannot be
        // opened either way.
        if !matches!(
            crypt::decrypt_record(&keys, env),
            Ok(Opened::Plain | Opened::Decrypted)
        ) {
            return Ok(Err(RegenError::KeyMissing));
        }
    }
    Ok(rebuild(&records, cut_seq))
}

/// Every record of journal partition `partition` of agent type
/// `agent_type`, from offset 0; `None` if its first stored offset is above
/// 0. A read that fails is tried [`blobs::MAX_BLOB_ATTEMPTS`] times in all,
/// pausing [`blobs::BLOB_RETRY_BACKOFF`], doubled each time, between
/// attempts; the last attempt's error is returned.
async fn read_journal(
    journal: &dyn JournalRead,
    agent_type: &str,
    partition: i32,
) -> Result<Option<Vec<(i64, Envelope)>>, StorageError> {
    let mut pause = blobs::BLOB_RETRY_BACKOFF;
    let mut attempt = 1;
    loop {
        let read = async {
            let (start, _) = journal.offsets(agent_type, partition).await?;
            if start > 0 {
                return Ok(None);
            }
            journal
                .read_partition(agent_type, partition, 0)
                .await
                .map(Some)
        }
        .await;
        match read {
            Err(error) if attempt < blobs::MAX_BLOB_ATTEMPTS => {
                tracing::debug!(
                    attempt,
                    %error,
                    "reading the journal of a regeneration failed; retrying"
                );
                tokio::time::sleep(pause).await;
                pause *= 2;
                attempt += 1;
            }
            read => return read,
        }
    }
}

/// What a failed fetch of a journal payload means for a regeneration: an
/// `Err` (the call stays pending) for a store that may work later, or the
/// regeneration's failure for a blob no retry can fetch.
fn blob_failure(error: BlobError) -> Result<RegenError, ReadError> {
    match error {
        // Transient: `blobs::resolve` has already retried it.
        BlobError::Unavailable(_) => Err(ReadError::Blob(error)),
        // The store's own configuration: fixed by the operator, after which
        // the next recovery runs the regeneration again.
        BlobError::Config(_) => Err(ReadError::Blob(error)),
        // The journal names bytes the store does not hold, or not as named.
        BlobError::NotFound { .. }
        | BlobError::Corrupt { .. }
        | BlobError::TooLarge { .. }
        | BlobError::InvalidRef(_) => Ok(RegenError::Unreadable),
    }
}

/// The turns of a conversation up to `cut_seq`, folded from `records`: one
/// agent's records in seq order, their conversation changes already
/// resolved and decrypted (only those payloads are read). Pure.
///
/// Fails with [`RegenError::Truncated`] unless the first record has seq 1
/// and the seqs are contiguous up to `cut_seq`. Folds the
/// `ConversationChanged` records at or below `cut_seq`: `append` pushes its
/// turn, `retract(n)` pops `n` (fewer if there are fewer), the rest is
/// ignored; an `Erased` record empties the list. A conversation change that
/// is still sealed or does not decode is [`RegenError::KeyMissing`].
pub(crate) fn rebuild(records: &[Envelope], cut_seq: u64) -> Result<Vec<Message>, RegenError> {
    let mut turns = Vec::new();
    let mut expected = 1;
    for env in records.iter().take_while(|env| env.seq <= cut_seq) {
        if env.seq != expected {
            return Err(RegenError::Truncated);
        }
        expected += 1;
        match env.kind() {
            Kind::ConversationChanged => {
                if env.encryption.is_some() {
                    return Err(RegenError::KeyMissing);
                }
                let change: ConversationChange =
                    serde_json::from_slice(&env.payload).map_err(|_| RegenError::KeyMissing)?;
                match change {
                    ConversationChange::Append(message) => turns.push(message),
                    ConversationChange::Retract(count) => {
                        let count = usize::try_from(count).unwrap_or(usize::MAX);
                        turns.truncate(turns.len().saturating_sub(count));
                    }
                    ConversationChange::Usage(_) | ConversationChange::Call(_) => {}
                }
            }
            Kind::Erased => turns.clear(),
            _ => {}
        }
    }
    if expected <= cut_seq {
        return Err(RegenError::Truncated);
    }
    Ok(turns)
}

/// Summarises `turns` with `summariser`, in chunks of `chunk` turns (at
/// least 1) in order: each chunk's request ([`Summariser::request`]) folds
/// in the summary of the chunk before it, and runs through
/// [`complete_with_retry`] on `clock`. For every chunk but the last, the
/// summary ([`Summariser::summary`]) of its output becomes the next
/// chunk's `previous`; the last chunk's output, once it is known to hold a
/// summary, is returned as it is (`step` reads the summary from it). With
/// `hidden`, a failed call is logged by kind and length only.
///
/// Fails with [`RegenError::Nothing`] for no turns, [`RegenError::Unusable`]
/// if a chunk's output (the last's too) has no summary or a summariser call
/// panics (no further call is made), and [`RegenError::Provider`] if a call
/// fails after its retries.
pub(crate) async fn summarise(
    provider: &dyn LlmProvider,
    summariser: &dyn Summariser,
    turns: &[Message],
    chunk: usize,
    clock: &dyn Clock,
    hidden: bool,
) -> Result<LlmOutput, RegenError> {
    let chunks: Vec<&[Message]> = turns.chunks(chunk.max(1)).collect();
    let Some((last, earlier)) = chunks.split_last() else {
        return Err(RegenError::Nothing);
    };
    let mut previous = None;
    for turns in earlier {
        let output = summary_call(
            provider,
            summariser,
            previous.as_deref(),
            turns,
            clock,
            hidden,
        )
        .await?;
        previous = Some(summary_of(summariser, &output)?);
    }
    let output = summary_call(
        provider,
        summariser,
        previous.as_deref(),
        last,
        clock,
        hidden,
    )
    .await?;
    // Checked here so that an unusable last output is a failure with a
    // reason; `step` reads the summary from the output again.
    summary_of(summariser, &output)?;
    Ok(output)
}

/// The summary `summariser` finds in `output`; none, or a panic, is
/// [`RegenError::Unusable`].
fn summary_of(summariser: &dyn Summariser, output: &LlmOutput) -> Result<String, RegenError> {
    panic::catch_unwind(AssertUnwindSafe(|| summariser.summary(output)))
        .ok()
        .flatten()
        .ok_or(RegenError::Unusable)
}

/// One summary call of [`summarise`]: the request of `summariser` for
/// `turns` after `previous` (a panic is [`RegenError::Unusable`]), through
/// [`complete_with_retry`]; a failure after the retries is logged (by kind
/// and length with `hidden`) and is [`RegenError::Provider`].
async fn summary_call(
    provider: &dyn LlmProvider,
    summariser: &dyn Summariser,
    previous: Option<&str>,
    turns: &[Message],
    clock: &dyn Clock,
    hidden: bool,
) -> Result<LlmOutput, RegenError> {
    let request = panic::catch_unwind(AssertUnwindSafe(|| summariser.request(previous, turns)))
        .map_err(|_| RegenError::Unusable)?;
    complete_with_retry(provider, &request, LLM_RETRY_BACKOFF, clock, hidden)
        .await
        .map_err(|e| {
            let text = e.to_string();
            let error = Shown {
                hidden,
                kind: llm_error_kind(&e),
                text: &text,
            };
            tracing::warn!(%error, "summary call of a regeneration failed");
            RegenError::Provider
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use truso_core::{Block, ConversationCall, LlmRequest, Role, StopReason, Usage};
    use truso_effects::LlmError;

    use crate::clock::TestClock;
    use crate::test_support::{BOOM, Scripted, silence_boom};

    /// A `ConversationChanged` record of agent `a` at `seq` holding `change`.
    fn change(seq: u64, change: &ConversationChange) -> Envelope {
        Envelope {
            agent_id: "a".into(),
            seq,
            kind: Kind::ConversationChanged as i32,
            payload: serde_json::to_vec(change).unwrap(),
            payload_codec: "json".into(),
            ..Default::default()
        }
    }

    /// A record of agent `a` at `seq` of `kind`, with an opaque payload.
    fn other(seq: u64, kind: Kind) -> Envelope {
        Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload: b"{}".to_vec(),
            payload_codec: "json".into(),
            ..Default::default()
        }
    }

    fn append(seq: u64, text: &str) -> Envelope {
        change(seq, &ConversationChange::Append(Message::user(text)))
    }

    fn texts(turns: &[Message]) -> Vec<String> {
        turns.iter().map(Message::text).collect()
    }

    #[test]
    fn rebuild_returns_turns_up_to_cut() {
        let records = [
            other(1, Kind::InputReceived),
            append(2, "one"),
            append(3, "two"),
            append(4, "three"),
            append(5, "after the cut"),
        ];
        assert_eq!(
            texts(&rebuild(&records, 4).unwrap()),
            ["one", "two", "three"]
        );
        assert_eq!(texts(&rebuild(&records, 2).unwrap()), ["one"]);
        assert!(rebuild(&records, 1).unwrap().is_empty());
    }

    #[test]
    fn rebuild_skips_retracted_turns() {
        let records = [
            append(1, "one"),
            append(2, "two"),
            append(3, "three"),
            change(4, &ConversationChange::Retract(2)),
            append(5, "four"),
            change(6, &ConversationChange::Retract(9)),
            append(7, "five"),
            // Above the cut: not applied.
            change(8, &ConversationChange::Retract(1)),
        ];
        assert_eq!(texts(&rebuild(&records, 5).unwrap()), ["one", "four"]);
        assert_eq!(texts(&rebuild(&records, 8).unwrap()), Vec::<String>::new());
        assert_eq!(texts(&rebuild(&records, 7).unwrap()), ["five"]);
    }

    #[test]
    fn rebuild_ignores_usage_and_call_records() {
        let call = ConversationCall {
            call_id: "a:3".into(),
            upto_seq: 1,
        };
        let records = [
            append(1, "one"),
            other(2, Kind::InputReceived),
            change(3, &ConversationChange::Call(call)),
            other(4, Kind::LlmIntent),
            change(5, &ConversationChange::Usage(1234)),
            other(6, Kind::ContextViewUpdated),
            append(7, "two"),
        ];
        assert_eq!(texts(&rebuild(&records, 7).unwrap()), ["one", "two"]);
        // An erase empties the turns.
        let mut erased = records.to_vec();
        erased.push(other(8, Kind::Erased));
        erased.push(append(9, "anew"));
        assert_eq!(texts(&rebuild(&erased, 9).unwrap()), ["anew"]);
    }

    #[test]
    fn rebuild_refuses_a_journal_not_starting_at_one() {
        let records = [append(2, "two"), append(3, "three")];
        assert_eq!(rebuild(&records, 3), Err(RegenError::Truncated));
        // No record at all below a cut above 0.
        assert_eq!(rebuild(&[], 3), Err(RegenError::Truncated));
        assert_eq!(rebuild(&[], 0), Ok(Vec::new()));
    }

    #[test]
    fn rebuild_refuses_a_gap_before_the_cut() {
        let records = [append(1, "one"), append(2, "two"), append(4, "four")];
        assert_eq!(rebuild(&records, 4), Err(RegenError::Truncated));
        // A journal that ends before the cut.
        assert_eq!(rebuild(&records[..2], 3), Err(RegenError::Truncated));
        // A gap after the cut does not matter.
        assert_eq!(texts(&rebuild(&records, 2).unwrap()), ["one", "two"]);
    }

    #[test]
    fn rebuild_refuses_a_sealed_or_garbled_change() {
        let mut sealed = append(2, "two");
        sealed.encryption = Some(truso_core::Encryption::default());
        assert_eq!(
            rebuild(&[append(1, "one"), sealed], 2),
            Err(RegenError::KeyMissing)
        );
        let mut garbled = append(2, "two");
        garbled.payload = b"\x00".to_vec();
        assert_eq!(
            rebuild(&[append(1, "one"), garbled], 2),
            Err(RegenError::KeyMissing)
        );
    }

    #[test]
    fn reasons_are_the_fixed_strings() {
        let all = [
            (RegenError::Truncated, "journal_truncated"),
            (RegenError::Unusable, "summary_unusable"),
            (RegenError::UnknownGenerator, "unknown_generator"),
            (RegenError::KeyMissing, "key_missing"),
            (RegenError::Nothing, "nothing_to_summarise"),
            (RegenError::Unreadable, "journal_unreadable"),
            (RegenError::Provider, "provider_failed"),
        ];
        for (error, reason) in all {
            assert_eq!(error.reason(), reason);
        }
    }

    /// A provider answering from a queue, then with transient errors;
    /// records the requests it is sent.
    #[derive(Default)]
    struct Replies {
        queue: Mutex<VecDeque<Result<LlmOutput, LlmError>>>,
        asked: Mutex<Vec<LlmRequest>>,
    }

    impl Replies {
        fn new(replies: impl IntoIterator<Item = Result<LlmOutput, LlmError>>) -> Self {
            Replies {
                queue: Mutex::new(replies.into_iter().collect()),
                asked: Mutex::default(),
            }
        }

        fn asked(&self) -> Vec<LlmRequest> {
            self.asked.lock().unwrap().clone()
        }
    }

    impl LlmProvider for Replies {
        fn complete<'a>(
            &'a self,
            req: &'a LlmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<LlmOutput, LlmError>> + Send + 'a>> {
            self.asked.lock().unwrap().push(req.clone());
            let next = self.queue.lock().unwrap().pop_front();
            Box::pin(async move {
                next.unwrap_or_else(|| {
                    Err(LlmError::Transient {
                        reason: "down".into(),
                        retry_after: None,
                    })
                })
            })
        }
    }

    fn output(text: &str, stop: StopReason) -> LlmOutput {
        LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text { text: text.into() }],
            },
            stop,
            usage: Usage::default(),
            model: "sum".into(),
            latency_ms: 0,
        }
    }

    fn ok(text: &str) -> Result<LlmOutput, LlmError> {
        Ok(output(text, StopReason::EndTurn))
    }

    fn turns(n: usize) -> Vec<Message> {
        (1..=n).map(|i| Message::user(format!("t{i}"))).collect()
    }

    /// The prompt text of `req`.
    fn prompt(req: &LlmRequest) -> String {
        req.messages.iter().map(Message::text).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_chains_chunks() {
        let provider = Replies::new([ok("S1"), ok("S2"), ok("S3")]);
        let clock = TestClock::default();
        let out = summarise(&provider, &Scripted, &turns(7), 3, &clock, false)
            .await
            .unwrap();
        assert_eq!(out, output("S3", StopReason::EndTurn));
        let asked = provider.asked();
        assert_eq!(asked.len(), 3);
        assert_eq!(prompt(&asked[0]), "None|t1|t2|t3");
        assert!(prompt(&asked[1]).contains("S1"), "{}", prompt(&asked[1]));
        assert_eq!(prompt(&asked[1]), r#"Some("S1")|t4|t5|t6"#);
        assert_eq!(prompt(&asked[2]), r#"Some("S2")|t7"#);
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_stops_on_unusable_chunk() {
        let provider = Replies::new([ok("S1"), Ok(output("cut", StopReason::MaxTokens)), ok("S3")]);
        let clock = TestClock::default();
        let out = summarise(&provider, &Scripted, &turns(7), 3, &clock, false).await;
        assert_eq!(out, Err(RegenError::Unusable));
        assert_eq!(provider.asked().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_fails_on_unusable_last_chunk() {
        let clock = TestClock::default();
        // One chunk, then three: the last output holds no summary.
        for (n, replies) in [
            (2, vec![Ok(output("", StopReason::EndTurn))]),
            (2, vec![Ok(output("cut", StopReason::MaxTokens))]),
            (
                7,
                vec![ok("S1"), ok("S2"), Ok(output("S3", StopReason::Refusal))],
            ),
        ] {
            let calls = replies.len();
            let provider = Replies::new(replies);
            let out = summarise(&provider, &Scripted, &turns(n), 3, &clock, false).await;
            assert_eq!(out, Err(RegenError::Unusable), "{n} turns");
            assert_eq!(provider.asked().len(), calls, "{n} turns");
        }
        // A summariser panicking on the only chunk's output.
        let _silenced = silence_boom();
        let provider = Replies::new([ok("S1")]);
        let panicking = Panicking { in_request: false };
        let out = summarise(&provider, &panicking, &turns(2), 3, &clock, false).await;
        assert_eq!(out, Err(RegenError::Unusable));
        assert_eq!(provider.asked().len(), 1);
        // A usable last output is returned as it is: `step` reads the
        // summary from it again.
        let provider = Replies::new([ok(" S1 ")]);
        let out = summarise(&provider, &Scripted, &turns(2), 3, &clock, false).await;
        assert_eq!(out, Ok(output(" S1 ", StopReason::EndTurn)));
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_fails_after_provider_retries() {
        let provider = Replies::new([ok("S1")]);
        let clock = TestClock::default();
        let out = summarise(&provider, &Scripted, &turns(4), 2, &clock, true).await;
        assert_eq!(out, Err(RegenError::Provider));
        // One answered call, then five failed attempts of the second.
        assert_eq!(provider.asked().len(), 6);
        let provider = Replies::new([Err(LlmError::Permanent("bad".into()))]);
        let out = summarise(&provider, &Scripted, &turns(4), 2, &clock, true).await;
        assert_eq!(out, Err(RegenError::Provider));
        assert_eq!(provider.asked().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_nothing() {
        let provider = Replies::new([ok("S1")]);
        let clock = TestClock::default();
        let out = summarise(&provider, &Scripted, &[], 3, &clock, false).await;
        assert_eq!(out, Err(RegenError::Nothing));
        assert!(provider.asked().is_empty());
    }

    /// A summariser whose `request` or `summary` panics.
    struct Panicking {
        in_request: bool,
    }

    impl Summariser for Panicking {
        fn name(&self) -> &str {
            "panicking"
        }

        fn request(&self, previous: Option<&str>, turns: &[Message]) -> LlmRequest {
            assert!(!self.in_request, "{BOOM}");
            Scripted.request(previous, turns)
        }

        fn summary(&self, _output: &LlmOutput) -> Option<String> {
            panic!("{BOOM}")
        }

        fn render(&self, summary: &str) -> String {
            summary.to_owned()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn summarise_survives_a_panicking_summariser() {
        let _silenced = silence_boom();
        let clock = TestClock::default();
        for in_request in [true, false] {
            let provider = Replies::new([ok("S1"), ok("S2")]);
            let summariser = Panicking { in_request };
            let out = summarise(&provider, &summariser, &turns(4), 2, &clock, false).await;
            assert_eq!(out, Err(RegenError::Unusable), "{in_request}");
            let calls = usize::from(!in_request);
            assert_eq!(provider.asked().len(), calls, "{in_request}");
        }
    }
}
