//! Rebuilding a partition's agent state from its local store and the tail
//! of its journal.

use std::collections::{HashMap, HashSet};
use std::iter::Peekable;
use std::mem;

use truso_blob::{BlobError, BlobStore, MAX_BLOB_BYTES};
use truso_core::{
    Agent, AgentCell, AgentId, EffectRequest, Envelope, PendingCall, replay_reads_payload,
};
use truso_storage::{AgentKeys, JournalRead};

use crate::RuntimeError;
use crate::blobs;
use crate::crypt::decrypt_record;
use crate::snapshots::Dirty;
use crate::store::{BlockingStore, CATCH_UP_BATCH, Restored};

/// The state of one partition, as of the end of its journal.
pub(crate) struct Recovered<A: Agent> {
    /// Every agent with at least one journal record.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// LLM and tool calls with a recorded intent and no recorded answer,
    /// taken from the cells.
    pub pending: Vec<(AgentId, EffectRequest)>,
    /// Journal records read and folded: those the store did not hold yet.
    pub replayed: usize,
    /// Why the store was wiped before the replay, if it was.
    pub wiped: Option<String>,
    /// The agents with a journal record replay reads that names a key they
    /// do not have: their records from that one on were folded without
    /// their payloads.
    pub keyless: HashSet<AgentId>,
    /// The id of the key each agent's encrypted records name, as the store
    /// holds them after the replay.
    pub key_ids: HashMap<AgentId, String>,
    /// The agents the store held as hollow before the replay
    /// ([`Restored::hollow`]): folded without their payloads by an earlier
    /// open, their key missing then and still.
    pub hollow: HashSet<AgentId>,
    /// The dirty agents: those the store held as dirty, and those with a
    /// record folded by the replay.
    pub dirty: HashMap<AgentId, Dirty>,
    /// The last watermark written to storage, as the store held it; `None`
    /// if the store was wiped.
    pub watermark: Option<i64>,
    /// The journal end offset recovery read to.
    pub end: i64,
}

/// Loads partition `partition`'s cells from `store`, then reads the journal
/// from the store's last applied record to its end, checks that record, folds
/// the records after it in and writes the result back to the store. A store
/// that does not match the journal is wiped first, and the whole journal is
/// read.
///
/// Records to fold whose payload is in the blob store are resolved from
/// `blobs` first, for the kinds whose payload replay reads. The records are
/// resolved and folded in chunks of at most [`CATCH_UP_BATCH`] records and
/// at most [`MAX_BLOB_BYTES`] of payloads fetched from the blob store,
/// whichever limit comes first (see [`next_chunk`]), so the fetched
/// payloads of one chunk at most are held at once. A record with a reference fails
/// recovery with [`RuntimeError::Blob`] if its blob cannot be fetched, or if
/// there is no blob store.
///
/// An encrypted record whose payload replay reads is decrypted with its
/// agent's key in `keys` after its blob is resolved. If the agent does not
/// hold the key the record names, the agent is keyless from that record
/// on: its records are folded without their payloads and their blobs are
/// not fetched. A record that names the agent's key and does not open fails
/// recovery with [`RuntimeError::Decrypt`].
///
/// A store holding a hollow agent whose key `keys` holds again is wiped
/// first ([`PartitionStore::restore`]).
///
/// Open the partition's writer first: it aborts any unit of work a previous
/// owner left open, which could otherwise still commit below the end read.
///
/// [`PartitionStore::restore`]: crate::store::PartitionStore::restore
pub(crate) async fn recover<A: Agent>(
    reader: &dyn JournalRead,
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    name: &str,
    partition: i32,
    store: &BlockingStore,
) -> Result<Recovered<A>, RuntimeError> {
    let (start, end) = reader.offsets(name, partition).await?;
    let present: HashSet<String> = keys.keys().cloned().collect();
    let restored = store
        .run(move |s| s.restore::<A>(start, end, &present))
        .await?;
    let records = reader
        .read_partition(name, partition, restored.read_from())
        .await?;
    let (restored, mut records, held) = store
        .run(move |s| {
            let mut restored = restored;
            let held = s.check_tail(&mut restored, &records)?;
            Ok((restored, records, held))
        })
        .await?;
    let held = match held {
        Some(held) => held,
        None => {
            // Wiped: the journal is read again from the start.
            records = reader
                .read_partition(name, partition, restored.from)
                .await?;
            0
        }
    };
    let Restored {
        cells,
        key_ids,
        hollow,
        dirty,
        watermark,
        wiped,
        ..
    } = restored;
    let replayed = records.len() - held;
    let tail = records.into_iter().skip(held);
    let limits = ChunkLimits {
        records: CATCH_UP_BATCH,
        bytes: MAX_BLOB_BYTES as u64,
    };
    let folded = fold_tail(blobs, keys, tail, store, cells, dirty, limits).await?;
    let pending = pending_calls(&folded.cells);
    let mut all_key_ids = key_ids;
    all_key_ids.extend(folded.key_ids);
    Ok(Recovered {
        cells: folded.cells,
        pending,
        replayed,
        wiped,
        keyless: folded.keyless,
        key_ids: all_key_ids,
        hollow,
        dirty: folded.dirty,
        watermark,
        end,
    })
}

/// How much of the journal tail recovery resolves and folds at once.
#[derive(Clone, Copy, Debug)]
struct ChunkLimits {
    /// The most records in a chunk.
    records: usize,
    /// The most payload bytes a chunk fetches from the blob store, unless
    /// its one record fetches more.
    bytes: u64,
}

/// What [`fold_tail`] gives.
struct Folded<A: Agent> {
    /// The cells, with the whole tail folded in.
    cells: HashMap<AgentId, AgentCell<A>>,
    /// The agents found keyless in the tail ([`Recovered::keyless`]).
    keyless: HashSet<AgentId>,
    /// The key id of each agent with an encrypted record in the tail.
    key_ids: HashMap<AgentId, String>,
    /// The dirty agents, with the tail's records counted.
    dirty: HashMap<AgentId, Dirty>,
}

/// Resolves, decrypts and folds `tail`, in offset order, into `cells`
/// (counting each record in `dirty`) chunk by chunk ([`next_chunk`]), writing each chunk's result to `store`
/// before the next chunk's payloads are fetched. Folding is the same as for
/// one chunk of every record: only where the store writes are cut depends
/// on `limits`.
///
/// A record replay reads whose key `keys` lacks makes its agent keyless:
/// the records before it are folded first, then the agent's records from it
/// on are folded opaque ([`PartitionStore::catch_up`]), unresolved and
/// undecrypted.
///
/// [`PartitionStore::catch_up`]: crate::store::PartitionStore::catch_up
async fn fold_tail<A: Agent>(
    blobs: Option<&dyn BlobStore>,
    keys: &AgentKeys,
    tail: impl Iterator<Item = (i64, Envelope)>,
    store: &BlockingStore,
    cells: HashMap<AgentId, AgentCell<A>>,
    dirty: HashMap<AgentId, Dirty>,
    limits: ChunkLimits,
) -> Result<Folded<A>, RuntimeError> {
    let mut tail = tail.peekable();
    let mut folded = Folded {
        cells,
        keyless: HashSet::new(),
        key_ids: HashMap::new(),
        dirty,
    };
    loop {
        let chunk = next_chunk(&mut tail, limits);
        if chunk.is_empty() {
            return Ok(folded);
        }
        // The records resolved and decrypted, not folded yet.
        let mut ready = Vec::with_capacity(chunk.len());
        for (offset, mut env) in chunk {
            let agent_id = AgentId::from(env.agent_id.as_str());
            if let Some(enc) = &env.encryption {
                folded.key_ids.insert(agent_id.clone(), enc.key_id.clone());
            }
            let reads = replay_reads_payload(env.kind());
            if reads && !folded.keyless.contains(&agent_id) && key_missing(keys, &env) {
                // The records before this one fold as the agent was until now.
                fold_chunk(store, &mut folded, mem::take(&mut ready)).await?;
                folded.keyless.insert(agent_id.clone());
            }
            if !folded.keyless.contains(&agent_id) {
                resolve_blob(blobs, &mut env).await?;
                if reads {
                    // Not `KeyMissing`: checked above.
                    decrypt_record(keys, &mut env)?;
                }
            }
            ready.push((offset, env));
        }
        fold_chunk(store, &mut folded, ready).await?;
    }
}

/// Whether `env` is encrypted with a key its agent does not hold in `keys`.
fn key_missing(keys: &AgentKeys, env: &Envelope) -> bool {
    env.encryption.as_ref().is_some_and(|enc| {
        keys.get(&env.agent_id)
            .is_none_or(|key| key.id() != enc.key_id)
    })
}

/// Folds `records` into `folded.cells` through the store's catch-up, the
/// keyless agents opaque, counting them in `folded.dirty`; no record is
/// covered by a snapshot. Does nothing for no records.
async fn fold_chunk<A: Agent>(
    store: &BlockingStore,
    folded: &mut Folded<A>,
    records: Vec<(i64, Envelope)>,
) -> Result<(), RuntimeError> {
    if records.is_empty() {
        return Ok(());
    }
    let (cells, dirty) = (mem::take(&mut folded.cells), mem::take(&mut folded.dirty));
    let (opaque, key_ids) = (folded.keyless.clone(), folded.key_ids.clone());
    (folded.cells, folded.dirty) = store
        .run(move |s| {
            let (mut cells, mut dirty) = (cells, dirty);
            s.catch_up(
                &mut cells,
                &records,
                &opaque,
                &key_ids,
                &HashMap::new(),
                &mut dirty,
            )?;
            Ok((cells, dirty))
        })
        .await?;
    Ok(())
}

/// The payload bytes replay fetches from the blob store for `env`: the size
/// its reference gives, for a kind whose payload replay reads; 0 otherwise.
/// The store refuses bytes whose length differs from the reference's.
fn fetched_bytes(env: &Envelope) -> u64 {
    match &env.blob {
        Some(blob) if replay_reads_payload(env.kind()) => blob.size,
        _ => 0,
    }
}

/// Takes the next chunk off `tail`: records in order, at most
/// `limits.records` of them, stopping before a record whose payload would
/// take the bytes the chunk fetches ([`fetched_bytes`]) over `limits.bytes`.
/// A chunk always holds at least one record, so a record over the byte
/// limit is a chunk of its own; it is empty only when `tail` is.
fn next_chunk(
    tail: &mut Peekable<impl Iterator<Item = (i64, Envelope)>>,
    limits: ChunkLimits,
) -> Vec<(i64, Envelope)> {
    let mut chunk = Vec::new();
    let mut bytes: u64 = 0;
    while chunk.len() < limits.records {
        let first = chunk.is_empty();
        let Some(record) = tail
            .next_if(|(_, env)| first || bytes.saturating_add(fetched_bytes(env)) <= limits.bytes)
        else {
            break;
        };
        bytes = bytes.saturating_add(fetched_bytes(&record.1));
        chunk.push(record);
    }
    chunk
}

/// Fetches from `blobs` the payload of `env` if it holds a blob reference
/// and replay reads its payload; otherwise the record keeps its reference.
/// Fails for a record with a reference if there is no blob store.
async fn resolve_blob(
    blobs: Option<&dyn BlobStore>,
    env: &mut Envelope,
) -> Result<(), RuntimeError> {
    if env.blob.is_none() {
        return Ok(());
    }
    let resolved = match blobs {
        None => Err(BlobError::Config(
            "a journal record holds a blob reference and no blob store is configured".into(),
        )),
        Some(store) if replay_reads_payload(env.kind()) => blobs::resolve(store, env).await,
        Some(_) => Ok(()),
    };
    resolved.map_err(|source| RuntimeError::Blob {
        agent_id: env.agent_id.clone(),
        seq: env.seq,
        source,
    })
}

/// The LLM and tool calls `cells` hold as pending, as effects to dispatch.
fn pending_calls<A: Agent>(
    cells: &HashMap<AgentId, AgentCell<A>>,
) -> Vec<(AgentId, EffectRequest)> {
    cells
        .iter()
        .flat_map(|(agent_id, cell)| {
            cell.pending_calls.iter().map(|(call_id, pending)| {
                let call_id = call_id.clone();
                let effect = match pending {
                    PendingCall::Llm(request) => EffectRequest::Llm {
                        call_id,
                        request: request.clone(),
                    },
                    PendingCall::Tool { request, retries } => EffectRequest::Tool {
                        call_id,
                        request: request.clone(),
                        retries: *retries,
                    },
                };
                (agent_id.clone(), effect)
            })
        })
        .collect()
}

/// Folds journal records, in offset order, into per-agent cells and collects
/// the calls the cells hold as pending at the end: a full replay, the
/// reference the store is checked against.
#[cfg(test)]
pub(crate) fn fold<A: Agent>(
    records: impl IntoIterator<Item = truso_core::Envelope>,
) -> Result<Recovered<A>, truso_core::ReplayError> {
    let mut cells: HashMap<AgentId, AgentCell<A>> = HashMap::new();
    let mut replayed = 0;
    for env in records {
        let agent_id = AgentId::from(env.agent_id.as_str());
        truso_core::apply_journal(cells.entry(agent_id).or_default(), &env)?;
        replayed += 1;
    }
    let pending = pending_calls(&cells);
    Ok(Recovered {
        cells,
        pending,
        replayed,
        wiped: None,
        keyless: HashSet::new(),
        key_ids: HashMap::new(),
        hollow: HashSet::new(),
        dirty: HashMap::new(),
        watermark: None,
        end: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter::Counter;
    use echo_llm::EchoLlm;
    use truso_core::{
        Block, CallId, Cause, Envelope, Incoming, IncomingKind, Kind, LlmOutput, LlmRequest,
        Message, ReplayError, Role, StopReason, TEXT_CODEC, Timestamp, Usage, apply_journal, step,
    };

    fn incoming(kind: IncomingKind, payload: &[u8], call_id: Option<&CallId>) -> Incoming {
        Incoming {
            codec: if matches!(kind, IncomingKind::Command | IncomingKind::LlmResult) {
                "json".into()
            } else {
                TEXT_CODEC.into()
            },
            reason: (kind == IncomingKind::LlmFailed).then(|| "down".to_owned()),
            kind,
            payload: payload.to_vec(),
            call_id: call_id.cloned(),
            command_id: None,
            cause: Cause {
                topic: "truso.t.commands".into(),
                partition: 0,
                offset: 0,
            },
            timestamp: Timestamp::from_millis(1),
        }
    }

    /// Runs `inputs` for `agent` through `step`, folding each step into `cells`;
    /// returns the journal written.
    fn run<A: Agent>(
        cells: &mut HashMap<AgentId, AgentCell<A>>,
        agent: &str,
        inputs: Vec<Incoming>,
    ) -> Vec<Envelope> {
        let id = AgentId::from(agent);
        let cell = cells.entry(id.clone()).or_default();
        let mut journal = Vec::new();
        for i in inputs {
            let out = step(&id, cell, i);
            for env in &out.journal {
                apply_journal(cell, env).unwrap();
            }
            journal.extend(out.journal);
        }
        journal
    }

    /// The JSON of an output whose one text block is `text`, as an
    /// `llm_result` command carries it.
    fn answer(text: &str) -> Vec<u8> {
        serde_json::to_vec(&LlmOutput {
            message: Message {
                role: Role::Assistant,
                content: vec![Block::Text { text: text.into() }],
            },
            stop: StopReason::EndTurn,
            usage: Usage::default(),
            model: "fake".into(),
            latency_ms: 0,
        })
        .unwrap()
    }

    #[test]
    fn fold_rebuilds_every_agent_of_the_partition() {
        let add = |n: i64| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Add":{{"amount":{n}}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = run::<Counter>(&mut live, "a", vec![add(1), add(2)]);
        journal.extend(run::<Counter>(
            &mut live,
            "b",
            vec![add(5), incoming(IncomingKind::Command, b"{", None)],
        ));
        journal.extend(run::<Counter>(&mut live, "a", vec![add(3)]));

        let rec = fold::<Counter>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert_eq!(rec.cells[&AgentId::from("a")].state.value, 6);
        assert!(rec.pending.is_empty());
    }

    #[test]
    fn fold_collects_llm_calls_without_a_result() {
        let ask = |t: &str| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Ask":{{"text":"{t}"}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = run::<EchoLlm>(&mut live, "e", vec![ask("one"), ask("two")]);
        let first = CallId::derive(&AgentId::from("e"), 2);
        let second = CallId::derive(&AgentId::from("e"), 4);
        journal.extend(run::<EchoLlm>(
            &mut live,
            "e",
            vec![incoming(
                IncomingKind::LlmResult,
                &answer("1"),
                Some(&first),
            )],
        ));

        let rec = fold::<EchoLlm>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert_eq!(rec.cells[&AgentId::from("e")].state.answers, ["1"]);
        assert_eq!(
            rec.pending,
            [(
                AgentId::from("e"),
                EffectRequest::Llm {
                    call_id: second,
                    request: LlmRequest::prompt("fake", "two", echo_llm::MAX_TOKENS),
                },
            )]
        );
    }

    #[test]
    fn fold_does_not_return_failed_calls() {
        let ask = incoming(IncomingKind::Command, br#"{"Ask":{"text":"one"}}"#, None);
        let mut live = HashMap::new();
        let mut journal = run::<EchoLlm>(&mut live, "e", vec![ask]);
        let call = CallId::derive(&AgentId::from("e"), 2);
        journal.extend(run::<EchoLlm>(
            &mut live,
            "e",
            vec![incoming(IncomingKind::LlmFailed, b"", Some(&call))],
        ));

        let rec = fold::<EchoLlm>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert!(rec.pending.is_empty());
    }

    #[test]
    fn fold_collects_tool_calls_without_an_outcome() {
        let request = truso_core::ToolRequest {
            tool: "lookup".into(),
            args: serde_json::json!({ "n": 1 }),
        };
        let call = CallId::derive(&AgentId::from("a"), 2);
        let record = |seq: u64, kind: Kind, call_id: Option<&CallId>, payload: Vec<u8>| Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload,
            payload_codec: "json".into(),
            call_id: call_id.map(|c| c.as_str().to_owned()),
            ..Default::default()
        };
        let journal = vec![
            record(1, Kind::InputReceived, None, b"{}".to_vec()),
            record(
                2,
                Kind::ToolIntent,
                Some(&call),
                serde_json::to_vec(&request).unwrap(),
            ),
            record(3, Kind::InputReceived, Some(&call), Vec::new()),
            record(4, Kind::ToolRetry, Some(&call), Vec::new()),
        ];
        let rec = fold::<Counter>(journal).unwrap();
        assert_eq!(
            rec.pending,
            [(
                AgentId::from("a"),
                EffectRequest::Tool {
                    call_id: call,
                    request,
                    retries: 1
                }
            )]
        );
    }

    /// A record of agent `a` of `kind` at `seq` whose payload is in the
    /// blob store, `size` bytes long (the reference only: nothing is
    /// stored).
    fn referencing(seq: u64, kind: Kind, size: u64) -> (i64, Envelope) {
        let env = Envelope {
            agent_id: "a".into(),
            seq,
            kind: kind as i32,
            payload_codec: "json".into(),
            blob: Some(truso_core::envelope::BlobRef {
                hash: vec![0; 32],
                size,
                media_type: "application/json".into(),
            }),
            ..Default::default()
        };
        (seq as i64, env)
    }

    #[test]
    fn next_chunk_cuts_at_the_record_or_byte_limit_whichever_comes_first() {
        let limits = ChunkLimits {
            records: 4,
            bytes: 100,
        };
        let plain = |seq: u64| {
            let env = Envelope {
                agent_id: "a".into(),
                seq,
                kind: Kind::Event as i32,
                payload: b"{}".to_vec(),
                ..Default::default()
            };
            (seq as i64, env)
        };
        let records = vec![
            plain(1),
            referencing(2, Kind::Event, 60),
            referencing(3, Kind::LlmIntent, 30),
            // Over the limit with the two before it: starts a chunk.
            referencing(4, Kind::ToolIntent, 20),
            // Replay does not read this kind's payload: costs nothing.
            referencing(5, Kind::InputReceived, 1_000),
            plain(6),
            plain(7),
            // Over the limit on its own: a chunk of its own.
            referencing(8, Kind::Event, 150),
            referencing(9, Kind::Event, 100),
            plain(10),
            plain(11),
            plain(12),
            plain(13),
            plain(14),
        ];
        let mut tail = records.clone().into_iter().peekable();
        let mut chunks = Vec::new();
        loop {
            let chunk = next_chunk(&mut tail, limits);
            if chunk.is_empty() {
                break;
            }
            chunks.push(chunk);
        }
        let seqs: Vec<Vec<u64>> = chunks
            .iter()
            .map(|c| c.iter().map(|(_, e)| e.seq).collect())
            .collect();
        assert_eq!(
            seqs,
            [
                vec![1, 2, 3],
                vec![4, 5, 6, 7],
                vec![8],
                vec![9, 10, 11, 12],
                vec![13, 14],
            ]
        );
        for chunk in &chunks {
            let bytes: u64 = chunk.iter().map(|(_, e)| fetched_bytes(e)).sum();
            assert!(chunk.len() <= limits.records, "{seqs:?}");
            assert!(bytes <= limits.bytes || chunk.len() == 1, "{seqs:?}");
        }
        let all: Vec<(i64, Envelope)> = chunks.into_iter().flatten().collect();
        assert_eq!(all, records);
    }

    #[tokio::test]
    async fn fold_tail_with_a_small_byte_limit_folds_every_record() {
        let add = |n: i64| {
            incoming(
                IncomingKind::Command,
                format!(r#"{{"Add":{{"amount":{n}}}}}"#).as_bytes(),
                None,
            )
        };
        let mut live = HashMap::new();
        let mut journal = Vec::new();
        for n in 0..30 {
            let agent = ["a", "b", "c"][n % 3];
            journal.extend(run::<Counter>(&mut live, agent, vec![add(n as i64)]));
        }
        let blobs = truso_blob::ObjectBlobStore::memory();
        let mut offloaded = journal.clone();
        blobs::offload(&blobs, &crate::BlobOptions { threshold: 0 }, &mut offloaded)
            .await
            .unwrap();
        let events = offloaded
            .iter()
            .filter(|e| e.kind() == Kind::Event && e.blob.is_some())
            .count();
        assert_eq!(events, 30);
        let records: Vec<(i64, Envelope)> = offloaded
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env))
            .collect();
        // About two event payloads per chunk.
        let limits = ChunkLimits {
            records: CATCH_UP_BATCH,
            bytes: 50,
        };
        let store = BlockingStore::new(crate::store::PartitionStore::new(
            Box::new(truso_state::MemoryStore::default()),
            "t",
            0,
            <Counter as Agent>::SCHEMA_VERSION,
        ));
        let cells = fold_tail::<Counter>(
            Some(&blobs),
            &truso_storage::AgentKeys::new(),
            records.into_iter(),
            &store,
            HashMap::new(),
            HashMap::new(),
            limits,
        )
        .await
        .unwrap()
        .cells;
        assert_eq!(cells, live);
        assert_eq!(cells, fold::<Counter>(journal).unwrap().cells);
    }

    /// An empty in-memory partition store of agent type `t`, partition 0.
    fn memory_store() -> BlockingStore {
        BlockingStore::new(crate::store::PartitionStore::new(
            Box::new(truso_state::MemoryStore::default()),
            "t",
            0,
            <Counter as Agent>::SCHEMA_VERSION,
        ))
    }

    fn add(n: i64) -> Incoming {
        let payload = format!(r#"{{"Add":{{"amount":{n}}}}}"#);
        incoming(IncomingKind::Command, payload.as_bytes(), None)
    }

    type Cells = HashMap<AgentId, AgentCell<Counter>>;

    /// Counter commands for agents `a` and `b`, run live: returns the live
    /// cells and the journal with offsets, each agent's records sealed with
    /// its key in `keys` (plaintext for an agent without one).
    fn sealed_journal(keys: &truso_storage::AgentKeys) -> (Cells, Vec<(i64, Envelope)>) {
        let mut live = HashMap::new();
        let mut journal = Vec::new();
        for n in 0..6 {
            let agent = ["a", "b"][n % 2];
            let mut records = run::<Counter>(&mut live, agent, vec![add(n as i64 + 1)]);
            if let Some(key) = keys.get(agent) {
                crate::crypt::encrypt_records(key, &mut records).unwrap();
            }
            journal.extend(records);
        }
        let journal = journal
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env))
            .collect();
        (live, journal)
    }

    fn limits() -> ChunkLimits {
        ChunkLimits {
            records: CATCH_UP_BATCH,
            bytes: MAX_BLOB_BYTES as u64,
        }
    }

    fn two_keys() -> truso_storage::AgentKeys {
        ["a", "b"]
            .into_iter()
            .map(|agent| (agent.to_owned(), truso_crypt::AgentKey::generate().unwrap()))
            .collect()
    }

    #[tokio::test]
    async fn encrypted_tail_is_decrypted_before_folding() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        assert!(journal.iter().all(|(_, e)| e.encryption.is_some()));
        let end = journal.len() as i64;
        let store = memory_store();
        // An empty store, as a first takeover finds it.
        store
            .run(|s| s.restore::<Counter>(0, 0, &HashSet::new()))
            .await
            .unwrap();
        let folded = fold_tail::<Counter>(
            None,
            &keys,
            journal.into_iter(),
            &store,
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.cells, live);
        assert!(folded.keyless.is_empty());
        let ids: HashMap<AgentId, String> = keys
            .iter()
            .map(|(agent, key)| (AgentId::from(agent.as_str()), key.id().to_owned()))
            .collect();
        assert_eq!(folded.key_ids, ids);
        // The store holds the decrypted state and the key ids.
        let restored = store
            .run(move |s| s.restore::<Counter>(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.cells, live);
        assert_eq!(restored.key_ids, ids);
    }

    #[tokio::test]
    async fn tampered_sealed_record_fails_recovery() {
        let keys = two_keys();
        let (_, mut journal) = sealed_journal(&keys);
        // A record replay reads, naming a key the agent holds, altered.
        let (_, event) = journal
            .iter_mut()
            .find(|(_, e)| e.agent_id == "a" && e.kind() == Kind::Event)
            .expect("an event of a");
        event.payload[0] ^= 1;
        let store = memory_store();
        let result = fold_tail::<Counter>(
            None,
            &keys,
            journal.into_iter(),
            &store,
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await;
        assert!(
            matches!(result, Err(RuntimeError::Decrypt { .. })),
            "{:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn records_of_an_agent_without_its_key_are_skipped_and_reported_keyless() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        let mut held = keys.clone();
        held.remove("a");
        let store = memory_store();
        let folded = fold_tail::<Counter>(
            None,
            &held,
            journal.into_iter(),
            &store,
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await
        .unwrap();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        assert_eq!(folded.keyless, HashSet::from([a.clone()]));
        assert_eq!(folded.cells[&b], live[&b]);
        let opaque = &folded.cells[&a];
        assert_eq!(opaque.next_seq, live[&a].next_seq, "every record folded");
        assert_eq!(opaque.state, Default::default(), "no event applied");
        // The key id of the missing key is recorded too.
        assert_eq!(folded.key_ids[&a], keys["a"].id());
    }

    #[tokio::test]
    async fn records_before_the_first_keyless_one_are_folded_with_their_payloads() {
        // Agent a wrote plaintext, then records sealed with a key now lost,
        // all in one chunk; agent b is plaintext throughout.
        let lost = two_keys();
        let mut live = HashMap::new();
        let mut journal = run::<Counter>(&mut live, "a", vec![add(5)]);
        let mut sealed = run::<Counter>(&mut live, "a", vec![add(7)]);
        crate::crypt::encrypt_records(&lost["a"], &mut sealed).unwrap();
        journal.extend(sealed);
        journal.extend(run::<Counter>(&mut live, "b", vec![add(2)]));
        let tail = journal
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let folded = fold_tail::<Counter>(
            None,
            &truso_storage::AgentKeys::new(),
            tail,
            &memory_store(),
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await
        .unwrap();
        let (a, b) = (AgentId::from("a"), AgentId::from("b"));
        assert_eq!(folded.keyless, HashSet::from([a.clone()]));
        assert_eq!(
            folded.cells[&a].state.value, 5,
            "the plaintext event applied"
        );
        assert_eq!(folded.cells[&a].next_seq, live[&a].next_seq);
        assert_eq!(folded.cells[&b], live[&b]);
    }

    #[tokio::test]
    async fn blob_of_a_keyless_record_is_not_fetched() {
        let keys = two_keys();
        let (_, journal) = sealed_journal(&keys);
        let memory = truso_blob::ObjectBlobStore::memory();
        let mut records: Vec<Envelope> = journal.into_iter().map(|(_, e)| e).collect();
        blobs::offload(&memory, &crate::BlobOptions { threshold: 0 }, &mut records)
            .await
            .unwrap();
        assert!(records.iter().all(|e| e.blob.is_some()));
        let tail = records
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let failing = blobs::FailingStore::new(|| BlobError::Unavailable("down".into()));
        let folded = fold_tail::<Counter>(
            Some(&failing),
            &truso_storage::AgentKeys::new(),
            tail,
            &memory_store(),
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.keyless.len(), 2);
        assert_eq!(
            failing.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a blob was fetched"
        );
    }

    #[tokio::test]
    async fn encrypted_blob_record_is_resolved_then_decrypted() {
        let keys = two_keys();
        let (live, journal) = sealed_journal(&keys);
        let memory = truso_blob::ObjectBlobStore::memory();
        let mut records: Vec<Envelope> = journal.into_iter().map(|(_, e)| e).collect();
        blobs::offload(&memory, &crate::BlobOptions { threshold: 0 }, &mut records)
            .await
            .unwrap();
        assert!(
            records
                .iter()
                .all(|e| e.blob.is_some() && e.encryption.is_some())
        );
        let tail = records
            .into_iter()
            .enumerate()
            .map(|(offset, env)| (offset as i64, env));
        let folded = fold_tail::<Counter>(
            Some(&memory),
            &keys,
            tail,
            &memory_store(),
            HashMap::new(),
            HashMap::new(),
            limits(),
        )
        .await
        .unwrap();
        assert_eq!(folded.cells, live);
        assert!(folded.keyless.is_empty());
    }

    #[test]
    fn fold_reports_a_seq_gap() {
        let journal = vec![Envelope {
            agent_id: "a".into(),
            seq: 2,
            kind: Kind::InputReceived as i32,
            ..Default::default()
        }];
        assert!(matches!(
            fold::<Counter>(journal),
            Err(ReplayError::SeqGap {
                expected: 1,
                found: 2
            })
        ));
    }
}
