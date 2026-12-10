//! The context handed to [`Agent::handle`](crate::Agent::handle).

use crate::agent::LlmRequest;
use crate::codec::{Codec, JsonCodec};
use crate::ids::{AgentId, CallId, Timestamp};
use serde::Serialize;

/// Deterministic environment for one call of `handle`.
///
/// Everything it returns is derived from the incoming record and the journal
/// position, so running `handle` twice on the same input gives the same result.
#[derive(Debug)]
pub struct Ctx {
    agent_id: AgentId,
    now: Timestamp,
    rng: u64,
    first_intent_seq: u64,
    pub(crate) llm_calls: Vec<(CallId, LlmRequest)>,
    pub(crate) outputs: Vec<Vec<u8>>,
    pub(crate) emit_error: Option<String>,
}

impl Ctx {
    /// Creates a context. `step_seq` is the first seq of the step (seeds `random`);
    /// `first_intent_seq` is the seq the first `LlmIntent` record will take.
    pub(crate) fn new(
        agent_id: &AgentId,
        now: Timestamp,
        step_seq: u64,
        first_intent_seq: u64,
    ) -> Self {
        Ctx {
            agent_id: agent_id.clone(),
            now,
            rng: seed(agent_id, step_seq),
            first_intent_seq,
            llm_calls: Vec::new(),
            outputs: Vec::new(),
            emit_error: None,
        }
    }

    /// Id of the agent being handled.
    pub fn agent_id(&self) -> &AgentId {
        &self.agent_id
    }

    /// The timestamp of the incoming record. The only clock `handle` may read.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    /// A pseudo-random number, stable for the same agent and journal position.
    pub fn random(&mut self) -> u64 {
        // splitmix64
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Emits an output, encoded as JSON. Published only if the step commits.
    ///
    /// If the value cannot be encoded, the whole input is rejected.
    pub fn emit<T: Serialize>(&mut self, output: &T) {
        match JsonCodec::encode(output) {
            Ok(bytes) => self.outputs.push(bytes),
            Err(e) => {
                self.emit_error
                    .get_or_insert_with(|| format!("output encoding failed: {e}"));
            }
        }
    }

    /// Requests an LLM call and returns its id. The call runs only after the
    /// step commits; its result arrives later as [`Input::LlmResult`](crate::Input::LlmResult).
    pub fn call_llm(&mut self, req: LlmRequest) -> CallId {
        let seq = self.first_intent_seq + self.llm_calls.len() as u64;
        let call_id = CallId::derive(&self.agent_id, seq);
        self.llm_calls.push((call_id.clone(), req));
        call_id
    }
}

/// FNV-1a 64 over the agent id and the seq: stable across processes and Rust versions.
fn seed(agent_id: &AgentId, seq: u64) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let bytes = agent_id
        .as_str()
        .bytes()
        .chain([0])
        .chain(seq.to_le_bytes());
    bytes.fold(OFFSET, |h, b| (h ^ u64::from(b)).wrapping_mul(PRIME))
}
