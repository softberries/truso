//! The context handed to [`Agent::handle`](crate::Agent::handle).

use crate::agent::{LlmRequest, ToolRequest};
use crate::codec::{Codec, JsonCodec};
use crate::ids::{AgentId, CallId, Timestamp};
use crate::step::EffectRequest;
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
    /// LLM and tool calls, in the order `handle` made them.
    pub(crate) calls: Vec<EffectRequest>,
    pub(crate) outputs: Vec<Vec<u8>>,
    /// Why an output or tool arguments could not be encoded; the first such
    /// error rejects the whole input.
    pub(crate) encode_error: Option<String>,
}

impl Ctx {
    /// Creates a context. `step_seq` is the first seq of the step (seeds `random`);
    /// `first_intent_seq` is the seq the first intent record will take.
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
            calls: Vec::new(),
            outputs: Vec::new(),
            encode_error: None,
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
                self.encode_error
                    .get_or_insert_with(|| format!("output encoding failed: {e}"));
            }
        }
    }

    /// Requests an LLM call and returns its id. The call runs only after the
    /// step commits; its result arrives later as [`Input::LlmResult`](crate::Input::LlmResult).
    pub fn call_llm(&mut self, req: LlmRequest) -> CallId {
        let call_id = self.next_call_id();
        self.calls.push(EffectRequest::Llm {
            call_id: call_id.clone(),
            request: req,
        });
        call_id
    }

    /// Requests a call of the tool `tool` with `args`, encoded as JSON, and
    /// returns its id. The call runs only after the step commits; its outcome
    /// arrives later as [`Input::ToolResult`](crate::Input::ToolResult).
    ///
    /// If `args` cannot be encoded, the whole input is rejected.
    pub fn call_tool<T: Serialize>(&mut self, tool: &str, args: &T) -> CallId {
        let call_id = self.next_call_id();
        match serde_json::to_value(args) {
            Ok(args) => self.calls.push(EffectRequest::Tool {
                call_id: call_id.clone(),
                request: ToolRequest {
                    tool: tool.to_owned(),
                    args,
                },
                retries: 0,
            }),
            Err(e) => {
                self.encode_error.get_or_insert_with(|| {
                    format!("arguments of tool {tool:?} failed to encode: {e}")
                });
            }
        }
        call_id
    }

    /// The id the next call takes: derived from the seq of its intent record.
    fn next_call_id(&self) -> CallId {
        CallId::derive(
            &self.agent_id,
            self.first_intent_seq + self.calls.len() as u64,
        )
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
