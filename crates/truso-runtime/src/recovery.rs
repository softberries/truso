//! Rebuilding a partition's agent state from its journal.

use std::collections::HashMap;

use truso_core::{Agent, AgentCell, AgentId, EffectRequest, Envelope, ReplayError, apply_journal};
use truso_journal::{JournalReader, KafkaConfig};

use crate::RuntimeError;

/// The state of one partition, folded from its journal.
pub(crate) struct Recovered<A: Agent> {
    /// Every agent with at least one journal record.
    pub cells: HashMap<AgentId, AgentCell<A>>,
    /// LLM calls with a recorded intent and no recorded result or failure,
    /// taken from the cells.
    pub pending: Vec<(AgentId, EffectRequest)>,
}

/// Reads journal partition `partition` from the start to its end and folds it.
///
/// Create the partition's `TxnWriter` first: it aborts any transaction a
/// previous owner left open, which would otherwise hold the read back.
pub(crate) async fn recover<A: Agent>(
    cfg: &KafkaConfig,
    name: &str,
    partition: i32,
) -> Result<Recovered<A>, RuntimeError> {
    let records = JournalReader::read_partition(cfg, name, partition, 0).await?;
    fold(records.into_iter().map(|(_, env)| env)).map_err(|source| RuntimeError::Replay {
        agent_type: name.to_owned(),
        partition,
        source,
    })
}

/// Folds journal records, in offset order, into per-agent cells and collects
/// the LLM calls the cells hold as pending at the end.
pub(crate) fn fold<A: Agent>(
    records: impl IntoIterator<Item = Envelope>,
) -> Result<Recovered<A>, ReplayError> {
    let mut cells: HashMap<AgentId, AgentCell<A>> = HashMap::new();
    for env in records {
        let agent_id = AgentId::from(env.agent_id.as_str());
        apply_journal(cells.entry(agent_id).or_default(), &env)?;
    }
    let pending = cells
        .iter()
        .flat_map(|(agent_id, cell)| {
            cell.pending_calls.iter().map(|(call_id, request)| {
                let effect = EffectRequest::Llm {
                    call_id: call_id.clone(),
                    request: request.clone(),
                };
                (agent_id.clone(), effect)
            })
        })
        .collect();
    Ok(Recovered { cells, pending })
}

#[cfg(test)]
mod tests {
    use super::*;
    use counter::Counter;
    use echo_llm::EchoLlm;
    use truso_core::{
        CallId, Cause, Incoming, IncomingKind, Kind, LlmRequest, TEXT_CODEC, Timestamp, step,
    };

    fn incoming(kind: IncomingKind, payload: &[u8], call_id: Option<&CallId>) -> Incoming {
        Incoming {
            kind,
            payload: payload.to_vec(),
            codec: if kind == IncomingKind::Command {
                "json".into()
            } else {
                TEXT_CODEC.into()
            },
            call_id: call_id.cloned(),
            command_id: None,
            reason: (kind == IncomingKind::LlmFailed).then(|| "down".to_owned()),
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
            vec![incoming(IncomingKind::LlmResult, b"1", Some(&first))],
        ));

        let rec = fold::<EchoLlm>(journal).unwrap();
        assert_eq!(rec.cells, live);
        assert_eq!(
            rec.pending,
            [(
                AgentId::from("e"),
                EffectRequest::Llm {
                    call_id: second,
                    request: LlmRequest {
                        model: "fake".into(),
                        prompt: "two".into(),
                    },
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
