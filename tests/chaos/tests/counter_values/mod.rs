//! The final values of counter agents, read from their committed outputs;
//! shared by the chaos test files that run the counter agent.

use std::collections::BTreeMap;

use counter::Output;
use truso_journal::OutputMessage;

/// Each counter agent's last value (the output with the highest seq).
pub fn last_values(outs: &[OutputMessage]) -> BTreeMap<String, i64> {
    let mut last: BTreeMap<String, (u64, i64)> = BTreeMap::new();
    for o in outs {
        let value = serde_json::from_slice::<Output>(&o.payload).unwrap().value;
        let e = last.entry(o.agent_id.clone()).or_insert((0, 0));
        if o.seq > e.0 {
            *e = (o.seq, value);
        }
    }
    last.into_iter().map(|(a, (_, v))| (a, v)).collect()
}
