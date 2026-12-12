//! Times one write-through batch of 16 agent cells in each state store: the
//! write a node makes to its partition's store after a committed transaction
//! of 16 counter commands for 16 different agents.
//!
//! The batch has the layout of the runtime's store (`crates/truso-runtime/src/store.rs`):
//! 16 cells, 3 index entries per cell (a counter step journals three
//! records) and the applied offset and last applied record. Run with
//! `cargo bench -p truso-bench --bench store`, adding `--features rocksdb`
//! for RocksDB.

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use truso_state::{StateStore, StoreKind, WriteOp};

/// Cells per batch.
const CELLS: u64 = 16;
/// Journal records per counter step: input received, event, output emitted.
const RECORDS_PER_STEP: u64 = 3;

fn put(key: String, value: Vec<u8>) -> WriteOp {
    WriteOp::Put {
        key: key.into_bytes(),
        value,
    }
}

/// The write after the `n`-th transaction: agents `agent-0..16` each take
/// one step, whose records are at journal offsets after the previous batch's.
fn batch(n: u64) -> Vec<WriteOp> {
    let mut ops = Vec::with_capacity((CELLS * (RECORDS_PER_STEP + 1) + 2) as usize);
    let first_offset = n * (CELLS * RECORDS_PER_STEP + 1);
    for agent in 0..CELLS {
        let cell = format!(
            r#"{{"state":{{"value":{n}}},"next_seq":{},"pending_calls":{{}}}}"#,
            (n + 1) * RECORDS_PER_STEP + 1
        );
        ops.push(put(format!("c/agent-{agent}"), cell.into_bytes()));
    }
    for agent in 0..CELLS {
        for r in 0..RECORDS_PER_STEP {
            let seq = n * RECORDS_PER_STEP + r + 1;
            let offset = first_offset + agent * RECORDS_PER_STEP + r;
            ops.push(put(
                format!("i/agent-{agent}/{seq:020}"),
                (offset as i64).to_be_bytes().to_vec(),
            ));
        }
    }
    let last = first_offset + CELLS * RECORDS_PER_STEP - 1;
    ops.push(put(
        "m/applied".into(),
        (last as i64 + 1).to_be_bytes().to_vec(),
    ));
    let last_json = format!(
        r#"{{"offset":{last},"agent_id":"agent-15","seq":{}}}"#,
        (n + 1) * 3
    );
    ops.push(put("m/last".into(), last_json.into_bytes()));
    ops
}

fn write_through(c: &mut Criterion) {
    let mut group = c.benchmark_group("write_16_cells");
    let kinds = StoreKind::available();
    for name in kinds {
        let kind: StoreKind = name.parse().expect("available store kind");
        let dir = tempfile::tempdir().expect("temporary directory");
        let mut store: Box<dyn StateStore> =
            truso_state::open(kind, Some(dir.path())).expect("open store");
        let mut n = 0;
        group.bench_function(name, |b| {
            // Building the batch is setup, not timed.
            b.iter_batched(
                || {
                    n += 1;
                    batch(n)
                },
                |ops| store.write(ops).expect("write batch"),
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, write_through);
criterion_main!(benches);
