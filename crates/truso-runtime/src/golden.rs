//! The test kit's entry to the production snapshot code, for golden
//! fixtures: builds the snapshot record of a cell and opens one, with the
//! functions recovery and the runner call. Plain records only: no key, no
//! blob store.

use truso_core::{Agent, AgentCell, AgentId, NotMigrated};
use truso_storage::{SNAPSHOT_FORMAT, SnapshotRecord};

use crate::RuntimeError;
use crate::snapshots::{self, OLDEST_SNAPSHOT_FORMAT};

/// The partition named in errors of this module: a golden snapshot belongs
/// to no partition.
const NO_PARTITION: i32 = -1;

/// The unsealed, inline snapshot record of `cell`, the cell of agent
/// `agent_id`, as the runtime writes it ([`Agent::SCHEMA_VERSION`], the
/// current snapshot format; the erased marker if the cell is erased).
///
/// Fails with [`RuntimeError::Snapshot`] if the cell does not encode; the
/// error holds no state. Its agent type is `A::TYPE` and its partition
/// `-1`, a placeholder: a golden snapshot belongs to no partition.
pub fn snapshot_record<A: Agent>(
    agent_id: &AgentId,
    cell: &AgentCell<A>,
) -> Result<SnapshotRecord, RuntimeError> {
    snapshots::build(A::TYPE, NO_PARTITION, agent_id, cell, None)
}

/// Opens `record`, a plain inline snapshot of agent `agent_id`, as recovery
/// does: an erased marker gives an erased cell at its `next_seq`; otherwise
/// the cell is decoded at the record's schema version, its state migrated
/// ([`Agent::migrate_state`]) if that version is older than the node's.
/// The inner `Err` says why the state was not migrated.
///
/// A record with a schema version or format newer than the node's is
/// [`RuntimeError::SnapshotVersion`], as recovery refuses it. Formats 1
/// to 5 are read (a format 1 payload opens with an empty conversation); a
/// format older than any the node reads is [`RuntimeError::Snapshot`]
/// (recovery ignores the partition's snapshots then). A sealed
/// record, one naming a key or one whose payload is in the blob store is
/// [`RuntimeError::Snapshot`], as is a payload that does not decode or does
/// not match the record's `next_seq`. Errors name `A::TYPE` and partition
/// `-1`, a placeholder, and hold no payload.
pub fn restore<A: Agent>(
    agent_id: &AgentId,
    record: SnapshotRecord,
) -> Result<Result<AgentCell<A>, NotMigrated>, RuntimeError> {
    if record.schema_version > A::SCHEMA_VERSION || record.format > SNAPSHOT_FORMAT {
        return Err(RuntimeError::SnapshotVersion {
            agent_type: A::TYPE.to_owned(),
            partition: NO_PARTITION,
            agent: agent_id.to_string(),
            found_schema: record.schema_version,
            found_format: record.format,
            node_schema: A::SCHEMA_VERSION,
            node_format: SNAPSHOT_FORMAT,
        });
    }
    if record.format < OLDEST_SNAPSHOT_FORMAT {
        return Err(RuntimeError::Snapshot {
            agent_type: A::TYPE.to_owned(),
            partition: NO_PARTITION,
            agent: agent_id.to_string(),
            reason: format!(
                "snapshot format {} is older than any this node reads",
                record.format
            ),
        });
    }
    if record.erased {
        return Ok(Ok(snapshots::erased_cell(record.next_seq)));
    }
    if record.key_id.is_some() || record.encryption.is_some() || record.blob.is_some() {
        return Err(RuntimeError::Snapshot {
            agent_type: A::TYPE.to_owned(),
            partition: NO_PARTITION,
            agent: agent_id.to_string(),
            reason: "a golden snapshot must be unsealed and inline".to_owned(),
        });
    }
    snapshots::decode::<A>(
        A::TYPE,
        NO_PARTITION,
        agent_id,
        record.next_seq,
        record.schema_version,
        &record.payload,
    )
}

#[cfg(test)]
mod tests {
    use truso_storage::{SnapshotBlob, SnapshotSeal};

    use super::*;
    use crate::test_support::{V1, V1State, V2, V2NoMigration};

    fn v1_cell(value: i64) -> AgentCell<V1> {
        AgentCell {
            state: V1State { value },
            next_seq: 4,
            ..AgentCell::default()
        }
    }

    fn refused(record: SnapshotRecord) -> String {
        match restore::<V1>(&AgentId::from("a"), record) {
            Err(RuntimeError::Snapshot { reason, .. }) => reason,
            Err(other) => panic!("expected a snapshot error, got {other}"),
            Ok(_) => panic!("a sealed or offloaded record was restored"),
        }
    }

    #[test]
    fn restore_refuses_sealed_and_offloaded_records() {
        let id = AgentId::from("a");
        let plain = snapshot_record(&id, &v1_cell(5)).unwrap();

        let mut sealed = plain.clone();
        sealed.encryption = Some(SnapshotSeal {
            algorithm: truso_crypt::ALGORITHM.to_owned(),
            nonce: vec![0; 12],
        });
        let mut keyed = plain.clone();
        keyed.key_id = Some("k1".to_owned());
        let mut offloaded = plain.clone();
        offloaded.payload = Vec::new();
        offloaded.blob = Some(SnapshotBlob {
            hash: vec![0; 32],
            size: 9,
            media_type: "application/json".to_owned(),
        });
        for record in [sealed, keyed, offloaded] {
            assert_eq!(
                refused(record),
                "a golden snapshot must be unsealed and inline"
            );
        }

        let mut newer = plain;
        newer.schema_version = 2;
        assert!(matches!(
            restore::<V1>(&id, newer),
            Err(RuntimeError::SnapshotVersion {
                found_schema: 2,
                node_schema: 1,
                ..
            })
        ));
    }

    #[test]
    fn restore_reads_formats_1_to_5_and_refuses_0() {
        let id = AgentId::from("a");
        let plain = snapshot_record(&id, &v1_cell(5)).unwrap();
        for format in [1, 2, 3, 4, 5] {
            let record = SnapshotRecord {
                format,
                ..plain.clone()
            };
            let cell = restore::<V1>(&id, record).unwrap().unwrap();
            assert_eq!((cell.state, cell.next_seq), (V1State { value: 5 }, 4));
        }
        let record = SnapshotRecord {
            format: 0,
            ..plain.clone()
        };
        assert_eq!(
            refused(record),
            "snapshot format 0 is older than any this node reads"
        );
        let record = SnapshotRecord { format: 6, ..plain };
        assert!(matches!(
            restore::<V1>(&id, record),
            Err(RuntimeError::SnapshotVersion {
                found_format: 6,
                node_format: 5,
                ..
            })
        ));
    }

    #[test]
    fn snapshot_record_then_restore_round_trips() {
        let id = AgentId::from("a");
        let record = snapshot_record(&id, &v1_cell(5)).unwrap();
        assert_eq!(
            (record.schema_version, record.format, record.next_seq),
            (1, SNAPSHOT_FORMAT, 4)
        );
        assert!(record.key_id.is_none() && record.encryption.is_none() && record.blob.is_none());

        let same = restore::<V1>(&id, record.clone()).unwrap().unwrap();
        assert_eq!((same.state, same.next_seq), (V1State { value: 5 }, 4));

        let migrated = restore::<V2>(&id, record.clone()).unwrap().unwrap();
        assert_eq!((migrated.state.total, migrated.next_seq), (5, 4));
        assert_eq!(
            restore::<V2NoMigration>(&id, record).unwrap().err(),
            Some(NotMigrated::NoMigration)
        );

        let erased = AgentCell::<V1> {
            erased: true,
            ..v1_cell(0)
        };
        let marker = snapshot_record(&id, &erased).unwrap();
        assert!(marker.erased && marker.payload.is_empty());
        let restored = restore::<V1>(&id, marker).unwrap().unwrap();
        assert!(restored.erased);
        assert_eq!(restored.next_seq, 4);
    }
}
