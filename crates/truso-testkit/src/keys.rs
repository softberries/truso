//! Changing an agent type's stored keys out of band, as an operator who
//! loses or restores a key does.

use std::collections::BTreeSet;
use std::time::Duration;

use truso_storage::{ConsumerEvent, PartitionWriter, Storage, StorageError};

/// Upper bound on the wait for the partition's assignment.
const ASSIGNMENT_WAIT: Duration = Duration::from_secs(60);

/// Joins the nodes of agent type `agent_type` (of `partitions` partitions)
/// on `storage` and waits until it is assigned `partition` (a Kafka
/// transaction commits the command position as a member of the group);
/// the commands it is handed are left unprocessed. Then opens the
/// partition's writer, which fences any other writer of it, applies `change` to it in one unit of work and commits
/// that at the partition's committed command position, read from `storage`
/// first: the position stays as it is. Call it while no node holds the
/// partition.
///
/// # Panics
///
/// If nothing is committed for the partition yet, the partition is not
/// assigned within a minute, or a storage call or `change` fails.
pub async fn change_keys(
    storage: &dyn Storage,
    agent_type: &str,
    partitions: i32,
    partition: i32,
    change: impl FnOnce(&dyn PartitionWriter) -> Result<(), StorageError>,
) {
    let positions = storage
        .reader()
        .committed_offsets(agent_type, partitions)
        .await
        .expect("read the committed command positions");
    let position = positions
        .get(usize::try_from(partition).expect("partition is not negative"))
        .copied()
        .flatten()
        .expect("a committed command position");
    let source = storage
        .commands(agent_type)
        .await
        .expect("open a command source");
    let mut assigned = BTreeSet::new();
    tokio::time::timeout(ASSIGNMENT_WAIT, async {
        while !assigned.contains(&partition) {
            match source.next().await.expect("read the command source") {
                ConsumerEvent::Assigned(ps) => assigned.extend(ps),
                ConsumerEvent::Revoked(ps) => ps.iter().for_each(|p| {
                    assigned.remove(p);
                }),
                ConsumerEvent::Command(_) | ConsumerEvent::Dead(_) => {}
            }
        }
    })
    .await
    .expect("the partition was not assigned");
    let writer = source
        .open_partition(partition)
        .await
        .expect("open the partition's writer");
    writer.begin().expect("begin a unit of work");
    change(writer.as_ref()).expect("change the keys");
    writer
        .commit(position)
        .await
        .expect("commit at the unchanged position");
    drop(writer);
    source.close().await;
}
