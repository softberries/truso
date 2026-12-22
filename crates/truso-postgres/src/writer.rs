//! The partition writer: a unit of work buffered in memory and written by
//! one statement at commit, conditional on the writer's epoch.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use sqlx::Row;
use truso_core::{Envelope, OutputRecord};
use truso_crypt::AgentKey;
use truso_storage::{
    BoxFuture, CommitInfo, DeadRecord, NewCommand, PartitionWriter, SnapshotRecord, StorageError,
    check_agent_id, check_agent_type, check_header_names,
};

use crate::Db;
use crate::error::{commit_error, corrupt, sql};
use crate::members::Membership;

/// Names of the headers an output record carries on Kafka (`truso-seq`,
/// `truso-codec`), counted against the size limit as Kafka counts them.
const OUTPUT_HEADER_NAMES: usize = "truso-seq".len() + "truso-codec".len();

/// The writer of one partition, opened with epoch `epoch`.
///
/// `begin` and the appends only change memory. `commit` is one statement
/// (`COMMIT` in [`crate::schema`]) that updates the writer row only if its
/// epoch is still this writer's, and inserts the records only if it did.
/// No row returned means a newer writer was opened: [`StorageError::Fenced`],
/// for this and every later call. Nothing runs in `abort`: nothing was
/// written. Commands to other agents, key writes and command blanking are
/// part of that statement, so they commit, or are fenced or fail, with the
/// records. So are snapshots and the watermark.
pub(crate) struct PgPartitionWriter {
    db: Arc<Db>,
    /// Keeps the source's membership alive while the writer is.
    member: Arc<Membership>,
    /// The membership's assignment of the partition this writer was
    /// opened in ([`Membership::assignment`]).
    assignment: Option<u64>,
    agent_type: String,
    partition: i32,
    epoch: i64,
    fenced: AtomicBool,
    unit: Mutex<Unit>,
}

/// The open unit of work.
#[derive(Default)]
struct Unit {
    journal_ids: Vec<String>,
    journal_envs: Vec<Vec<u8>>,
    output_ids: Vec<String>,
    output_seqs: Vec<i64>,
    output_codecs: Vec<String>,
    output_payloads: Vec<Vec<u8>>,
    dead_offsets: Vec<i64>,
    dead_keys: Vec<Option<Vec<u8>>>,
    dead_payloads: Vec<Vec<u8>>,
    dead_reasons: Vec<String>,
    dead_truncated: Vec<Option<i64>>,
    command_types: Vec<String>,
    command_partitions: Vec<i32>,
    command_keys: Vec<Vec<u8>>,
    command_payloads: Vec<Vec<u8>>,
    /// Index of each command's first header in `header_names`.
    command_header_start: Vec<i32>,
    /// Number of each command's headers.
    command_header_count: Vec<i32>,
    /// Index of each dead record's first header in `header_names`.
    dead_header_start: Vec<i32>,
    /// Number of each dead record's headers.
    dead_header_count: Vec<i32>,
    /// Headers of the dead records and commands, in the order appended.
    header_names: Vec<String>,
    header_values: Vec<Vec<u8>>,
    /// The last key operation of the unit on each agent: a key to store,
    /// or `None` to delete the agent's key.
    keys: BTreeMap<String, Option<AgentKey>>,
    /// Agents whose commands of the partition to blank.
    erase: BTreeSet<String>,
    /// The last encoded snapshot put for each agent.
    snapshots: BTreeMap<String, Vec<u8>>,
    /// The last watermark put, if any.
    watermark: Option<i64>,
}

impl Unit {
    /// Adds the headers of one record; returns the index of the first and
    /// their number.
    fn push_headers(&mut self, headers: &[(String, Vec<u8>)]) -> Result<(i32, i32), StorageError> {
        let too_many = |_| StorageError::Config("too many headers in one unit".into());
        let start = i32::try_from(self.header_names.len()).map_err(too_many)?;
        let count = i32::try_from(headers.len()).map_err(too_many)?;
        for (k, v) in headers {
            self.header_names.push(k.clone());
            self.header_values.push(v.clone());
        }
        Ok((start, count))
    }
}

impl PgPartitionWriter {
    /// The writer of `partition` of `agent_type` with epoch `epoch`.
    pub(crate) fn new(
        db: Arc<Db>,
        member: Arc<Membership>,
        agent_type: &str,
        partition: i32,
        epoch: i64,
    ) -> PgPartitionWriter {
        PgPartitionWriter {
            db,
            assignment: member.assignment(partition),
            member,
            agent_type: agent_type.to_owned(),
            partition,
            epoch,
            fenced: AtomicBool::new(false),
            unit: Mutex::new(Unit::default()),
        }
    }

    fn unit(&self) -> MutexGuard<'_, Unit> {
        // No critical section can leave the unit half-changed.
        self.unit
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// [`StorageError::Fenced`] once a commit found the writer fenced.
    fn check_fenced(&self) -> Result<(), StorageError> {
        if self.fenced.load(Ordering::Acquire) {
            Err(StorageError::Fenced)
        } else {
            Ok(())
        }
    }

    /// [`StorageError::RecordTooLarge`] if `bytes` is over the limit.
    fn check_size(&self, bytes: usize) -> Result<(), StorageError> {
        if bytes > self.db.max_record_bytes {
            Err(StorageError::RecordTooLarge)
        } else {
            Ok(())
        }
    }

    async fn commit_unit(&self, next_offset: i64) -> Result<CommitInfo, StorageError> {
        self.check_fenced()?;
        let u = std::mem::take(&mut *self.unit());
        let count = |n: usize| i64::try_from(n).unwrap_or(i64::MAX);
        let journal = count(u.journal_envs.len());
        let mut put_ids = Vec::new();
        let mut put_key_ids = Vec::new();
        let mut put_keys = Vec::new();
        let mut delete_ids = Vec::new();
        for (agent_id, key) in &u.keys {
            match key {
                Some(key) => {
                    put_ids.push(agent_id.as_str());
                    put_key_ids.push(key.id());
                    put_keys.push(key.expose());
                }
                None => delete_ids.push(agent_id.as_str()),
            }
        }
        let snapshot_ids: Vec<&str> = u.snapshots.keys().map(String::as_str).collect();
        let snapshot_records: Vec<&[u8]> = u.snapshots.values().map(Vec::as_slice).collect();
        let erase: Vec<&[u8]> = u.erase.iter().map(|a| a.as_bytes()).collect();
        let row = sqlx::query(self.db.stmts.commit.sql())
            .bind(&self.agent_type)
            .bind(self.partition)
            .bind(self.epoch)
            .bind(journal)
            .bind(count(u.output_payloads.len()))
            .bind(count(u.dead_payloads.len()))
            .bind(next_offset)
            .bind(u.journal_ids)
            .bind(u.journal_envs)
            .bind(u.output_ids)
            .bind(u.output_seqs)
            .bind(u.output_codecs)
            .bind(u.output_payloads)
            .bind(u.dead_offsets)
            .bind(u.dead_keys)
            .bind(u.dead_payloads)
            .bind(u.dead_reasons)
            .bind(u.dead_truncated)
            .bind(u.dead_header_start)
            .bind(u.dead_header_count)
            .bind(u.header_names)
            .bind(u.header_values)
            .bind(put_ids)
            .bind(put_key_ids)
            .bind(put_keys)
            .bind(delete_ids)
            .bind(erase)
            .bind(snapshot_ids)
            .bind(snapshot_records)
            .bind(u.watermark)
            .bind(u.command_types)
            .bind(u.command_partitions)
            .bind(u.command_keys)
            .bind(u.command_payloads)
            .bind(u.command_header_start)
            .bind(u.command_header_count)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(commit_error)?;
        let Some(row) = row else {
            if !self.fenced.swap(true, Ordering::AcqRel) {
                self.member.fenced(self.partition, self.assignment);
            }
            return Err(StorageError::Fenced);
        };
        let base: i64 = row.try_get(0).map_err(sql)?;
        Ok(CommitInfo {
            journal_offsets: (base..base + journal).collect(),
        })
    }
}

impl PartitionWriter for PgPartitionWriter {
    fn begin(&self) -> Result<(), StorageError> {
        self.check_fenced()?;
        *self.unit() = Unit::default();
        Ok(())
    }

    /// The record's size is its agent id (the key) and encoded envelope.
    fn append_journal(&self, env: &Envelope) -> Result<(), StorageError> {
        self.check_fenced()?;
        let bytes = env.encode_to_vec();
        self.check_size(env.agent_id.len() + bytes.len())?;
        let mut u = self.unit();
        u.journal_ids.push(env.agent_id.clone());
        u.journal_envs.push(bytes);
        Ok(())
    }

    /// The record's size is its agent id, payload, codec and seq, plus the
    /// names of the two headers Kafka carries them in.
    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError> {
        self.check_fenced()?;
        let seq = i64::try_from(out.seq)
            .map_err(|_| StorageError::Config(format!("output seq {} over i64", out.seq)))?;
        self.check_size(
            agent_id.len()
                + out.payload.len()
                + out.codec.len()
                + seq.to_string().len()
                + OUTPUT_HEADER_NAMES,
        )?;
        let mut u = self.unit();
        u.output_ids.push(agent_id.to_owned());
        u.output_seqs.push(seq);
        u.output_codecs.push(out.codec.clone());
        u.output_payloads.push(out.payload.clone());
        Ok(())
    }

    /// The record's size is its key, payload and headers as received.
    fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError> {
        self.check_fenced()?;
        if rec.partition != self.partition {
            return Err(StorageError::Config(format!(
                "dead record of commands partition {} given to the writer of partition {}",
                rec.partition, self.partition
            )));
        }
        let headers: usize = rec.headers.iter().map(|(k, v)| k.len() + v.len()).sum();
        self.check_size(rec.key.as_ref().map_or(0, Vec::len) + rec.payload.len() + headers)?;
        let truncated = rec
            .truncated
            .map(|n| i64::try_from(n).map_err(|_| corrupt(format!("truncated length {n}"))))
            .transpose()?;
        let mut u = self.unit();
        let (start, count) = u.push_headers(&rec.headers)?;
        u.dead_offsets.push(rec.offset);
        u.dead_keys.push(rec.key.clone());
        u.dead_payloads.push(rec.payload.clone());
        u.dead_reasons.push(rec.reason.as_str().to_owned());
        u.dead_truncated.push(truncated);
        u.dead_header_start.push(start);
        u.dead_header_count.push(count);
        Ok(())
    }

    /// One more row of the commit's statement; its size is its agent id,
    /// payload, header names and header values. If the agent type is not
    /// set up or has no such partition, the commit fails with
    /// [`StorageError::Abortable`] and stores nothing.
    fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError> {
        self.check_fenced()?;
        check_agent_type(agent_type)?;
        check_agent_id(&cmd.agent_id)?;
        check_header_names(cmd.headers.iter().map(|(k, _)| k.as_str()))?;
        let headers: usize = cmd.headers.iter().map(|(k, v)| k.len() + v.len()).sum();
        self.check_size(cmd.agent_id.len() + cmd.payload.len() + headers)?;
        let mut u = self.unit();
        let (start, count) = u.push_headers(&cmd.headers)?;
        u.command_types.push(agent_type.to_owned());
        u.command_partitions.push(partition);
        u.command_keys.push(cmd.agent_id.clone().into_bytes());
        u.command_payloads.push(cmd.payload.clone());
        u.command_header_start.push(start);
        u.command_header_count.push(count);
        Ok(())
    }

    /// Fails with [`StorageError::Config`] if `agent_id` holds U+0000,
    /// which the `keys` table's `text` column cannot store.
    fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError> {
        self.check_fenced()?;
        check_agent_id(agent_id)?;
        self.unit()
            .keys
            .insert(agent_id.to_owned(), Some(key.clone()));
        Ok(())
    }

    /// Fails with [`StorageError::Config`] if `agent_id` holds U+0000.
    fn delete_key(&self, agent_id: &str) -> Result<(), StorageError> {
        self.check_fenced()?;
        check_agent_id(agent_id)?;
        self.unit().keys.insert(agent_id.to_owned(), None);
        Ok(())
    }

    /// Fails with [`StorageError::Config`] if `agent_id` holds U+0000, and
    /// with [`StorageError::RecordTooLarge`] if the encoded record is over
    /// the size limit.
    fn put_snapshot(&self, agent_id: &str, record: &SnapshotRecord) -> Result<(), StorageError> {
        self.check_fenced()?;
        check_agent_id(agent_id)?;
        let bytes = record.encode();
        self.check_size(bytes.len())?;
        self.unit().snapshots.insert(agent_id.to_owned(), bytes);
        Ok(())
    }

    fn put_watermark(&self, offset: i64) -> Result<(), StorageError> {
        self.check_fenced()?;
        self.unit().watermark = Some(offset);
        Ok(())
    }

    /// Blanks the rows: `payload` empty, `header_names` and `header_values`
    /// empty arrays, offset, key and timestamp kept. A blanked row is read
    /// and delivered as a command with an empty payload and no headers.
    /// Rows stored after the commit's statement started are not blanked.
    /// Unlike [`PartitionWriter::put_key`], `agent_id` is not checked for
    /// U+0000: it is compared with the rows' `bytea` keys, which hold any
    /// byte, so it cannot make the statement fail.
    fn erase_commands(&self, agent_id: &str) -> Result<(), StorageError> {
        self.check_fenced()?;
        self.unit().erase.insert(agent_id.to_owned());
        Ok(())
    }

    fn commit(&self, next_offset: i64) -> BoxFuture<'_, Result<CommitInfo, StorageError>> {
        Box::pin(self.commit_unit(next_offset))
    }

    fn abort(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(async move {
            self.check_fenced()?;
            *self.unit() = Unit::default();
            Ok(())
        })
    }
}
