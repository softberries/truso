//! Reading committed records: plain `SELECT`s, nothing locked.
//!
//! Every read of a stored sequence of records is paged: one autocommit
//! statement per page of at most [`POLL_BATCH`] rows, the next page
//! starting after the last row of the one before (keyset pagination). No
//! statement grows with the length of a partition, so none runs into the
//! transaction timeout every pooled connection has (the liveness timeout),
//! however long the history a replay reads.

use std::sync::Arc;

use sqlx::Row;
use sqlx::postgres::PgRow;
use truso_core::Envelope;
use truso_storage::{
    BoxFuture, CommandRecord, DeadReason, DeadRecord, JournalRead, OutputMessage, StorageError,
    commands_store, headers,
};

use crate::error::{corrupt, sql};
use crate::schema::{Stmt, partition_count};
use crate::{Db, POLL_BATCH};

/// [`POLL_BATCH`], the most rows one read statement returns, as bound.
const PAGE: i64 = POLL_BATCH as i64;

/// Reads every agent type's records.
pub(crate) struct PgReader {
    pub(crate) db: Arc<Db>,
}

impl JournalRead for PgReader {
    /// Fails with [`StorageError::Config`] if `from_offset` is below the
    /// journal's start as [`JournalRead::offsets`] gives it: negative, or
    /// below the first row still stored after rows were deleted out of band
    /// (with no row left, the start is the end). A journal never truncated
    /// starts at 0. A partition that is not set up reads as empty.
    fn read_partition<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
    ) -> BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
        Box::pin(async move {
            if from_offset < 0 {
                return Err(StorageError::Config(format!(
                    "journal {agent_type}/{partition}: offset {from_offset} is below the first, 0"
                )));
            }
            let stmts = &self.db.stmts;
            let Some((start, end)) = bounds(&self.db, agent_type, partition).await? else {
                return Ok(Vec::new());
            };
            if from_offset < start {
                return Err(StorageError::Config(format!(
                    "journal {agent_type}/{partition}: offset {from_offset} is below the first \
                     offset still stored, {start}"
                )));
            }
            read_range(
                &self.db,
                &stmts.select_journal,
                agent_type,
                partition,
                from_offset..end,
                |row| {
                    let offset: i64 = row.try_get(0).map_err(sql)?;
                    let bytes: &[u8] = row.try_get(1).map_err(sql)?;
                    let env = Envelope::decode_from(bytes).map_err(|e| {
                        corrupt(format!("journal {agent_type}/{partition}/{offset}: {e}"))
                    })?;
                    Ok((offset, (offset, env)))
                },
            )
            .await
        })
    }

    /// The lowest offset of the partition's journal rows still stored, and
    /// `journal_next` of its writer row; `(journal_next, journal_next)` if
    /// no row is stored. The backend never deletes journal rows, so the
    /// start is above 0 only after rows were deleted out of band: recovery
    /// that needs them then fails instead of reading past the gap.
    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>> {
        Box::pin(async move {
            bounds(&self.db, agent_type, partition)
                .await?
                .ok_or_else(|| {
                    StorageError::Config(format!(
                        "agent type {agent_type} has no partition {partition}: not set up"
                    ))
                })
        })
    }

    fn read_commands<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>> {
        Box::pin(async move {
            let stmts = &self.db.stmts;
            let Some(end) =
                next_of(&self.db, &stmts.select_commands_next, agent_type, partition).await?
            else {
                return Ok(Vec::new());
            };
            read_range(
                &self.db,
                &stmts.select_commands,
                agent_type,
                partition,
                0..end,
                |row| {
                    Ok((
                        row.try_get(0).map_err(sql)?,
                        command_from_row(partition, row)?,
                    ))
                },
            )
            .await
        })
    }

    /// Rebuilds the [`headers::DEAD_REASON`], [`headers::DEAD_SOURCE`] and,
    /// if truncated, [`headers::DEAD_TRUNCATED`] headers after the stored
    /// ones, as the Kafka backend writes them. Each partition is read up to
    /// its `dead_next` as read before its first page, so dead letters
    /// committed meanwhile do not prolong the read.
    fn read_dead<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
        Box::pin(async move {
            let stmts = &self.db.stmts;
            let partitions = partition_count(&self.db.pool, stmts, agent_type).await?;
            let source = commands_store(agent_type);
            let mut dead = Vec::new();
            for partition in 0..partitions {
                let Some(end) =
                    next_of(&self.db, &stmts.select_dead_next, agent_type, partition).await?
                else {
                    continue;
                };
                let records = read_range(
                    &self.db,
                    &stmts.select_dead,
                    agent_type,
                    partition,
                    0..end,
                    |row| Ok((row.try_get(8).map_err(sql)?, dead_from_row(&source, row)?)),
                )
                .await?;
                dead.extend(records);
            }
            Ok(dead)
        })
    }

    fn read_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(async move {
            let stmts = &self.db.stmts;
            let Some(end) =
                next_of(&self.db, &stmts.select_outputs_next, agent_type, partition).await?
            else {
                return Ok(Vec::new());
            };
            read_range(
                &self.db,
                &stmts.select_outputs,
                agent_type,
                partition,
                0..end,
                |row| {
                    let m = output_from_row(row)?;
                    Ok((m.offset, m))
                },
            )
            .await
        })
    }

    /// `partitions.committed` of each partition.
    fn committed_offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partitions: i32,
    ) -> BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_committed.sql())
                .bind(agent_type)
                .bind(partitions)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            let mut committed = vec![None; usize::try_from(partitions).unwrap_or(0)];
            for row in &rows {
                let partition: i32 = row.try_get(0).map_err(sql)?;
                let slot = usize::try_from(partition)
                    .ok()
                    .and_then(|p| committed.get_mut(p))
                    .ok_or_else(|| corrupt(format!("partition {partition}")))?;
                *slot = row.try_get(1).map_err(sql)?;
            }
            Ok(committed)
        })
    }
}

/// The single `bigint` that `stmt` (`$1` agent type, `$2` partition)
/// returns for one partition: the offset its next record will get. `None`
/// if the partition is not set up.
async fn next_of(
    db: &Db,
    stmt: &Stmt,
    agent_type: &str,
    partition: i32,
) -> Result<Option<i64>, StorageError> {
    let row = sqlx::query(stmt.sql())
        .bind(agent_type)
        .bind(partition)
        .fetch_optional(&db.pool)
        .await
        .map_err(sql)?;
    row.map(|row| row.try_get(0).map_err(sql)).transpose()
}

/// The (start, end) offsets of a journal partition, as
/// [`JournalRead::offsets`] gives them, read in one statement; `None` if
/// the partition is not set up.
async fn bounds(
    db: &Db,
    agent_type: &str,
    partition: i32,
) -> Result<Option<(i64, i64)>, StorageError> {
    let Some(row) = sqlx::query(db.stmts.select_journal_bounds.sql())
        .bind(agent_type)
        .bind(partition)
        .fetch_optional(&db.pool)
        .await
        .map_err(sql)?
    else {
        return Ok(None);
    };
    let end: i64 = row.try_get(0).map_err(sql)?;
    let start: Option<i64> = row.try_get(1).map_err(sql)?;
    Ok(Some((start.unwrap_or(end), end)))
}

/// The records of one partition with offsets in `range`, in offset order,
/// read by `stmt` (`$1` agent type, `$2` partition, `$3`..`$4` the offsets,
/// `$5` the most rows) in pages of at most [`POLL_BATCH`] rows, one
/// statement per page. `decode` returns a row's offset and its record.
///
/// Every record below a counter read beforehand (`range.end`) was
/// committed by the statement that moved the counter past it, so each page
/// sees all of its range that exists, and the pages together the whole
/// range, read at whatever moment each page runs.
async fn read_range<T>(
    db: &Db,
    stmt: &Stmt,
    agent_type: &str,
    partition: i32,
    range: std::ops::Range<i64>,
    decode: impl Fn(&PgRow) -> Result<(i64, T), StorageError>,
) -> Result<Vec<T>, StorageError> {
    let mut records = Vec::new();
    let mut next = range.start;
    while next < range.end {
        let rows = sqlx::query(stmt.sql())
            .bind(agent_type)
            .bind(partition)
            .bind(next)
            .bind(range.end)
            .bind(PAGE)
            .fetch_all(&db.pool)
            .await
            .map_err(sql)?;
        for row in &rows {
            let (offset, record) = decode(row)?;
            next = offset + 1;
            records.push(record);
        }
        if rows.len() < POLL_BATCH {
            break;
        }
    }
    Ok(records)
}

/// Headers stored as two parallel arrays, zipped back in order.
fn headers_from_row(
    row: &PgRow,
    names: usize,
    values: usize,
) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
    let names: Vec<String> = row.try_get(names).map_err(sql)?;
    let values: Vec<Vec<u8>> = row.try_get(values).map_err(sql)?;
    if names.len() != values.len() {
        return Err(corrupt(format!(
            "{} header names and {} values",
            names.len(),
            values.len()
        )));
    }
    Ok(names.into_iter().zip(values).collect())
}

/// A row of `SELECT_COMMANDS` as a command, or, if the runtime cannot decode
/// it (no key, or a key or `truso-*` header that is not UTF-8), as a dead
/// record with the reason. As the Kafka backend decodes a record, except
/// that a key holding U+0000 is dead too ([`DeadReason::BadKey`]): the
/// journal's and outputs' `agent_id` columns are `text`, which cannot
/// store it, so its step could never commit.
pub(crate) fn command_from_row(
    partition: i32,
    row: &PgRow,
) -> Result<Result<CommandRecord, DeadRecord>, StorageError> {
    let offset: i64 = row.try_get(0).map_err(sql)?;
    let key: Option<Vec<u8>> = row.try_get(1).map_err(sql)?;
    let payload: Vec<u8> = row.try_get(2).map_err(sql)?;
    let headers = headers_from_row(row, 3, 4)?;
    let timestamp_ms: i64 = row.try_get(5).map_err(sql)?;
    let dead = |key: Option<Vec<u8>>, payload, headers, reason| DeadRecord {
        partition,
        offset,
        key,
        payload,
        headers,
        reason,
        truncated: None,
    };
    let Some(key) = key else {
        return Ok(Err(dead(None, payload, headers, DeadReason::NoKey)));
    };
    let agent_id = match String::from_utf8(key) {
        // PostgreSQL `text` cannot hold U+0000: an agent id holding it
        // could never be journaled, so it is dead-lettered here instead of
        // failing every commit of its partition.
        Ok(id) if id.contains('\0') => {
            return Ok(Err(dead(
                Some(id.into_bytes()),
                payload,
                headers,
                DeadReason::BadKey,
            )));
        }
        Ok(id) => id,
        Err(e) => {
            return Ok(Err(dead(
                Some(e.into_bytes()),
                payload,
                headers,
                DeadReason::BadKey,
            )));
        }
    };
    let header = |name: &str| -> Result<Option<String>, ()> {
        headers
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| String::from_utf8(v.clone()).map_err(|_| ()))
            .transpose()
    };
    let decoded = (|| {
        Ok::<_, ()>((
            header(headers::KIND)?,
            header(headers::CODEC)?,
            header(headers::CALL_ID)?,
            header(headers::COMMAND_ID)?,
            header(headers::REASON)?,
        ))
    })();
    let Ok((kind, codec, call_id, command_id, reason)) = decoded else {
        return Ok(Err(dead(
            Some(agent_id.into_bytes()),
            payload,
            headers,
            DeadReason::BadHeader,
        )));
    };
    Ok(Ok(CommandRecord {
        agent_id,
        payload,
        kind: kind.unwrap_or_else(|| headers::KIND_COMMAND.into()),
        codec: codec.unwrap_or_else(|| "json".into()),
        call_id,
        command_id,
        reason,
        partition,
        offset,
        timestamp_ms,
        headers,
    }))
}

/// A row of `SELECT_DEAD`, its `truso-dead-*` headers rebuilt.
fn dead_from_row(source: &str, row: &PgRow) -> Result<DeadRecord, StorageError> {
    let partition: i32 = row.try_get(0).map_err(sql)?;
    let offset: i64 = row.try_get(1).map_err(sql)?;
    let key: Option<Vec<u8>> = row.try_get(2).map_err(sql)?;
    let payload: Vec<u8> = row.try_get(3).map_err(sql)?;
    let mut headers = headers_from_row(row, 4, 5)?;
    let reason_name: String = row.try_get(6).map_err(sql)?;
    let truncated: Option<i64> = row.try_get(7).map_err(sql)?;
    let reason = DeadReason::parse(&reason_name)
        .ok_or_else(|| corrupt(format!("dead reason {reason_name:?}")))?;
    let truncated = truncated
        .map(|n| usize::try_from(n).map_err(|_| corrupt(format!("truncated length {n}"))))
        .transpose()?;
    headers.push((headers::DEAD_REASON.into(), reason.as_str().into()));
    headers.push((
        headers::DEAD_SOURCE.into(),
        format!("{source}:{partition}:{offset}").into_bytes(),
    ));
    if let Some(len) = truncated {
        headers.push((headers::DEAD_TRUNCATED.into(), len.to_string().into_bytes()));
    }
    Ok(DeadRecord {
        partition,
        offset,
        key,
        payload,
        headers,
        reason,
        truncated,
    })
}

/// A row of `SELECT_OUTPUTS` or `SELECT_OUTPUTS_AFTER`.
pub(crate) fn output_from_row(row: &PgRow) -> Result<OutputMessage, StorageError> {
    let seq: i64 = row.try_get(3).map_err(sql)?;
    Ok(OutputMessage {
        partition: row.try_get(0).map_err(sql)?,
        offset: row.try_get(1).map_err(sql)?,
        agent_id: row.try_get(2).map_err(sql)?,
        seq: u64::try_from(seq).map_err(|_| corrupt(format!("output seq {seq}")))?,
        codec: row.try_get(4).map_err(sql)?,
        payload: row.try_get(5).map_err(sql)?,
    })
}
