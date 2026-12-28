//! Reading committed records: plain `SELECT`s, nothing locked.
//!
//! Every read of a stored sequence of records is paged: one autocommit
//! statement per page of at most [`POLL_BATCH`] rows, the next page
//! starting after the last row of the one before (keyset pagination). No
//! statement grows with the length of a partition, so none runs into the
//! transaction timeout every pooled connection has (the liveness timeout),
//! however long the history a replay reads. A chunk of the journal
//! ([`JournalRead::read_chunk`]) is one such page, of the size its caller
//! asks for.

use std::ops::Range;
use std::sync::Arc;

use sqlx::Row;
use sqlx::postgres::PgRow;
use truso_core::Envelope;
use truso_storage::{
    BoxFuture, CommandRecord, DeadReason, DeadRecord, JournalChunk, JournalRead, OutputMessage,
    Page, StorageError, bad_cursor, check_agent_id, check_agent_type, check_page_bound,
    commands_store, cursor_position, dead_cursor, headers, parse_dead_cursor, partition_for,
};

use crate::error::{corrupt, reach_error, sql};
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
            let Some(range) = journal_range(&self.db, agent_type, partition, from_offset).await?
            else {
                return Ok(Vec::new());
            };
            read_range(
                &self.db,
                &self.db.stmts.select_journal,
                agent_type,
                partition,
                range,
                usize::MAX,
                |row| {
                    let record = journal_from_row(agent_type, partition, row)?;
                    Ok((record.0, record))
                },
            )
            .await
        })
    }

    /// One page of the statement [`JournalRead::read_partition`] pages with,
    /// of at most `max` rows. Fails, and reads a partition that is not set
    /// up as empty, as that does.
    fn read_chunk<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
        from_offset: i64,
        max: usize,
    ) -> BoxFuture<'a, Result<JournalChunk, StorageError>> {
        Box::pin(async move {
            if max == 0 {
                return Err(StorageError::Config(
                    "a journal chunk of at most 0 records".into(),
                ));
            }
            let Some(range) = journal_range(&self.db, agent_type, partition, from_offset).await?
            else {
                return Ok(JournalChunk {
                    records: Vec::new(),
                    next: None,
                });
            };
            let end = range.end;
            let rows = read_page(
                &self.db,
                &self.db.stmts.select_journal,
                agent_type,
                partition,
                range,
                i64::try_from(max).unwrap_or(i64::MAX),
            )
            .await?;
            let records = rows
                .iter()
                .map(|row| journal_from_row(agent_type, partition, row))
                .collect::<Result<Vec<_>, _>>()?;
            let next = records
                .last()
                .map(|(offset, _)| offset + 1)
                .filter(|next| records.len() == max && *next < end);
            Ok(JournalChunk { records, next })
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
                usize::MAX,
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
                    usize::MAX,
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
                usize::MAX,
                |row| {
                    let m = output_from_row(row)?;
                    Ok((m.offset, m))
                },
            )
            .await
        })
    }

    /// Reads by the index on agent and sequence, from the cursor's seq and
    /// offset, on the agent's partition; `max_scan` does not bind, as no
    /// other agent's row is read.
    fn read_agent_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        agent_id: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
        max_scan: usize,
    ) -> BoxFuture<'a, Result<Page<OutputMessage>, StorageError>> {
        Box::pin(async move {
            check_page_bound("limit", limit)?;
            check_page_bound("max_scan", max_scan)?;
            check_agent_type(agent_type)?;
            check_agent_id(agent_id)?;
            // Below every stored output's seq and offset.
            let mut last = match cursor {
                None => (-1, -1),
                Some(cursor) => parse_output_cursor(cursor)?,
            };
            let stmts = &self.db.stmts;
            let partitions = partition_count(&self.db.pool, stmts, agent_type).await?;
            let partition = partition_for(agent_id, partitions);
            let mut items = Vec::new();
            while items.len() < limit {
                let page = POLL_BATCH.min(limit - items.len());
                let rows = sqlx::query(stmts.select_agent_outputs.sql())
                    .bind(agent_type)
                    .bind(partition)
                    .bind(agent_id)
                    .bind(last.0)
                    .bind(last.1)
                    .bind(i64::try_from(page).unwrap_or(PAGE))
                    .fetch_all(&self.db.pool)
                    .await
                    .map_err(reach_error)?;
                for row in &rows {
                    let m = output_from_row(row)?;
                    last = (row.try_get(3).map_err(sql)?, m.offset);
                    items.push(m);
                }
                if rows.len() < page {
                    break;
                }
            }
            Ok(Page {
                more: items.len() == limit,
                next: output_cursor(last),
                items,
            })
        })
    }

    /// Reads each partition from the cursor's dead offset, in statements of
    /// at most [`POLL_BATCH`] rows, until the page is full.
    fn read_dead_page<'a>(
        &'a self,
        agent_type: &'a str,
        cursor: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<Page<DeadRecord>, StorageError>> {
        Box::pin(async move {
            check_page_bound("limit", limit)?;
            check_agent_type(agent_type)?;
            let stmts = &self.db.stmts;
            let partitions = partition_count(&self.db.pool, stmts, agent_type).await?;
            let mut positions = parse_dead_cursor(cursor, partitions)?;
            let source = commands_store(agent_type);
            let mut items = Vec::new();
            for (partition, position) in (0..partitions).zip(&mut positions) {
                if items.len() == limit {
                    break;
                }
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
                    *position..end,
                    limit - items.len(),
                    |row| {
                        let offset: i64 = row.try_get(8).map_err(sql)?;
                        Ok((offset, (offset, dead_from_row(&source, row)?)))
                    },
                )
                .await?;
                for (offset, record) in records {
                    *position = offset + 1;
                    items.push(record);
                }
            }
            Ok(Page {
                more: items.len() == limit,
                next: dead_cursor(&positions),
                items,
            })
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
pub(crate) async fn next_of(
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
        .map_err(reach_error)?;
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
        .map_err(reach_error)?
    else {
        return Ok(None);
    };
    let end: i64 = row.try_get(0).map_err(sql)?;
    let start: Option<i64> = row.try_get(1).map_err(sql)?;
    Ok(Some((start.unwrap_or(end), end)))
}

/// The offsets a journal read from `from_offset` covers, up to the
/// partition's end now; `None` if the partition is not set up. Fails with
/// [`StorageError::Config`] if `from_offset` is below the first offset still
/// stored.
async fn journal_range(
    db: &Db,
    agent_type: &str,
    partition: i32,
    from_offset: i64,
) -> Result<Option<Range<i64>>, StorageError> {
    if from_offset < 0 {
        return Err(StorageError::Config(format!(
            "journal {agent_type}/{partition}: offset {from_offset} is below the first, 0"
        )));
    }
    let Some((start, end)) = bounds(db, agent_type, partition).await? else {
        return Ok(None);
    };
    if from_offset < start {
        return Err(StorageError::Config(format!(
            "journal {agent_type}/{partition}: offset {from_offset} is below the first \
             offset still stored, {start}"
        )));
    }
    Ok(Some(from_offset..end))
}

/// A row of `SELECT_JOURNAL` or `FOLLOW_JOURNALS`: a journal record with its offset.
pub(crate) fn journal_from_row(
    agent_type: &str,
    partition: i32,
    row: &PgRow,
) -> Result<(i64, Envelope), StorageError> {
    let offset: i64 = row.try_get(0).map_err(sql)?;
    let bytes: &[u8] = row.try_get(1).map_err(sql)?;
    let env = Envelope::decode_from(bytes)
        .map_err(|e| corrupt(format!("journal {agent_type}/{partition}/{offset}: {e}")))?;
    Ok((offset, env))
}

/// At most the first `limit` rows of one partition with offsets in `range`,
/// in offset order, read by one statement `stmt` (parameters as for
/// [`read_range`]).
async fn read_page(
    db: &Db,
    stmt: &Stmt,
    agent_type: &str,
    partition: i32,
    range: Range<i64>,
    limit: i64,
) -> Result<Vec<PgRow>, StorageError> {
    sqlx::query(stmt.sql())
        .bind(agent_type)
        .bind(partition)
        .bind(range.start)
        .bind(range.end)
        .bind(limit)
        .fetch_all(&db.pool)
        .await
        .map_err(reach_error)
}

/// The first `limit` records of one partition with offsets in `range`, in
/// offset order, read by `stmt` (`$1` agent type, `$2` partition, `$3`..`$4`
/// the offsets, `$5` the most rows) in pages of at most [`POLL_BATCH`] rows,
/// one statement per page. `decode` returns a row's offset and its record.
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
    range: Range<i64>,
    limit: usize,
    decode: impl Fn(&PgRow) -> Result<(i64, T), StorageError>,
) -> Result<Vec<T>, StorageError> {
    let mut records = Vec::new();
    let mut next = range.start;
    while next < range.end && records.len() < limit {
        let page = POLL_BATCH.min(limit - records.len());
        let rows = read_page(
            db,
            stmt,
            agent_type,
            partition,
            next..range.end,
            i64::try_from(page).unwrap_or(PAGE),
        )
        .await?;
        for row in &rows {
            let (offset, record) = decode(row)?;
            next = offset + 1;
            records.push(record);
        }
        if rows.len() < page {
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

/// A row of `SELECT_OUTPUTS`, `SELECT_OUTPUTS_AFTER` or `FOLLOW_OUTPUTS`.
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

/// The cursor of an agent's outputs: the seq and offset of the last one
/// returned.
fn output_cursor((seq, offset): (i64, i64)) -> String {
    if offset < 0 {
        // Nothing returned yet: below every output.
        return "s-".into();
    }
    format!("s{seq},{offset}")
}

/// The seq and offset of an [`output_cursor`].
fn parse_output_cursor(cursor: &str) -> Result<(i64, i64), StorageError> {
    let position = cursor.strip_prefix('s').ok_or_else(bad_cursor)?;
    if position == "-" {
        return Ok((-1, -1));
    }
    let (seq, offset) = position.split_once(',').ok_or_else(bad_cursor)?;
    Ok((cursor_position(seq)?, cursor_position(offset)?))
}
