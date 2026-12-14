//! Reading committed records: plain `SELECT`s, nothing locked.

use std::sync::Arc;

use sqlx::Row;
use sqlx::postgres::PgRow;
use truso_core::Envelope;
use truso_storage::{
    BoxFuture, CommandRecord, DeadReason, DeadRecord, JournalRead, OutputMessage, StorageError,
    commands_store, headers,
};

use crate::Db;
use crate::error::{corrupt, sql};
use crate::schema::partition_count;

/// Reads every agent type's records.
pub(crate) struct PgReader {
    pub(crate) db: Arc<Db>,
}

impl JournalRead for PgReader {
    /// Fails with [`StorageError::Config`] if `from_offset` is negative: the
    /// first offset is 0, and nothing below it was ever stored.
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
            let rows = sqlx::query(self.db.stmts.select_journal.sql())
                .bind(agent_type)
                .bind(partition)
                .bind(from_offset)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            rows.iter()
                .map(|row| {
                    let offset: i64 = row.try_get(0).map_err(sql)?;
                    let bytes: &[u8] = row.try_get(1).map_err(sql)?;
                    let env = Envelope::decode_from(bytes).map_err(|e| {
                        corrupt(format!("journal {agent_type}/{partition}/{offset}: {e}"))
                    })?;
                    Ok((offset, env))
                })
                .collect()
        })
    }

    /// `(0, journal_next)` of the partition's writer row.
    fn offsets<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<(i64, i64), StorageError>> {
        Box::pin(async move {
            let row = sqlx::query(self.db.stmts.select_journal_next.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_optional(&self.db.pool)
                .await
                .map_err(sql)?
                .ok_or_else(|| {
                    StorageError::Config(format!(
                        "agent type {agent_type} has no partition {partition}: not set up"
                    ))
                })?;
            Ok((0, row.try_get(0).map_err(sql)?))
        })
    }

    fn read_commands<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_commands.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            rows.iter()
                .map(|row| command_from_row(partition, row))
                .collect()
        })
    }

    /// Rebuilds the [`headers::DEAD_REASON`], [`headers::DEAD_SOURCE`] and,
    /// if truncated, [`headers::DEAD_TRUNCATED`] headers after the stored
    /// ones, as the Kafka backend writes them.
    fn read_dead<'a>(
        &'a self,
        agent_type: &'a str,
    ) -> BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
        Box::pin(async move {
            partition_count(&self.db.pool, &self.db.stmts, agent_type).await?;
            let rows = sqlx::query(self.db.stmts.select_dead.sql())
                .bind(agent_type)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            let source = commands_store(agent_type);
            rows.iter().map(|row| dead_from_row(&source, row)).collect()
        })
    }

    fn read_outputs<'a>(
        &'a self,
        agent_type: &'a str,
        partition: i32,
    ) -> BoxFuture<'a, Result<Vec<OutputMessage>, StorageError>> {
        Box::pin(async move {
            let rows = sqlx::query(self.db.stmts.select_outputs.sql())
                .bind(agent_type)
                .bind(partition)
                .fetch_all(&self.db.pool)
                .await
                .map_err(sql)?;
            rows.iter().map(output_from_row).collect()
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
/// record with the reason. As the Kafka backend decodes a record.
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
