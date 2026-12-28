//! Sending commands: one statement per send.

use std::sync::Arc;

use sqlx::Row;
use tokio::sync::OnceCell;
use truso_storage::{
    BoxFuture, CommandSink, StorageError, check_agent_id, check_header_names, partition_for,
};

use crate::Db;
use crate::error::{reach_error, sql};
use crate::schema::{not_registered, select_partitions};

/// Sends one agent type's commands.
pub(crate) struct PgCommandSink {
    db: Arc<Db>,
    agent_type: String,
    /// Read on the first [`CommandSink::send`], which maps keys to partitions.
    partitions: OnceCell<i32>,
}

impl PgCommandSink {
    /// A sink of `agent_type`'s commands. Reads nothing until used.
    pub(crate) fn new(db: Arc<Db>, agent_type: &str) -> Self {
        PgCommandSink {
            db,
            agent_type: agent_type.to_owned(),
            partitions: OnceCell::new(),
        }
    }

    async fn partition_count(&self) -> Result<i32, StorageError> {
        select_partitions(&self.db.pool, &self.db.stmts, &self.agent_type)
            .await
            .map_err(reach_error)?
            .ok_or_else(|| not_registered(&self.agent_type))
    }

    /// Stores one record in `partition` (the send statement,
    /// [`crate::schema`]) and returns its partition and offset.
    ///
    /// A header name holding U+0000 ([`check_header_names`]) and a record
    /// over the size limit are refused before any statement. A partition
    /// without a counter row (agent type not set up, or partition out of
    /// range) is [`StorageError::Config`].
    async fn store(
        &self,
        partition: i32,
        key: Option<&[u8]>,
        payload: &[u8],
        headers: &[(&str, &[u8])],
    ) -> Result<(i32, i64), StorageError> {
        check_header_names(headers.iter().map(|(k, _)| *k))?;
        if record_size(key, payload, headers) > self.db.max_record_bytes {
            return Err(StorageError::RecordTooLarge);
        }
        let names: Vec<&str> = headers.iter().map(|(k, _)| *k).collect();
        let values: Vec<&[u8]> = headers.iter().map(|(_, v)| *v).collect();
        let row = sqlx::query(self.db.stmts.send.sql())
            .bind(&self.agent_type)
            .bind(partition)
            .bind(key)
            .bind(payload)
            .bind(names)
            .bind(values)
            .fetch_optional(&self.db.pool)
            .await
            .map_err(reach_error)?;
        match row {
            Some(row) => Ok((partition, row.try_get(0).map_err(sql)?)),
            None => Err(StorageError::Config(format!(
                "agent type {} has no partition {partition}: not set up",
                self.agent_type
            ))),
        }
    }

    /// Sends a keyed record with UTF-8 header values. An agent id holding
    /// U+0000 ([`check_agent_id`]) is refused before any statement.
    async fn store_keyed(
        &self,
        partition: i32,
        agent_id: &str,
        payload: &[u8],
        headers: &[(&str, &str)],
    ) -> Result<(i32, i64), StorageError> {
        check_agent_id(agent_id)?;
        let headers: Vec<(&str, &[u8])> = headers.iter().map(|(k, v)| (*k, v.as_bytes())).collect();
        self.store(partition, Some(agent_id.as_bytes()), payload, &headers)
            .await
    }
}

impl CommandSink for PgCommandSink {
    fn send<'a>(
        &'a self,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(async move {
            // Before the partition count is read: a NUL in a name and an
            // oversized record are refused before any statement.
            check_agent_id(agent_id)?;
            check_header_names(headers.iter().map(|(k, _)| *k))?;
            let header_bytes: usize = headers.iter().map(|(k, v)| k.len() + v.len()).sum();
            if agent_id.len() + payload.len() + header_bytes > self.db.max_record_bytes {
                return Err(StorageError::RecordTooLarge);
            }
            let partitions = *self
                .partitions
                .get_or_try_init(|| self.partition_count())
                .await?;
            let partition = partition_for(agent_id, partitions);
            self.store_keyed(partition, agent_id, payload, headers)
                .await
        })
    }

    fn send_to_partition<'a>(
        &'a self,
        partition: i32,
        agent_id: &'a str,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a str)],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(self.store_keyed(partition, agent_id, payload, headers))
    }

    fn send_raw<'a>(
        &'a self,
        partition: i32,
        key: Option<&'a [u8]>,
        payload: &'a [u8],
        headers: &'a [(&'a str, &'a [u8])],
    ) -> BoxFuture<'a, Result<(i32, i64), StorageError>> {
        Box::pin(self.store(partition, key, payload, headers))
    }
}

/// The bytes of a record that count against the size limit: its key,
/// payload, header names and header values.
fn record_size(key: Option<&[u8]>, payload: &[u8], headers: &[(&str, &[u8])]) -> usize {
    let headers: usize = headers.iter().map(|(k, v)| k.len() + v.len()).sum();
    key.map_or(0, <[u8]>::len) + payload.len() + headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_size_counts_key_payload_and_headers() {
        assert_eq!(record_size(None, b"", &[]), 0);
        assert_eq!(record_size(Some(b"key"), b"payload", &[]), 10);
        assert_eq!(
            record_size(Some(b"k"), b"p", &[("ab", b"cde"), ("f", b"")]),
            8
        );
    }
}
