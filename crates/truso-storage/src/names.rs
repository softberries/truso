//! What every backend refuses in names: U+0000 (NUL).
//!
//! PostgreSQL's `text` cannot hold U+0000, and agent ids, agent type names
//! and header names are `text` there. So that both backends accept the same
//! commands, every backend refuses U+0000 in them with
//! [`StorageError::Config`]: a [`crate::CommandSink`] in an agent id
//! ([`crate::CommandSink::send`], [`crate::CommandSink::send_to_partition`])
//! and in a header name (every send), a [`crate::PartitionWriter`] in the
//! agent type name, agent id and header names of a command it appends
//! ([`crate::PartitionWriter::append_command`]), and every [`crate::Storage`] method
//! that takes an agent type name and returns a `Result` in that name. Keys of [`crate::CommandSink::send_raw`] are bytes, not
//! agent ids, and are not checked: a record whose key holds U+0000 may be
//! stored, and how it is delivered is the backend's.

use crate::StorageError;

/// Fails with [`StorageError::Config`] if `value` holds U+0000. The value
/// is not echoed: the message names only `what`.
fn no_nul(what: &str, value: &str) -> Result<(), StorageError> {
    if value.contains('\0') {
        return Err(StorageError::Config(format!(
            "{what} holds U+0000 (NUL), which no backend accepts"
        )));
    }
    Ok(())
}

/// Checks an agent id given to a send: fails with [`StorageError::Config`]
/// if it holds U+0000.
pub fn check_agent_id(agent_id: &str) -> Result<(), StorageError> {
    no_nul("agent id", agent_id)
}

/// Checks the header names of a send: fails with [`StorageError::Config`]
/// if one holds U+0000. Header values are bytes and may hold anything.
pub fn check_header_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Result<(), StorageError> {
    names
        .into_iter()
        .try_for_each(|name| no_nul("header name", name))
}

/// Checks an agent type name given to a [`crate::Storage`] method
/// ([`crate::Storage::ensure`], [`crate::Storage::partition_count`],
/// [`crate::Storage::find_partitions`], [`crate::Storage::commands`],
/// [`crate::Storage::command_sink`], [`crate::Storage::outputs`]) or to
/// [`crate::PartitionWriter::append_command`]: fails with [`StorageError::Config`] if it
/// holds U+0000.
pub fn check_agent_type(agent_type: &str) -> Result<(), StorageError> {
    no_nul("agent type name", agent_type)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nul_is_refused_anywhere_in_a_name() {
        for bad in ["\0", "a\0", "\0a", "a\0b"] {
            assert!(matches!(check_agent_id(bad), Err(StorageError::Config(_))));
            assert!(matches!(
                check_agent_type(bad),
                Err(StorageError::Config(_))
            ));
            assert!(matches!(
                check_header_names(["ok", bad]),
                Err(StorageError::Config(_))
            ));
        }
    }

    #[test]
    fn names_without_nul_pass() {
        for ok in ["", "a", "agent-1", "x;'%\"", "zażółć"] {
            assert!(check_agent_id(ok).is_ok());
            assert!(check_agent_type(ok).is_ok());
        }
        assert!(check_header_names(["a", "b"]).is_ok());
        assert!(check_header_names([]).is_ok());
    }

    #[test]
    fn the_message_does_not_echo_the_value() {
        match check_agent_id("secret\0id") {
            Err(StorageError::Config(msg)) => assert!(!msg.contains("secret"), "{msg}"),
            other => panic!("{other:?}"),
        }
    }
}
