//! What became of a command that the gateway stored.

use std::fmt;

use crate::models::Output;

/// Declares the outcome of one kind: its fields, and a `Debug` that prints
/// only the ones named after `shows`.
macro_rules! outcome {
    (
        $(#[$doc:meta])*
        $name:ident { $($(#[$field_doc:meta])* $field:ident: $type:ty),* }
        shows($($shown:ident),*)
    ) => {
        $(#[$doc])*
        #[derive(Clone, PartialEq, Eq)]
        pub struct $name {
            /// The partition the command is stored in.
            pub partition: i32,
            /// The command's offset in the partition.
            pub offset: i64,
            $($(#[$field_doc])* pub $field: $type,)*
            pub(crate) key: Option<String>,
        }

        impl $name {
            /// The key the command was sent with; `None` for `erase` and
            /// `regenerate`.
            pub fn idempotency_key(&self) -> Option<&str> {
                self.key.as_deref()
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("partition", &self.partition)
                    .field("offset", &self.offset)
                    $(.field(stringify!($shown), &self.$shown))*
                    .finish_non_exhaustive()
            }
        }
    };
}

outcome! {
    /// The command is stored. Nothing was waited for.
    StoredOutcome {}
    shows()
}

outcome! {
    /// The agent accepted the command.
    AcceptedOutcome {
        /// Of the command's first journal record.
        seq: u64,
        /// With [`Wait::Output`](crate::Wait::Output), what the agent put out
        /// after it, where there can be one.
        output: Option<Output>
    }
    shows(seq)
}

outcome! {
    /// The agent had already accepted a command with this key.
    DuplicateOutcome {
        /// Whether this answered a retry: an earlier attempt may then have
        /// been the one accepted.
        after_retry: bool
    }
    shows()
}

outcome! {
    /// The command is stored, and the wait ended without a result.
    PendingOutcome {
        /// Set if the command was accepted and only an output after it is
        /// missing.
        seq: Option<u64>
    }
    shows(seq)
}

/// What became of a command that the gateway stored. `Debug` shows where it is
/// stored and `seq`, never the key or an output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    /// Stored; nothing was waited for.
    Stored(StoredOutcome),
    /// The agent accepted it.
    Accepted(AcceptedOutcome),
    /// The agent had already accepted it.
    Duplicate(DuplicateOutcome),
    /// Stored, and the wait ended without a result.
    Pending(PendingOutcome),
}

impl SendOutcome {
    /// The partition the command is stored in.
    pub fn partition(&self) -> i32 {
        match self {
            Self::Stored(o) => o.partition,
            Self::Accepted(o) => o.partition,
            Self::Duplicate(o) => o.partition,
            Self::Pending(o) => o.partition,
        }
    }

    /// The command's offset in the partition.
    pub fn offset(&self) -> i64 {
        match self {
            Self::Stored(o) => o.offset,
            Self::Accepted(o) => o.offset,
            Self::Duplicate(o) => o.offset,
            Self::Pending(o) => o.offset,
        }
    }

    /// The key the command was sent with; `None` for `erase` and `regenerate`.
    pub fn idempotency_key(&self) -> Option<&str> {
        match self {
            Self::Stored(o) => o.idempotency_key(),
            Self::Accepted(o) => o.idempotency_key(),
            Self::Duplicate(o) => o.idempotency_key(),
            Self::Pending(o) => o.idempotency_key(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_outcome_shows_its_position_only() {
        let key = Some("SENTINELKEY".to_owned());
        let outcomes = [
            (
                SendOutcome::Stored(StoredOutcome {
                    partition: 3,
                    offset: 41,
                    key: key.clone(),
                }),
                "Stored(StoredOutcome { partition: 3, offset: 41, .. })",
            ),
            (
                SendOutcome::Accepted(AcceptedOutcome {
                    partition: 3,
                    offset: 41,
                    seq: 7,
                    output: None,
                    key: key.clone(),
                }),
                "Accepted(AcceptedOutcome { partition: 3, offset: 41, seq: 7, .. })",
            ),
            (
                SendOutcome::Duplicate(DuplicateOutcome {
                    partition: 3,
                    offset: 41,
                    after_retry: true,
                    key: key.clone(),
                }),
                "Duplicate(DuplicateOutcome { partition: 3, offset: 41, .. })",
            ),
            (
                SendOutcome::Pending(PendingOutcome {
                    partition: 3,
                    offset: 41,
                    seq: None,
                    key,
                }),
                "Pending(PendingOutcome { partition: 3, offset: 41, seq: None, .. })",
            ),
        ];
        for (outcome, shown) in outcomes {
            assert_eq!(format!("{outcome:?}"), shown);
            assert_eq!((outcome.partition(), outcome.offset()), (3, 41));
            assert_eq!(outcome.idempotency_key(), Some("SENTINELKEY"));
            let own = match &outcome {
                SendOutcome::Stored(o) => o.idempotency_key(),
                SendOutcome::Accepted(o) => o.idempotency_key(),
                SendOutcome::Duplicate(o) => o.idempotency_key(),
                SendOutcome::Pending(o) => o.idempotency_key(),
            };
            assert_eq!(own, Some("SENTINELKEY"));
        }
    }
}
