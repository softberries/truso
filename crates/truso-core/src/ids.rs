//! Identifier and timestamp newtypes.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Identifier of an agent instance.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AgentId(String);

/// Identifier of an effect call, derived from the agent id and a sequence number.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CallId(String);

/// Identifier of a human wait (`Ctx::await_human`): `"<agent>:w<n>"`, `n`
/// counted per agent from 1. Not content: an agent id and a number.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WaitId(pub String);

/// Milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timestamp(i64);

impl AgentId {
    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl CallId {
    /// Derives the call id `"<agent>:<seq>"`.
    pub fn derive(agent: &AgentId, seq: u64) -> CallId {
        CallId(format!("{}:{seq}", agent.0))
    }

    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl WaitId {
    /// Derives the wait id `"<agent>:w<n>"`.
    pub fn derive(agent: &AgentId, n: u64) -> WaitId {
        WaitId(format!("{}:w{n}", agent.0))
    }

    /// The id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Timestamp {
    /// Creates a timestamp from milliseconds since the Unix epoch.
    pub fn from_millis(ms: i64) -> Self {
        Timestamp(ms)
    }

    /// Milliseconds since the Unix epoch.
    pub fn as_millis(self) -> i64 {
        self.0
    }
}

impl From<&str> for AgentId {
    fn from(s: &str) -> Self {
        AgentId(s.to_owned())
    }
}

impl From<String> for AgentId {
    fn from(s: String) -> Self {
        AgentId(s)
    }
}

impl From<&str> for CallId {
    fn from(s: &str) -> Self {
        CallId(s.to_owned())
    }
}

impl From<String> for CallId {
    fn from(s: String) -> Self {
        CallId(s)
    }
}

impl fmt::Display for AgentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for CallId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for WaitId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_id_is_derived() {
        assert_eq!(
            CallId::derive(&AgentId::from("acct-1"), 7).to_string(),
            "acct-1:7"
        );
    }

    #[test]
    fn wait_id_is_derived() {
        let wait = WaitId::derive(&AgentId::from("acct-1"), 3);
        assert_eq!(wait.to_string(), "acct-1:w3");
        assert_eq!(serde_json::to_string(&wait).unwrap(), "\"acct-1:w3\"");
    }

    #[test]
    fn ids_serialize_transparently() {
        assert_eq!(serde_json::to_string(&AgentId::from("a")).unwrap(), "\"a\"");
        assert_eq!(
            serde_json::to_string(&Timestamp::from_millis(5)).unwrap(),
            "5"
        );
    }
}
