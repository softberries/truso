//! Sizes from the environment, shared by the chaos tests that
//! `TRUSO_CHAOS_AGENTS` and `TRUSO_CHAOS_KILLS` size (`cluster.rs`,
//! `conversation.rs`, `messages.rs`, `waits.rs`).

/// `name` from the environment as a number, else `default`.
pub fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|e| panic!("{name}={v:?} is not a number: {e}"))
    })
}
