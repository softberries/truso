//! What a crash cost, counted per command: from the completions, the stub's
//! ledger and, where they are known, the agents' final values.

use std::collections::{BTreeMap, HashMap};

use crate::stub::Ledger;
use crate::target::Done;

/// A command that was sent, once or more often.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    /// The agent it was sent to.
    pub agent: String,
    /// Its marker.
    pub marker: String,
}

/// What went wrong with the commands of a load.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Tally {
    /// Commands sent; a command sent again counts once.
    pub commands: u64,
    /// Commands without a completion, and completed ones that are gone from
    /// their agent's value.
    pub lost: u64,
    /// Commands with more than one completion, and applications in an
    /// agent's value that no completion or unanswered command explains.
    pub applied_twice: u64,
    /// Effects of the tool beyond the first of each command.
    pub side_effects_repeated: u64,
    /// LLM requests beyond the first of each call of each command.
    pub llm_calls_repeated: u64,
    /// Tool requests beyond the first of each command.
    pub tool_requests_repeated: u64,
}

/// The commands of one agent.
#[derive(Default)]
struct Account {
    unanswered: u64,
    completed: u64,
    /// Completions, repeated ones included.
    completions: u64,
}

/// Counts what became of the commands `sent`, each marker once in it.
///
/// `final_values` holds how many commands of `sent` each agent's counter
/// shows in the end; an agent whose counter is unknown is not in it. All
/// input about other markers or agents is ignored.
///
/// Losses and doubles are counted per command as far as the completions tell
/// them. A value adds what they do not show, without counting the same thing
/// twice:
///
/// - a value below the number of completed commands: the difference is lost;
/// - a value above the number of completions: a repeat the caller never saw,
///   such as a request that was carried out, whose answer died with the
///   service, and that was sent again. An unanswered command may have been
///   carried out as well, so as many as there are of those are not taken for
///   repeats.
///
/// Within one agent's value a loss and a double cancel; only the completions
/// can tell those apart.
pub fn tally(
    sent: &[Sent],
    completions: &[Done],
    final_values: &BTreeMap<String, i64>,
    ledger: &Ledger,
) -> Tally {
    let mut by_marker: HashMap<&str, u64> =
        sent.iter().map(|sent| (sent.marker.as_str(), 0)).collect();
    for done in completions {
        if let Some(count) = by_marker.get_mut(done.marker.as_str()) {
            *count += 1;
        }
    }

    let mut tally = Tally {
        commands: sent.len() as u64,
        ..Tally::default()
    };
    let mut accounts: BTreeMap<&str, Account> = BTreeMap::new();
    for sent in sent {
        let completions = by_marker[sent.marker.as_str()];
        let account = accounts.entry(&sent.agent).or_default();
        account.completions += completions;
        if completions == 0 {
            account.unanswered += 1;
        } else {
            account.completed += 1;
        }
        tally.lost += u64::from(completions == 0);
        tally.applied_twice += u64::from(completions > 1);
    }
    for (agent, account) in accounts {
        let Some(&value) = final_values.get(agent) else {
            continue;
        };
        // No counter goes below 0.
        let value = u64::try_from(value).unwrap_or_default();
        tally.lost += account.completed.saturating_sub(value);
        tally.applied_twice += value.saturating_sub(account.completions + account.unanswered);
    }

    // `key` is or starts with the marker; the priming load's are not ours.
    let beyond_first = |counts: &BTreeMap<String, u64>| {
        let ours = counts.iter().filter(|(key, _)| {
            let marker = key.split(' ').next().unwrap_or_default();
            by_marker.contains_key(marker)
        });
        ours.map(|(_, count)| count.saturating_sub(1)).sum()
    };
    tally.side_effects_repeated = beyond_first(&ledger.tool_effects);
    tally.llm_calls_repeated = beyond_first(&ledger.llm);
    tally.tool_requests_repeated = beyond_first(&ledger.tool_requests);
    tally
}
