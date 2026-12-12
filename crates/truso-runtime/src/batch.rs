//! Collecting several commands of one partition for one transaction.
//!
//! The runner takes a command, then keeps taking events until the batch holds
//! [`BatchOptions::max_commands`] commands, [`BatchOptions::max_wait`] has
//! passed since the first one was taken, or an event arrives that is not a
//! command of the same partition. That event is carried over and handled
//! after the batch. Collection happens before the transaction begins, so a
//! batch dropped here leaves nothing to abort.

use std::future::Future;
use std::str::FromStr;
use std::time::Duration;

use tokio::sync::watch;
use truso_journal::{CommandConsumer, CommandRecord, ConsumerEvent, JournalError};

/// How many commands of one partition the runner commits in one transaction.
///
/// The default, one command and no wait, turns batching off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchOptions {
    /// Most commands in one transaction; at least 1.
    pub max_commands: usize,
    /// Longest wait for more commands after the first command of a batch
    /// was taken. Commands already fetched are taken even when it is zero.
    pub max_wait: Duration,
}

impl Default for BatchOptions {
    fn default() -> Self {
        BatchOptions {
            max_commands: 1,
            max_wait: Duration::ZERO,
        }
    }
}

impl FromStr for BatchOptions {
    type Err = String;

    /// Parses `<max_commands>:<max_wait in ms>`, for example `16:20`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let expected = || format!("batch {s:?}: expected <max_commands>:<max_wait_ms>, e.g. 16:20");
        let (commands, wait) = s.split_once(':').ok_or_else(expected)?;
        let max_commands: usize = commands.trim().parse().map_err(|_| expected())?;
        let wait_ms: u64 = wait.trim().parse().map_err(|_| expected())?;
        if max_commands == 0 {
            return Err(format!("batch {s:?}: max_commands must be at least 1"));
        }
        Ok(BatchOptions {
            max_commands,
            max_wait: Duration::from_millis(wait_ms),
        })
    }
}

/// Where [`collect`] takes events from: the command consumer, or a script in tests.
pub(crate) trait EventSource {
    /// The next event; must be cancel safe, as [`collect`] drops it when the
    /// wait runs out.
    fn next(&mut self) -> impl Future<Output = Result<ConsumerEvent, JournalError>> + Send;
}

impl EventSource for &CommandConsumer {
    fn next(&mut self) -> impl Future<Output = Result<ConsumerEvent, JournalError>> + Send {
        CommandConsumer::next(self)
    }
}

/// A batch of commands of one partition and the event that ended it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Collected {
    /// The commands, in offset order; never empty.
    pub commands: Vec<CommandRecord>,
    /// The event that ended the batch, to be handled after it.
    pub carry: Option<ConsumerEvent>,
}

/// Collects a batch starting with `first`: takes events from `src` until the
/// batch holds `opts.max_commands` commands, `opts.max_wait` has passed, or
/// an event other than a command of `first`'s partition arrives, which is
/// returned as [`Collected::carry`]. Fails if `src` fails; the commands
/// collected so far are then dropped, uncommitted.
pub(crate) async fn collect(
    src: &mut impl EventSource,
    first: CommandRecord,
    opts: &BatchOptions,
) -> Result<Collected, JournalError> {
    let partition = first.partition;
    let mut commands = vec![first];
    // One timer for the whole batch: its deadline is max_wait after the first command.
    let wait = tokio::time::sleep(opts.max_wait);
    tokio::pin!(wait);
    while commands.len() < opts.max_commands {
        let event = tokio::select! {
            // Events already available are taken even once the wait ran out.
            biased;
            event = src.next() => event?,
            () = &mut wait => break,
        };
        match event {
            ConsumerEvent::Command(rec) if rec.partition == partition => commands.push(rec),
            other => {
                return Ok(Collected {
                    commands,
                    carry: Some(other),
                });
            }
        }
    }
    Ok(Collected {
        commands,
        carry: None,
    })
}

/// The runner's next event: the event carried from the last batch, else the
/// next event of `src`. `None` once `stop` is true (or its sender is gone),
/// checked before every event: under load spread over partitions almost
/// every batch ends with a carried event, so a check only before polling
/// would never be reached. A carried event is dropped on stop; a carried
/// command is uncommitted, so the partition's next owner processes it.
pub(crate) async fn next_event(
    src: &mut impl EventSource,
    carried: &mut Option<ConsumerEvent>,
    stop: &mut watch::Receiver<bool>,
) -> Option<Result<ConsumerEvent, JournalError>> {
    if *stop.borrow() || stop.has_changed().is_err() {
        return None;
    }
    if let Some(event) = carried.take() {
        return Some(Ok(event));
    }
    let stopped = async {
        // An error means the node is gone: stop as well.
        let _ = stop.wait_for(|s| *s).await;
    };
    tokio::select! {
        biased;
        () = stopped => None,
        event = src.next() => Some(event),
    }
}

/// What the runner does with a [`Collected`] batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Process the commands in one transaction, then handle the carried event.
    Process,
    /// Drop the commands without a transaction: the carried event revokes
    /// their partition, whose next owner processes them from the committed
    /// offset. Then handle the carried event.
    Drop,
}

/// Decides what happens to `batch`.
pub(crate) fn disposition(batch: &Collected) -> Disposition {
    let partition = batch.commands[0].partition;
    match &batch.carry {
        Some(ConsumerEvent::Revoked(revoked)) if revoked.contains(&partition) => Disposition::Drop,
        _ => Disposition::Process,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use truso_journal::{DeadReason, DeadRecord};

    use super::*;

    /// Yields scripted events, then waits forever.
    struct Script(VecDeque<ConsumerEvent>);

    impl EventSource for Script {
        async fn next(&mut self) -> Result<ConsumerEvent, JournalError> {
            match self.0.pop_front() {
                Some(event) => Ok(event),
                None => std::future::pending().await,
            }
        }
    }

    fn cmd(partition: i32, offset: i64) -> CommandRecord {
        CommandRecord {
            agent_id: "a".into(),
            payload: b"{}".to_vec(),
            kind: "command".into(),
            codec: "json".into(),
            call_id: None,
            command_id: None,
            reason: None,
            partition,
            offset,
            timestamp_ms: 1,
            headers: Vec::new(),
        }
    }

    fn script(events: impl IntoIterator<Item = ConsumerEvent>) -> Script {
        Script(events.into_iter().collect())
    }

    fn opts(max_commands: usize, wait_ms: u64) -> BatchOptions {
        BatchOptions {
            max_commands,
            max_wait: Duration::from_millis(wait_ms),
        }
    }

    fn offsets(c: &Collected) -> Vec<i64> {
        c.commands.iter().map(|r| r.offset).collect()
    }

    /// Commands of partitions 0, 1, 2 in turn: every batch ends with a
    /// carried command of the next partition.
    fn interleaved(n: i64) -> Script {
        script((0..n).map(|o| ConsumerEvent::Command(cmd((o % 3) as i32, o / 3))))
    }

    #[tokio::test(start_paused = true)]
    async fn stop_is_seen_while_events_are_carried() {
        let (tx, mut stop) = watch::channel(false);
        let mut src = interleaved(300);
        let mut carried = None;
        let mut batches = 0;
        while let Some(event) = next_event(&mut src, &mut carried, &mut stop).await {
            let ConsumerEvent::Command(first) = event.unwrap() else {
                panic!("only commands are scripted");
            };
            let batch = collect(&mut src, first, &opts(16, 20)).await.unwrap();
            assert!(
                batch.carry.is_some(),
                "interleaved batches end with a carry"
            );
            carried = batch.carry;
            batches += 1;
            if batches == 3 {
                tx.send(true).unwrap();
            }
            assert!(batches < 50, "stop not seen after {batches} batches");
        }
        assert_eq!(batches, 3, "no batch is collected after stop");
    }

    #[tokio::test(start_paused = true)]
    async fn carried_event_is_handled_before_polling() {
        let (_tx, mut stop) = watch::channel(false);
        let mut src = interleaved(2);
        let mut carried = Some(ConsumerEvent::Assigned(vec![4]));
        let first = next_event(&mut src, &mut carried, &mut stop).await;
        assert_eq!(first.unwrap().unwrap(), ConsumerEvent::Assigned(vec![4]));
        assert_eq!(carried, None);
        assert_eq!(src.0.len(), 2, "nothing polled while an event was carried");
    }

    #[tokio::test(start_paused = true)]
    async fn collect_stops_at_max_commands() {
        let mut src = script((1..10).map(|o| ConsumerEvent::Command(cmd(0, o))));
        let c = collect(&mut src, cmd(0, 0), &opts(4, 1_000)).await.unwrap();
        assert_eq!(offsets(&c), [0, 1, 2, 3]);
        assert_eq!(c.carry, None);
        assert_eq!(src.0.len(), 6, "no event taken past the limit");
        assert_eq!(disposition(&c), Disposition::Process);
    }

    #[tokio::test(start_paused = true)]
    async fn collect_stops_when_wait_runs_out() {
        let mut src = script([ConsumerEvent::Command(cmd(0, 1))]);
        let started = tokio::time::Instant::now();
        let c = collect(&mut src, cmd(0, 0), &opts(16, 20)).await.unwrap();
        assert_eq!(offsets(&c), [0, 1]);
        assert_eq!(c.carry, None);
        assert_eq!(started.elapsed(), Duration::from_millis(20));
    }

    #[tokio::test(start_paused = true)]
    async fn batching_off_takes_one_command_and_does_not_wait() {
        let mut src = script([ConsumerEvent::Command(cmd(0, 1))]);
        let started = tokio::time::Instant::now();
        let c = collect(&mut src, cmd(0, 0), &BatchOptions::default())
            .await
            .unwrap();
        assert_eq!(offsets(&c), [0]);
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert_eq!(src.0.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn command_of_another_partition_is_carried() {
        let mut src = script([
            ConsumerEvent::Command(cmd(0, 1)),
            ConsumerEvent::Command(cmd(1, 0)),
            ConsumerEvent::Command(cmd(0, 2)),
        ]);
        let c = collect(&mut src, cmd(0, 0), &opts(16, 20)).await.unwrap();
        assert_eq!(offsets(&c), [0, 1]);
        assert_eq!(c.carry, Some(ConsumerEvent::Command(cmd(1, 0))));
        assert_eq!(disposition(&c), Disposition::Process);
    }

    #[tokio::test(start_paused = true)]
    async fn dead_record_and_assignment_are_carried() {
        let dead = cmd(0, 1).into_dead(DeadReason::NoKey);
        let carried: [ConsumerEvent; 3] = [
            ConsumerEvent::Dead(DeadRecord { key: None, ..dead }),
            ConsumerEvent::Assigned(vec![3]),
            ConsumerEvent::Revoked(vec![1, 2]),
        ];
        for event in carried {
            let mut src = script([event.clone()]);
            let c = collect(&mut src, cmd(0, 0), &opts(16, 20)).await.unwrap();
            assert_eq!(offsets(&c), [0]);
            assert_eq!(c.carry, Some(event));
            assert_eq!(disposition(&c), Disposition::Process);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn revoke_of_own_partition_is_carried() {
        let mut src = script([
            ConsumerEvent::Command(cmd(2, 8)),
            ConsumerEvent::Revoked(vec![1, 2]),
        ]);
        let c = collect(&mut src, cmd(2, 7), &opts(16, 20)).await.unwrap();
        assert_eq!(offsets(&c), [7, 8]);
        assert_eq!(c.carry, Some(ConsumerEvent::Revoked(vec![1, 2])));
        assert_eq!(disposition(&c), Disposition::Drop);
    }

    #[tokio::test]
    async fn source_error_fails_the_collection() {
        struct Failing;
        impl EventSource for Failing {
            async fn next(&mut self) -> Result<ConsumerEvent, JournalError> {
                Err(JournalError::Fatal("gone".into()))
            }
        }
        let err = collect(&mut Failing, cmd(0, 0), &opts(4, 20))
            .await
            .unwrap_err();
        assert!(matches!(err, JournalError::Fatal(m) if m == "gone"));
    }

    #[test]
    fn parses_max_commands_and_wait() {
        assert_eq!("16:20".parse(), Ok(opts(16, 20)));
        assert_eq!(" 1 : 0 ".parse(), Ok(BatchOptions::default()));
        for bad in ["", "16", "16:", ":20", "0:20", "x:20", "16:-1", "16:20:1"] {
            assert!(bad.parse::<BatchOptions>().is_err(), "{bad:?}");
        }
    }
}
