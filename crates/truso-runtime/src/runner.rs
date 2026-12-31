//! The processing loop of one agent type.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use futures::future::join_all;
use tokio::sync::watch;
use truso_blob::{BlobError, BlobStore};
use truso_core::{
    Agent, AgentCell, AgentId, AgentRef, CallId, Cause, Codec, ConversationPolicy, EffectRequest,
    Envelope, Incoming, IncomingKind, JsonCodec, Outgoing, OutgoingKind, OutputRecord,
    RejectReason, ReplayError, StepOutput, TEXT_CODEC, Timestamp, WaitId, apply_journal,
    check_ask_id, check_target, refuse, step_with,
};
use truso_crypt::AgentKey;
use truso_effects::{AllowList, LlmProvider, ToolRegistry};
use truso_storage::{
    AgentKeys, CommandRecord, CommandSource, CommitInfo, DeadReason, DeadRecord, NewCommand, Owner,
    OwnerMap, PartitionWriter, SnapshotRecord, Storage, StorageError, commands_store, headers,
    partition_for,
};

use crate::RuntimeError;
use crate::batch::{BatchOptions, Batches, EventSource, Events, Next, next};
use crate::blobs::{self, BlobOptions};
use crate::clock::Clock;
use crate::crypt::{self, CommandRefusal, Secrecy};
use crate::dispatch::{Dispatcher, ToolSetup};
use crate::failpoint;
use crate::limit::EffectLimit;
use crate::node::StoreFactory;
use crate::partition::{PartitionState, byte_share};
use crate::resident::{NotActivated, Passivation, Reason};
use crate::snapshots::{self, Dirty, SNAPSHOT_UNIT_MAX, SnapshotPolicy};
use crate::store::{BlockingStore, SnapshotEntries, Written, commit_ops};
use crate::targets::Targets;
use crate::tools::{self, Origin};

/// Attempts at one transaction before an abortable error stops the node.
const MAX_TXN_ATTEMPTS: u32 = 5;
/// Pause before retrying an aborted transaction, multiplied by the attempt number.
const RETRY_BACKOFF: Duration = Duration::from_millis(100);
/// Room left for a record's key, headers and framing: a snapshot whose
/// encoded record is longer than [`Storage::max_record_bytes`] less this is
/// not written.
const SNAPSHOT_HEADROOM: usize = 4096;
/// Room left for the headers and framing of a message's command and for the
/// rest of its journal record: a message whose agent ids, type names and
/// body are together longer than [`Storage::max_record_bytes`] less this is
/// not sent.
const MESSAGE_HEADROOM: usize = 4096;
/// How often, at most, the forced pass warns about one straggler whose
/// snapshot it cannot write.
const BLOCKED_WARN_EVERY: Duration = Duration::from_secs(60);
/// How long a fenced partition may stay assigned to this node before the
/// node stops (decision 029): a revocation normally follows a fence well
/// within it.
const FENCE_GRACE: Duration = Duration::from_secs(10);
/// An agent read back sooner than this after a limit evicted it thrashes:
/// the limit is smaller than what the workload uses at a time.
const THRASH_WINDOW: Duration = Duration::from_secs(1);
/// How often, at most, a partition warns that its agents thrash.
const THRASH_WARN_EVERY: Duration = Duration::from_secs(60);

/// Settings of one registered agent type.
pub(crate) struct RunnerConfig {
    /// Where the agent type's commands, journal and outputs are stored.
    pub storage: Arc<dyn Storage>,
    /// Id of the node, for logs and the cluster map.
    pub node_id: String,
    /// Address the node publishes as the owner of its partitions; may be empty.
    pub advertise: String,
    /// Agent type name.
    pub name: String,
    /// Partition count of the agent type's storage.
    pub partitions: i32,
    /// How many commands of one partition one transaction holds.
    pub batch: BatchOptions,
    /// Steps slower than this are reported.
    pub slow_handle: Duration,
    /// Clock for runtime-side timing.
    pub clock: Arc<dyn Clock>,
    /// Executes the agent type's LLM calls; `None` leaves them pending.
    pub llm: Option<Arc<dyn LlmProvider>>,
    /// The node's tools.
    pub tools: ToolRegistry,
    /// The tools the agent type may call.
    pub allowed: AllowList,
    /// Opens the local state store of a partition.
    pub store: StoreFactory,
    /// Where journal payloads over the threshold go; `None` keeps every
    /// payload in its record.
    pub blobs: Option<Arc<dyn BlobStore>>,
    /// The threshold of the blob store.
    pub blob_options: BlobOptions,
    /// Whether the agent type is encrypted: its journal payloads and
    /// reasons are encrypted with a key per agent, and so are the outcomes
    /// of its calls (result commands); its dead letters are sealed or
    /// written without payload; its log lines carry no content; erase is
    /// accepted for any of its agents. See
    /// [`crate::AgentOptions::encrypted`].
    pub encrypted: bool,
    /// When the agent type's agents are snapshotted; `None` writes only
    /// the erased markers of erases. See [`crate::AgentOptions::snapshots`].
    pub snapshots: Option<SnapshotPolicy>,
    /// When the agent type's agents leave memory; not applied to a
    /// partition whose store keeps its data in memory. See
    /// [`crate::AgentOptions::passivation`].
    pub passivation: Passivation,
    /// The agent type's conversation policy, passed to every step; `None`
    /// compacts nothing. See [`crate::AgentOptions::conversation`].
    pub conversation: Option<ConversationPolicy>,
    /// Where the agents' messages go; one for the node, shared by its
    /// runners.
    pub targets: Arc<Targets>,
    /// The effects running at once; one limit for the node, shared by its
    /// runners. See [`crate::NodeBuilder::max_concurrent_effects`].
    pub limit: EffectLimit,
}

/// The operations of a partition's writer that the runner uses: a
/// [`PartitionWriter`] in a node, a fake in unit tests.
pub(crate) trait TxnWrite: Send + Sync {
    /// Begins a transaction.
    fn begin(&self) -> Result<(), StorageError>;

    /// Adds a journal record to the open transaction.
    fn append_journal(&self, env: &Envelope) -> Result<(), StorageError>;

    /// Adds an output record of `agent_id` to the open transaction.
    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError>;

    /// Adds `cmd` to the commands of partition `partition` of `agent_type`
    /// in the open transaction ([`PartitionWriter::append_command`]).
    fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError>;

    /// Adds a dead-lettered commands record to the open transaction.
    fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError>;

    /// Stores `key` as the key of `agent_id` in the open transaction.
    fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError>;

    /// Deletes the key of `agent_id` in the open transaction
    /// ([`PartitionWriter::delete_key`]).
    fn delete_key(&self, agent_id: &str) -> Result<(), StorageError>;

    /// Blanks the command records of `agent_id` in this partition in the
    /// open transaction ([`PartitionWriter::erase_commands`]).
    fn erase_commands(&self, agent_id: &str) -> Result<(), StorageError>;

    /// Stores `record` as the snapshot of `agent_id` in the open
    /// transaction ([`PartitionWriter::put_snapshot`]).
    fn put_snapshot(&self, agent_id: &str, record: &SnapshotRecord) -> Result<(), StorageError>;

    /// Stores `offset` as the partition's watermark in the open transaction
    /// ([`PartitionWriter::put_watermark`]).
    fn put_watermark(&self, offset: i64) -> Result<(), StorageError>;

    /// Commits the open transaction together with the command position
    /// `next_offset`. Returns the offsets of the transaction's journal records.
    fn commit(
        &self,
        next_offset: i64,
    ) -> impl Future<Output = Result<CommitInfo, StorageError>> + Send;

    /// Aborts the open transaction.
    fn abort(&self) -> impl Future<Output = Result<(), StorageError>> + Send;
}

/// A partition's [`PartitionWriter`] as a [`TxnWrite`]. A wrapper rather
/// than an impl for `Box<dyn PartitionWriter>`: the runner's future must be
/// `Send` for every lifetime, which the compiler cannot prove through a
/// trait object's lifetime bound.
pub(crate) struct Writer(pub Box<dyn PartitionWriter>);

impl TxnWrite for Writer {
    fn begin(&self) -> Result<(), StorageError> {
        self.0.begin()
    }

    fn append_journal(&self, env: &Envelope) -> Result<(), StorageError> {
        self.0.append_journal(env)
    }

    fn append_output(&self, agent_id: &str, out: &OutputRecord) -> Result<(), StorageError> {
        self.0.append_output(agent_id, out)
    }

    fn append_command(
        &self,
        agent_type: &str,
        partition: i32,
        cmd: &NewCommand,
    ) -> Result<(), StorageError> {
        self.0.append_command(agent_type, partition, cmd)
    }

    fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError> {
        self.0.append_dead(rec)
    }

    fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError> {
        self.0.put_key(agent_id, key)
    }

    fn delete_key(&self, agent_id: &str) -> Result<(), StorageError> {
        self.0.delete_key(agent_id)
    }

    fn erase_commands(&self, agent_id: &str) -> Result<(), StorageError> {
        self.0.erase_commands(agent_id)
    }

    fn put_snapshot(&self, agent_id: &str, record: &SnapshotRecord) -> Result<(), StorageError> {
        self.0.put_snapshot(agent_id, record)
    }

    fn put_watermark(&self, offset: i64) -> Result<(), StorageError> {
        self.0.put_watermark(offset)
    }

    fn commit(
        &self,
        next_offset: i64,
    ) -> impl Future<Output = Result<CommitInfo, StorageError>> + Send {
        self.0.commit(next_offset)
    }

    fn abort(&self) -> impl Future<Output = Result<(), StorageError>> + Send {
        self.0.abort()
    }
}

/// Processes the commands of one agent type, strictly one at a time.
pub(crate) struct Runner<A: Agent, W = Writer> {
    config: RunnerConfig,
    /// Owned partitions with their writer and state.
    parts: HashMap<i32, PartitionState<A, W>>,
    /// Partitions whose writer was fenced, with the [`Clock::monotonic`]
    /// time of the fence. Their commands are skipped until the partition is
    /// revoked or assigned again; if neither happens within [`FENCE_GRACE`],
    /// [`Runner::check_fences`] stops the runner.
    fenced: HashMap<i32, Duration>,
    /// Executes the effects of committed steps.
    dispatcher: Dispatcher,
    /// Where this node is published as the owner of each partition it opens.
    owners: Arc<dyn OwnerMap>,
    /// Whether it was logged that passivation is inactive.
    inactive_logged: bool,
}

impl<A: Agent> Runner<A> {
    /// Runs until `stop` turns true (or its sender is dropped). Stops only
    /// between commands, so no transaction is left open.
    ///
    /// Every partition's writer is dropped no later than the command source
    /// it was opened from: when a partition is released, and with the
    /// runner when it returns. On a stop by `stop` the writers are dropped
    /// first and then [`CommandSource::close`] is awaited, so the node has
    /// left the membership when this returns.
    pub async fn run(mut self, mut stop: watch::Receiver<bool>) -> Result<(), RuntimeError> {
        let (storage, node_id, name) = (
            Arc::clone(&self.config.storage),
            self.config.node_id.as_str(),
            self.config.name.as_str(),
        );
        storage.ensure(name, self.config.partitions).await?;
        tracing::info!(node_id, agent_type = name, "storage ensured");
        let source = storage.commands(name).await?;
        let served = self.serve(source.as_ref(), &mut stop).await;
        // The writers first, on every exit: they hold the source's membership too.
        self.drop_partitions();
        if served.is_ok() {
            // A graceful stop: leave now, so that the other nodes take the
            // partitions without waiting for the liveness timeout.
            source.close().await;
        }
        drop(source);
        served?;
        tracing::info!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            "runner stopped"
        );
        Ok(())
    }

    /// Handles the events of `source` until `stop` turns true (`Ok`) or an
    /// error stops the runner.
    async fn serve(
        &mut self,
        source: &dyn CommandSource,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<(), RuntimeError> {
        let store = commands_store(&self.config.name);
        tracing::info!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            "runner started; polling commands"
        );
        // Open batches, one per partition; dropped uncommitted on stop.
        let mut batches = Batches::new(self.config.batch);
        loop {
            let Some(next) = self.poll(&mut Events(source), &mut batches, stop).await else {
                return Ok(());
            };
            match next? {
                // Nothing to handle: `poll` checked the fence marks, sent
                // the due firings and evicted the idle agents.
                Next::Wake => {}
                Next::Assigned { partitions, stale } => {
                    tracing::info!(
                        node_id = self.config.node_id,
                        agent_type = self.config.name,
                        ?partitions,
                        stale_commands_dropped = stale,
                        "partitions assigned"
                    );
                    self.unfence(&partitions);
                    self.open(source, &partitions).await?;
                    // Timers that came due while no node held the partitions.
                    self.refill_wheels().await?;
                    self.fire_due();
                }
                Next::Revoked {
                    partitions,
                    dropped,
                } => {
                    tracing::info!(
                        node_id = self.config.node_id,
                        agent_type = self.config.name,
                        ?partitions,
                        open_batch_commands_dropped = dropped,
                        // Uncommitted: the next owner processes them.
                        "partitions revoked"
                    );
                    for p in partitions {
                        self.release(p).await;
                    }
                }
                Next::Batch(commands) => {
                    self.process(&store, commands).await?;
                    self.refill_wheels().await?;
                    self.fire_due();
                }
                Next::Dead(rec) => {
                    if self.owns(rec.partition, rec.offset) {
                        self.dead_letter(&store, rec).await?;
                    }
                }
            }
        }
    }

    /// Takes over the partitions in `partitions` that this node does not
    /// hold yet and hands on the effects their journals left pending.
    ///
    /// The partitions are opened at once, so a takeover costs about one
    /// partition's open, not the sum of all. Their results are then handled
    /// in partition order: a partition whose writer was fenced while opening
    /// is marked fenced, any other error stops the runner. The owners of the
    /// opened partitions are published after all are held, on a task of
    /// their own, so a slow owner map delays neither the takeover nor a stop.
    async fn open(
        &mut self,
        source: &dyn CommandSource,
        partitions: &[i32],
    ) -> Result<(), RuntimeError> {
        let mut new: Vec<i32> = partitions
            .iter()
            .copied()
            .filter(|p| !self.parts.contains_key(p))
            .collect();
        new.sort_unstable();
        new.dedup();
        let c = &self.config;
        let holds = self.parts.len() + new.len();
        // Each open's result with the clock reading taken when it finished.
        let opened = join_all(new.iter().map(|&p| async move {
            let opened = PartitionState::<A>::open(source, c, p, holds).await;
            (opened, c.clock.monotonic())
        }))
        .await;
        let held = self.hold_opened(new.into_iter().zip(opened)).await?;
        self.publish_owners(held);
        Ok(())
    }
}

/// What an open gave ([`PartitionState::open`]) and the
/// [`Clock::monotonic`] time it finished.
type OpenResult<A, W> = (
    Result<(PartitionState<A, W>, Vec<(AgentId, EffectRequest)>), RuntimeError>,
    Duration,
);

impl<A: Agent, W: TxnWrite> Runner<A, W> {
    /// Holds the partitions in `opened`, each with the result of its open,
    /// and returns them. One whose writer was fenced while opening is marked
    /// fenced; any other error is returned.
    ///
    /// Every partition held is then passivated ([`Runner::passivate`]): each
    /// has a smaller share of [`Passivation::max_bytes`] than before, and the
    /// agents an open made resident were not all evicted by it.
    async fn hold_opened(
        &mut self,
        opened: impl IntoIterator<Item = (i32, OpenResult<A, W>)>,
    ) -> Result<Vec<i32>, RuntimeError> {
        let mut held = Vec::new();
        for (p, (opened, opened_at)) in opened {
            match opened {
                Ok((state, pending)) => {
                    self.hold(p, state, pending, opened_at);
                    held.push(p);
                }
                Err(RuntimeError::Storage(StorageError::Fenced)) => self.mark_fenced(p).await,
                Err(e) => return Err(e),
            }
        }
        self.passivate_all();
        Ok(held)
    }

    /// Drops every partition held, and its writer with it.
    fn drop_partitions(&mut self) {
        self.parts.clear();
        self.observe_resident();
    }

    /// Holds partition `p` with `state`, as opened at the monotonic time
    /// `opened_at`, and hands on the effects its open found `pending`. Logs,
    /// once per runner, that a passivation policy is set and inactive,
    /// because the partition's store keeps its data in memory.
    fn hold(
        &mut self,
        p: i32,
        state: PartitionState<A, W>,
        pending: Vec<(AgentId, EffectRequest)>,
        opened_at: Duration,
    ) {
        if state.cells.policy() != self.config.passivation && !self.inactive_logged {
            self.inactive_logged = true;
            tracing::info!(
                node_id = self.config.node_id,
                agent_type = self.config.name,
                "passivation is inactive: the state store keeps its data in memory"
            );
        }
        self.parts.insert(p, state);
        self.observe_resident();
        for (agent_id, effect) in pending {
            self.hand_off(&agent_id, p, effect, Origin::Recovered { opened_at });
        }
    }

    /// A runner that owns no partitions yet.
    pub fn new(config: RunnerConfig) -> Result<Self, RuntimeError> {
        let setup = ToolSetup {
            registry: config.tools.clone(),
            allowed: config.allowed.clone(),
            clock: Arc::clone(&config.clock),
            max_result: tools::max_result(config.storage.as_ref()),
            blobs: config.blobs.clone().map(|store| blobs::Offload {
                store,
                threshold: config.blob_options.threshold,
            }),
            limit: config.limit.clone(),
        };
        let dispatcher = Dispatcher::new(
            config.storage.as_ref(),
            &config.node_id,
            &config.name,
            config.llm.clone(),
            setup,
            config.conversation.clone(),
        )?;
        let owners = config.storage.owners();
        Ok(Runner {
            config,
            parts: HashMap::new(),
            fenced: HashMap::new(),
            dispatcher,
            owners,
            inactive_logged: false,
        })
    }

    /// Announces this node as the owner of `partitions` in the owner map,
    /// on a detached task. A failure is logged and does not stop the
    /// node: the entry is a hint, and the next open of a partition
    /// publishes again.
    fn publish_owners(&self, partitions: Vec<i32>) {
        if partitions.is_empty() {
            return;
        }
        let c = &self.config;
        let owners = Arc::clone(&self.owners);
        let (name, node_id) = (c.name.clone(), c.node_id.clone());
        let owner = Owner {
            node_id: c.node_id.clone(),
            address: c.advertise.clone(),
            since_ms: c.clock.now().as_millis(),
        };
        tokio::spawn(async move {
            join_all(partitions.into_iter().map(|p| {
                let (owners, name, node_id, owner) = (&owners, &name, &node_id, &owner);
                async move {
                    if let Err(e) = owners.publish(name, p, owner).await {
                        tracing::warn!(
                            node_id,
                            agent_type = name,
                            partition = p,
                            error = %e,
                            "could not publish the partition owner; retrying at the next partition open"
                        );
                    }
                }
            }))
            .await;
        });
    }

    /// Whether this node processes the record at `offset` of commands
    /// partition `p`: it holds the partition and its writer is not fenced.
    fn owns(&self, p: i32, offset: i64) -> bool {
        match route(self.parts.contains_key(&p), self.fenced.contains_key(&p)) {
            Route::Process => true,
            Route::SkipFenced => false,
            Route::SkipNotOwned => {
                tracing::warn!(
                    node_id = self.config.node_id,
                    agent_type = self.config.name,
                    partition = p,
                    offset,
                    "command for a partition this node does not hold; skipping it"
                );
                false
            }
        }
    }

    /// Processes `commands`, commands of one partition in offset order, in
    /// one transaction; see [`Runner::process_batch`]. If that transaction
    /// holds a record over the size limit, it is aborted and the commands
    /// are processed again one per transaction, which dead-letters only the
    /// command whose step holds the record.
    async fn process(
        &mut self,
        commands_store: &str,
        commands: Vec<CommandRecord>,
    ) -> Result<(), RuntimeError> {
        if self.process_batch(commands_store, &commands).await? == Outcome::Committed {
            return Ok(());
        }
        let commands = match <[CommandRecord; 1]>::try_from(commands) {
            Ok([rec]) => {
                let dead = rec.into_dead(DeadReason::TooLarge);
                return self.dead_letter(commands_store, dead).await;
            }
            Err(commands) => commands,
        };
        tracing::warn!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            partition = commands[0].partition,
            commands = commands.len(),
            "batch holds a record over the size limit; processing its commands one per transaction"
        );
        for rec in commands {
            let single = std::slice::from_ref(&rec);
            if self.process_batch(commands_store, single).await? == Outcome::TooLarge {
                let dead = rec.into_dead(DeadReason::TooLarge);
                self.dead_letter(commands_store, dead).await?;
            }
        }
        Ok(())
    }

    /// Processes `commands`, commands of one partition in offset order, in
    /// one transaction, then writes the steps to the partition's store,
    /// replaces the changed agents' state and hands on the steps' effects.
    /// A failed store write stops the runner: the transaction is committed,
    /// so the next takeover of the partition replays it from the journal.
    ///
    /// Each command is stepped against a working copy of its agent's state,
    /// taken from the live state on the agent's first command in the batch.
    /// The agents the batch names, and the stragglers of the forced pass, are
    /// read from the partition's store first if they are not resident
    /// ([`PartitionState::activate`]); a cell that cannot be read stops the
    /// runner with nothing of the batch begun. Once the store holds the
    /// steps, the partition's passivation policy evicts agents
    /// ([`Runner::passivate`]), those of the batch last.
    /// A command in another partition than its key's (for an encrypted
    /// type, its row blanked: [`blanks_commands`]), and one whose step
    /// panics while folded into a copy, are dead-lettered in the same
    /// transaction; the others are unaffected. A batch of only such a
    /// command is dead-lettered as [`Runner::dead_letter`] does.
    ///
    /// A command with a `truso-blob` header is stepped with the payload the
    /// header names, fetched from the blob store first ([`command_blob`]);
    /// one whose payload cannot be fetched is dead-lettered as
    /// [`DeadReason::BlobMissing`] in the same way. A blob store that stays
    /// unavailable stops the runner with nothing committed. An erase order's
    /// payload is discarded, so the blob it may name is not fetched.
    ///
    /// With a blob store, every journal payload over its threshold is
    /// stored there before the transaction begins, and the appended record
    /// holds a reference instead; the live state and the store write use
    /// the full payloads. A blob store failure stops the runner with nothing
    /// committed.
    ///
    /// For an encrypted agent type, every step's journal records are
    /// encrypted with its agent's key after the fold and before the blob
    /// offload ([`crypt::encrypt_records`]); the live state and the store
    /// write use the plaintext the fold saw. An agent without a key gets a
    /// new one, stored by the transaction before its records
    /// ([`Item::Step::new_key`]) and held by the partition once it commits.
    /// A type that is not encrypted writes plaintext, also for an agent that
    /// has a key; the key is kept for reading.
    ///
    /// An allowed erase order steps to the agent's `Erased` record
    /// ([`Item::Step::erase`]): the transaction appends it, unencrypted,
    /// then deletes the agent's key and blanks its commands. Once it
    /// commits, the partition drops the key, the erased cell replaces the
    /// live one and is written to the store with the key id removed, and
    /// no call of the agent from this transaction is handed on. A command
    /// for an agent erased (live, or earlier in the batch) is dead-lettered
    /// before anything reads it ([`erased_dead`]), its agent's commands
    /// blanked again; nothing is journaled for it.
    ///
    /// A command for a quarantined agent ([`PartitionState::quarantined`])
    /// other than an erase order is dead-lettered in the same way, as
    /// [`key_missing_dead`] makes it, without blanking its agent's commands:
    /// nothing is journaled, no key is used or created, no blob fetched. An
    /// erase order of a quarantined agent is allowed (the agent has had a
    /// key) and processed as above; once it commits, the agent is no longer
    /// quarantined.
    ///
    /// The messages a step sends are commands of their targets
    /// ([`outgoing_commands`]), appended by the transaction after the step's
    /// outputs, so they are sent if and only if the step commits. A step
    /// one of whose messages cannot be sent is replaced by the rejection of
    /// its input ([`refuse`]), folded in its place. That tells the sender of
    /// an ask that it was rejected; if this message cannot be sent either,
    /// the rejection commits without it. A failed lookup of a target's
    /// partitions stops the runner with nothing committed.
    ///
    /// The transaction also puts, after its items, the snapshot of each of
    /// its agents that is due under the type's [`SnapshotPolicy`] and, under
    /// every policy, the erased marker of each agent it erases
    /// ([`snapshot_set`], [`fit_snapshots`]). They are built before it
    /// begins from the cells as they will be after it commits, so a
    /// snapshot covers the transaction's own records. With a policy it also
    /// puts the partition's watermark when it moved enough
    /// ([`snapshots::Tracker::writes`]). Once it commits, the covered agents
    /// are clean in the tracker and the store; an aborted or fenced
    /// transaction changes neither, and its retries put the same snapshots.
    ///
    /// With a policy, the forced pass runs first
    /// ([`Runner::snapshot_stragglers`]). The stragglers it returns are
    /// snapshotted in the transaction, built only once the transaction is
    /// about to begin (a batch that is a lone dead letter, or that ends
    /// [`Outcome::TooLarge`] before it begins, builds and offloads none of
    /// them; they stay dirty for the next unit): a straggler the batch
    /// steps from its cell as it will be after the commit, any other from
    /// its live cell, sealed with the key it holds or the one the
    /// transaction creates for it (for a dead letter); each agent has one
    /// snapshot in the transaction. After a blob store failure, in the pass
    /// or here, the store is not called again for snapshots of the batch.
    ///
    /// The transaction also snapshots agents marked at their eviction for
    /// idleness ([`PartitionState::snapshot_wanted`]), as many as leave it at
    /// most [`SNAPSHOT_UNIT_MAX`] with the stragglers, built at the same point
    /// from their stored cells without making them resident
    /// ([`wanted_set`]). Once it commits they are unmarked, those whose
    /// snapshot was not written included; if it does not, they stay marked.
    ///
    /// If storage refuses the transaction as holding a record over the size
    /// limit while it puts snapshots other than erased markers, or a
    /// watermark, it is tried once more without them (the erased markers
    /// stay): those agents stay dirty and are reported as
    /// [`Blocked::TooLarge`] ([`report_blocked`]), and the watermark is not
    /// written.
    ///
    /// Once it commits, the partition's wheel takes the timers and wait
    /// timeouts of every agent the batch stepped as their cells now hold
    /// them, those beyond its horizon left to a refill; an erased or quarantined agent holds none. A firing for an
    /// erased or quarantined agent (sent before it was) is dead-lettered as
    /// any other command for it.
    ///
    /// Returns [`Outcome::TooLarge`] after aborting the transaction if it
    /// holds a record over the size limit (without snapshots), or before
    /// beginning it if a payload is over the blob store's limit; nothing
    /// changed then.
    async fn process_batch(
        &mut self,
        commands_store: &str,
        commands: &[CommandRecord],
    ) -> Result<Outcome, RuntimeError> {
        let (Some(first), Some(last)) = (commands.first(), commands.last()) else {
            return Ok(Outcome::Committed);
        };
        let p = first.partition;
        if !self.owns(p, first.offset) {
            return Ok(Outcome::Committed);
        }
        // After one blob store failure the store is not called again for
        // snapshots in this batch, forced pass included: each call would be
        // retried with backoff.
        let mut failed = None;
        // May commit extra units, or find the partition fenced.
        let stragglers = self
            .snapshot_stragglers(p, first.offset, &mut failed)
            .await?;
        let named: Vec<AgentId> = commands
            .iter()
            .filter(|rec| partition_for(&rec.agent_id, self.config.partitions) == p)
            .map(|rec| AgentId::from(rec.agent_id.as_str()))
            .chain(stragglers.iter().cloned())
            .collect();
        self.activate(p, named).await?;
        let Some(part) = self.parts.get_mut(&p) else {
            return Ok(Outcome::Committed);
        };
        let cfg = &self.config;
        let next_offset = last.offset + 1;
        let mut working: HashMap<AgentId, AgentCell<A>> = HashMap::new();
        let mut items = Vec::with_capacity(commands.len());
        for rec in commands {
            if partition_for(&rec.agent_id, cfg.partitions) != p {
                items.push(Item::dead(
                    cfg,
                    rec.clone().into_dead(DeadReason::Misplaced),
                ));
                continue;
            }
            let agent_id = AgentId::from(rec.agent_id.as_str());
            let erased = current(&working, part, &agent_id)?.is_some_and(|cell| cell.erased);
            if erased {
                // Before anything reads the command: nothing is journaled
                // for an erased agent, no key is used or created, no blob
                // fetched.
                let dead = erased_dead(rec.clone().into_dead(DeadReason::Erased));
                items.push(Item::dead(cfg, dead));
                continue;
            }
            let quarantined = part.quarantined.contains(&agent_id);
            if quarantined && control(rec).as_deref() != Some(headers::CONTROL_ERASE) {
                // As for an erased agent: its key is missing, and a new
                // one would make its records unreadable for good.
                let dead = key_missing_dead(rec.clone().into_dead(DeadReason::KeyMissing));
                items.push(Item::dead(cfg, dead));
                continue;
            }
            let erasable = cfg.encrypted || quarantined || part.keys.contains_key(&rec.agent_id);
            let mut input = incoming(commands_store, rec, erasable);
            // A control command's and a firing's payload is discarded: the
            // blob it names is not fetched.
            let fetched = if is_firing(&input.kind)
                || matches!(
                    input.kind,
                    IncomingKind::Erase { .. } | IncomingKind::Regenerate { .. }
                ) {
                Fetched::Inline
            } else {
                command_blob(cfg, rec).await?
            };
            match fetched {
                Fetched::Inline => {}
                Fetched::Payload(payload) => input.payload = payload,
                Fetched::Dead(error) => {
                    tracing::warn!(
                        node_id = cfg.node_id,
                        agent_type = cfg.name,
                        partition = p,
                        offset = rec.offset,
                        %error,
                        "the payload a command names in the blob store cannot be fetched; dead-lettering the command"
                    );
                    items.push(Item::dead(
                        cfg,
                        rec.clone().into_dead(DeadReason::BlobMissing),
                    ));
                    continue;
                }
            }
            match crypt::open_command(&part.keys, rec, std::mem::take(&mut input.payload)) {
                Ok(opened) => {
                    input.payload = opened.payload;
                    input.reason = opened.reason;
                }
                Err(CommandRefusal::BadEncryption(fault)) => {
                    tracing::warn!(
                        node_id = cfg.node_id,
                        agent_type = cfg.name,
                        partition = p,
                        offset = rec.offset,
                        fault,
                        "a command's encryption is unusable; dead-lettering it without its payload"
                    );
                    let mut dead = rec.clone().into_dead(DeadReason::BadEncryption);
                    dead.headers.retain(|(name, _)| name != headers::REASON);
                    items.push(Item::dead(cfg, dead.without_payload()));
                    continue;
                }
            }
            let clock = cfg.clock.as_ref();
            let policy = cfg.conversation.as_ref();
            let mut took = Duration::ZERO;
            let mut folded = {
                let current = current(&working, part, &agent_id)?;
                // The input is kept: it is stepped again if it is refused.
                let stepped = input.clone();
                fold_step(current, |cell| {
                    let started = clock.monotonic();
                    let out = step_with(&agent_id, cell, stepped, policy);
                    took = clock.monotonic().saturating_sub(started);
                    out
                })
            };
            // At most two replacements: the last sends nothing.
            let mut commands = Vec::new();
            let mut refused = None;
            while let Ok(Ok((out, _))) = &folded {
                let reason = match outgoing_commands(cfg, &agent_id, &out.messages).await? {
                    Ok(sent) => {
                        commands = sent;
                        break;
                    }
                    Err(reason) => reason,
                };
                let reply = refused.is_none();
                let reason = *refused.get_or_insert(reason);
                // The cell before the step, as the step saw it.
                let current = current(&working, part, &agent_id)?;
                folded = fold_step(current, |cell| {
                    refuse(&agent_id, cell, &input, reason, reply)
                });
            }
            match folded {
                Ok(Ok((out, cell))) => {
                    observe_step(cfg, &agent_id, took);
                    // Only an allowed erase order folds an `Erased` record.
                    let erase = cell.erased;
                    working.insert(agent_id.clone(), cell);
                    items.push(Item::Step {
                        agent_id,
                        out,
                        commands,
                        new_key: None,
                        erase,
                    });
                }
                Ok(Err(source)) => {
                    return Err(RuntimeError::Replay {
                        agent_type: cfg.name.clone(),
                        partition: p,
                        agent: agent_id.to_string(),
                        source,
                    });
                }
                Err(_) => items.push(Item::dead(
                    cfg,
                    rec.clone().into_dead(DeadReason::AgentPanic),
                )),
            }
        }
        let mut items = match <[Item; 1]>::try_from(items) {
            Ok([Item::Dead { rec, .. }]) => {
                self.dead_letter(commands_store, rec).await?;
                return Ok(Outcome::Committed);
            }
            Ok(one) => Vec::from(one),
            Err(items) => items,
        };

        // The cells above were folded from plaintext; only the records to
        // append are encrypted, and the dead letters protected. An aborted
        // transaction leaves `part.keys` unchanged, and its retries reuse
        // these items, so the same key.
        let mut new_keys: HashMap<AgentId, AgentKey> = HashMap::new();
        for item in &mut items {
            match item {
                Item::Step {
                    agent_id,
                    out,
                    new_key,
                    erase,
                    ..
                } => {
                    // The `Erased` record is not encrypted (it has no
                    // payload), and an erase creates no key.
                    if !cfg.encrypted || out.journal.is_empty() || *erase {
                        continue;
                    }
                    let (key, created) = key_of(&part.keys, &mut new_keys, agent_id)?;
                    if created {
                        *new_key = Some(key.clone());
                    }
                    crypt::encrypt_records(&key, &mut out.journal)?;
                }
                Item::Dead { rec, new_key, .. } => {
                    *new_key =
                        protect_dead(cfg, &part.keys, &part.quarantined, &mut new_keys, rec)?;
                }
            }
        }

        // The cells above were folded from the full payloads; only the
        // records to append carry references (decision 038). The blobs are
        // stored before the transaction begins, so a committed record never
        // names a missing blob; an aborted one leaves an orphan.
        if let Some(store) = &cfg.blobs {
            for item in &mut items {
                let Item::Step { out, .. } = item else {
                    continue;
                };
                match blobs::offload(store.as_ref(), &cfg.blob_options, &mut out.journal).await {
                    Ok(()) => {}
                    Err(RuntimeError::Blob {
                        source: BlobError::TooLarge { .. },
                        ..
                    }) => return Ok(Outcome::TooLarge),
                    Err(e) => return Err(e),
                }
            }
            failpoint::hit("after_blob_put_before_commit");
        }

        // Built before the transaction begins, from the cells as they will
        // be after the commit; its retries reuse them. The stragglers of
        // the forced pass are built only here, once the unit is known to
        // be begun: a lone dead letter or a payload over the blob store's
        // limit above has built and offloaded none of them.
        // A straggler the batch steps is snapshotted from its working cell
        // (`snapshot_set`); the others from their live cells, sealed with
        // the key the agent holds or the one this unit creates for it (for
        // a dead letter): it holds that once the unit commits.
        let forced: HashSet<AgentId> = stragglers
            .iter()
            .filter(|agent_id| working.contains_key(*agent_id))
            .cloned()
            .collect();
        let mut snapshots = snapshot_set(cfg, p, part, &new_keys, &working, &items, &forced)?;
        for agent_id in &stragglers {
            if forced.contains(agent_id) {
                continue;
            }
            let Some(cell) = live(part, agent_id)? else {
                return Err(lost_cell(&part.store, agent_id).await);
            };
            let key = part
                .keys
                .get(agent_id.as_str())
                .or_else(|| new_keys.get(agent_id));
            let record = snapshots::build::<A>(&cfg.name, p, agent_id, cell, key)?;
            snapshots.push((agent_id.clone(), record));
        }
        // The agents evicted as idle, from their stored cells: none has a
        // step here, or it would have been activated and its mark dropped.
        let wanted = part.take_wanted(SNAPSHOT_UNIT_MAX - stragglers.len());
        snapshots.extend(wanted_set(cfg, p, part, &wanted).await?);
        let stragglers: HashSet<AgentId> = stragglers.into_iter().collect();
        let mut snapshots = fit_snapshots(cfg, p, part, snapshots, &stragglers, &mut failed).await;
        let mut covered: HashSet<AgentId> = snapshots
            .iter()
            .map(|(agent_id, _)| agent_id.clone())
            .collect();
        // Without a policy the stored watermark stays valid: every record
        // written since is above it.
        let mut watermark = cfg.snapshots.and_then(|policy| {
            let candidate = part.tracker.candidate(&covered);
            part.tracker
                .writes(candidate, policy.max_lag)
                .then_some(candidate)
        });

        failpoint::hit("before_txn_begin");
        // Read before the commit is issued, so it is no later than the
        // commit in storage: the start window of a `Queryable` call ordered
        // by this commit counts from here (decision 034). A new owner's
        // open is only known to follow the commit in storage, so a reading
        // taken after the commit returned could open a window that a slow
        // commit has already outlasted.
        let mut ordered_at = cfg.clock.monotonic();
        let mut result = commit(
            cfg,
            &part.writer,
            p,
            &items,
            &snapshots,
            watermark,
            next_offset,
        )
        .await;
        let snapshotting = snapshots.iter().any(|(_, record)| !record.erased);
        if matches!(result, Err(StorageError::RecordTooLarge))
            && (snapshotting || watermark.is_some())
        {
            // Storage may refuse a snapshot under a lower limit than the
            // one `fit` sees (a Kafka topic's own `max.message.bytes`): the
            // unit is tried once more without its snapshots and watermark,
            // before its commands are taken as too large. Erased markers
            // stay, the erase's unit writing its marker; they hold no state.
            let refused: Vec<(AgentId, Blocked)> = snapshots
                .iter()
                .filter(|(_, record)| !record.erased)
                .map(|(agent_id, _)| (agent_id.clone(), Blocked::TooLarge))
                .collect();
            report_blocked(cfg, p, part, &refused);
            snapshots.retain(|(_, record)| record.erased);
            covered = snapshots
                .iter()
                .map(|(agent_id, _)| agent_id.clone())
                .collect();
            watermark = None;
            ordered_at = cfg.clock.monotonic();
            result = commit(cfg, &part.writer, p, &items, &snapshots, None, next_offset).await;
        }
        let info = match result {
            Ok(info) => info,
            Err(StorageError::Fenced) => {
                self.mark_fenced(p).await;
                return Ok(Outcome::Committed);
            }
            Err(StorageError::RecordTooLarge) => return Ok(Outcome::TooLarge),
            Err(e) => return Err(e.into()),
        };
        failpoint::hit("after_commit_before_apply");
        // Also those whose snapshot was not written: the forced pass takes
        // and reports them once they are stragglers.
        for agent_id in &wanted {
            part.snapshot_wanted.remove(agent_id);
        }

        for item in &items {
            if let Item::Dead { rec, .. } = item {
                log_dead_lettered(cfg, commands_store, rec);
            }
        }
        // `commit_ops` reads only the agent id and seq of each record,
        // which encryption and offload leave as they are.
        let journal: Vec<&Envelope> = items
            .iter()
            .filter_map(|item| match item {
                Item::Step { out, .. } => Some(&out.journal),
                Item::Dead { .. } => None,
            })
            .flatten()
            .collect();
        // The agents this transaction erased: their keys were deleted after
        // any it stored, so none is held or recorded.
        let erased: Vec<AgentId> = items
            .iter()
            .filter_map(|item| match item {
                Item::Step {
                    agent_id,
                    erase: true,
                    ..
                } => Some(agent_id.clone()),
                _ => None,
            })
            .collect();
        new_keys.retain(|agent_id, _| !erased.contains(agent_id));
        let key_ids: Vec<(&AgentId, &str)> = new_keys
            .iter()
            .map(|(agent_id, key)| (agent_id, key.id()))
            .collect();
        let erased_ids: Vec<&AgentId> = erased.iter().collect();
        // The transaction's records as the tracker counts them: agent and
        // offset, in append order. Offsets that do not match the records
        // fail `commit_ops` below, which stops the runner.
        let records: Vec<(&AgentId, i64)> = items
            .iter()
            .filter_map(|item| match item {
                Item::Step { agent_id, out, .. } => {
                    Some(std::iter::repeat_n(agent_id, out.journal.len()))
                }
                Item::Dead { .. } => None,
            })
            .flatten()
            .zip(info.journal_offsets.iter().copied())
            .collect();
        // The covered agents end clean, also those with records in this
        // transaction; the store gets the tracker's values after it.
        part.tracker.committed(&records, &covered, watermark);
        let touched: BTreeSet<&AgentId> = records.iter().map(|(agent_id, _)| *agent_id).collect();
        let dirty: Vec<(&AgentId, Dirty)> = touched
            .into_iter()
            .filter_map(|agent_id| Some((agent_id, part.tracker.dirty(agent_id)?)))
            .collect();
        let covered: Vec<&AgentId> = snapshots.iter().map(|(agent_id, _)| agent_id).collect();
        let cells = working
            .iter()
            .map(|(agent_id, cell)| Ok((agent_id, live(part, agent_id)?, cell)))
            .collect::<Result<Vec<_>, RuntimeError>>()?;
        let Written { ops, sizes } = commit_ops::<A>(
            &cfg.name,
            cells,
            &journal,
            &info.journal_offsets,
            &key_ids,
            &erased_ids,
            SnapshotEntries {
                dirty: &dirty,
                covered: &covered,
                watermark,
            },
        )?;
        if !ops.is_empty() {
            part.store.run(move |store| store.write(ops)).await?;
        }
        part.keys.extend(
            new_keys
                .into_iter()
                .map(|(agent_id, key)| (agent_id.as_str().to_owned(), key)),
        );
        for agent_id in &erased {
            part.keys.remove(agent_id.as_str());
            part.quarantined.remove(agent_id);
        }
        for (agent_id, cell) in &working {
            let quarantined = part.quarantined.contains(agent_id);
            part.wheel.update(agent_id, cell, quarantined);
        }
        // Only now that the store holds them: a resident cell may be
        // evicted at any time. A cell without a size was not written, being
        // unchanged.
        let stepped: HashSet<AgentId> = working.keys().cloned().collect();
        let written = working.into_iter().filter_map(|(agent_id, cell)| {
            let size = *sizes.get(&agent_id)?;
            Some((agent_id, cell, size))
        });
        part.cells.written(written, cfg.clock.monotonic());
        self.passivate(p, &stepped);
        for item in items {
            if let Item::Step { agent_id, out, .. } = item {
                for message in &out.messages {
                    tracing::debug!(
                        agent = %agent_id,
                        target_type = message.to.agent_type,
                        seq = message.seq,
                        "message sent"
                    );
                }
                // A call of an agent erased later in this transaction is
                // not started.
                if erased.contains(&agent_id) {
                    continue;
                }
                for effect in out.effects {
                    let origin = Origin::Committed { at: ordered_at };
                    self.hand_off(&agent_id, p, effect, origin);
                }
            }
        }
        Ok(Outcome::Committed)
    }

    /// The forced pass of partition `p`, before a batch whose first command
    /// is at `first_offset`; nothing without a [`SnapshotPolicy`].
    ///
    /// Selects the partition's stragglers ([`snapshots::Tracker::stragglers`]
    /// under [`SnapshotPolicy::max_lag`]), oldest first. A quarantined
    /// straggler is not snapshotted, its cell being hollow: its erase
    /// releases it. The last [`SNAPSHOT_UNIT_MAX`] of the others are
    /// returned unbuilt, for the batch's unit to snapshot once it is known to
    /// commit ([`Runner::process_batch`]). A straggler the store holds no cell
    /// for stops the runner ([`lost_cell`]).
    ///
    /// The ones before them are committed first, chunk by chunk, in extra
    /// units of at most [`SNAPSHOT_UNIT_MAX`]: each chunk's agents are read
    /// from the partition's store if they are not resident, its snapshots
    /// built from the live cells, made to fit ([`fit`]; after a blob store
    /// failure, recorded in `failed`, the store is not called again in the
    /// pass) and committed with the watermark by the rule of a batch's unit
    /// and the command position `first_offset`, so the unit consumes no
    /// command; after each commit the tracker, then the partition's store,
    /// record it, and the partition's passivation policy evicts agents
    /// ([`Runner::passivate`]). Only one chunk's records are held at a time.
    ///
    /// A straggler not snapshotted stays dirty and is reported
    /// ([`report_blocked`]). A fenced extra unit marks the partition fenced
    /// and returns nothing. An extra unit storage refuses as too large leaves
    /// its agents dirty, reported as [`Blocked::TooLarge`], and ends the
    /// pass: nothing more is committed or returned for this batch.
    async fn snapshot_stragglers(
        &mut self,
        p: i32,
        first_offset: i64,
        failed: &mut Option<&'static str>,
    ) -> Result<Vec<AgentId>, RuntimeError> {
        let Some(policy) = self.config.snapshots else {
            return Ok(Vec::new());
        };
        let Some(part) = self.parts.get_mut(&p) else {
            return Ok(Vec::new());
        };
        let mut blocked = Vec::new();
        let mut ids = Vec::new();
        for agent_id in part.tracker.stragglers(policy.max_lag) {
            if part.quarantined.contains(&agent_id) {
                blocked.push((agent_id, Blocked::KeyMissing));
            } else {
                ids.push(agent_id);
            }
        }
        let rest = ids.split_off(ids.len().saturating_sub(SNAPSHOT_UNIT_MAX));
        let mut fenced = false;
        for chunk in ids.chunks(SNAPSHOT_UNIT_MAX) {
            self.activate(p, chunk.iter().cloned()).await?;
            let Some(part) = self.parts.get_mut(&p) else {
                return Ok(Vec::new());
            };
            let cfg = &self.config;
            let mut unit = Vec::with_capacity(chunk.len());
            for agent_id in chunk {
                let Some(cell) = live(part, agent_id)? else {
                    return Err(lost_cell(&part.store, agent_id).await);
                };
                let key = part.keys.get(agent_id.as_str());
                let record = snapshots::build::<A>(&cfg.name, p, agent_id, cell, key)?;
                match fit(cfg, agent_id, record, failed).await {
                    Fit::Fits(record) => unit.push((agent_id.clone(), record)),
                    Fit::TooLarge { .. } => blocked.push((agent_id.clone(), Blocked::TooLarge)),
                    Fit::BlobFailed(_) => {
                        blocked.push((agent_id.clone(), Blocked::BlobUnavailable));
                    }
                }
            }
            if unit.is_empty() {
                self.passivate(p, &HashSet::new());
                continue;
            }
            let covered: HashSet<AgentId> =
                unit.iter().map(|(agent_id, _)| agent_id.clone()).collect();
            let candidate = part.tracker.candidate(&covered);
            let watermark = part
                .tracker
                .writes(candidate, policy.max_lag)
                .then_some(candidate);
            match commit(cfg, &part.writer, p, &[], &unit, watermark, first_offset).await {
                Ok(_) => {}
                Err(StorageError::Fenced) => {
                    fenced = true;
                    break;
                }
                Err(StorageError::RecordTooLarge) => {
                    // Storage refused a snapshot `fit` let through (see
                    // `process_batch`): this unit's agents stay dirty, and
                    // the rest of the pass waits for the next batch.
                    blocked.extend(
                        unit.into_iter()
                            .map(|(agent_id, _)| (agent_id, Blocked::TooLarge)),
                    );
                    report_blocked(cfg, p, part, &blocked);
                    return Ok(Vec::new());
                }
                Err(e) => return Err(e.into()),
            }
            part.tracker.committed(&[], &covered, watermark);
            let covered: Vec<&AgentId> = unit.iter().map(|(agent_id, _)| agent_id).collect();
            let Written { ops, .. } = commit_ops::<A>(
                &cfg.name,
                [],
                &[],
                &[],
                &[],
                &[],
                SnapshotEntries {
                    dirty: &[],
                    covered: &covered,
                    watermark,
                },
            )?;
            part.store.run(move |store| store.write(ops)).await?;
            self.passivate(p, &HashSet::new());
        }
        if let Some(part) = self.parts.get_mut(&p) {
            report_blocked(&self.config, p, part, &blocked);
        }
        if fenced {
            self.mark_fenced(p).await;
            return Ok(Vec::new());
        }
        Ok(rest)
    }

    /// Writes `rec` to the dead letters and commits its offset, in one
    /// transaction; without its payload ([`DeadRecord::without_payload`]) if
    /// it is too large with it. The partition must be open. For an encrypted
    /// type the record is protected first ([`protect_dead`]); a key that
    /// creates is stored by the transaction, held by the partition once it
    /// commits and its id written to the partition's store. The transaction
    /// has no journal records and changes no agent, so the store is not
    /// written otherwise.
    ///
    /// A record whose key names an erased agent of the partition is written
    /// as [`erased_dead`] makes it, whatever its reason, and the agent's
    /// commands are blanked in the same transaction ([`blanks_commands`]).
    /// One whose key names a quarantined agent is written as
    /// [`key_missing_dead`] makes it, whatever its reason
    /// ([`protect_dead`]): no key is created for it.
    ///
    /// The agent the key names is read from the partition's store first if
    /// it is not resident; after the commit the partition's passivation
    /// policy evicts agents ([`Runner::passivate`]).
    async fn dead_letter(
        &mut self,
        commands_store: &str,
        rec: DeadRecord,
    ) -> Result<(), RuntimeError> {
        let p = rec.partition;
        let agent = rec
            .key
            .as_deref()
            .and_then(|key| std::str::from_utf8(key).ok())
            .map(AgentId::from);
        self.activate(p, agent.clone()).await?;
        let Some(part) = self.parts.get_mut(&p) else {
            return Ok(());
        };
        let cfg = &self.config;
        let next_offset = rec.offset + 1;
        // Rare path: the record is copied into each attempt's transaction.
        let mut rec = rec;
        if let Some(agent) = &agent
            && live(part, agent)?.is_some_and(|cell| cell.erased)
        {
            rec = erased_dead(rec);
        }
        let mut new_keys = HashMap::new();
        let new_key = protect_dead(cfg, &part.keys, &part.quarantined, &mut new_keys, &mut rec)?;
        let erase_commands = blanks_commands(cfg, &rec);
        let item = |rec: &DeadRecord| Item::Dead {
            rec: rec.clone(),
            new_key: new_key.clone(),
            erase_commands,
        };
        let mut result = commit(cfg, &part.writer, p, &[item(&rec)], &[], None, next_offset).await;
        if matches!(result, Err(StorageError::RecordTooLarge)) {
            // Too large even as a dead record (`commit` aborted it): write it
            // without its payload. If that is still too large, the node stops.
            rec = rec.without_payload();
            rec.headers.retain(|(name, _)| name != headers::DEAD_ENC);
            result = commit(cfg, &part.writer, p, &[item(&rec)], &[], None, next_offset).await;
        }
        match result {
            Ok(_) => {
                log_dead_lettered(cfg, commands_store, &rec);
                if !new_keys.is_empty() {
                    let key_ids: Vec<(&AgentId, &str)> =
                        new_keys.iter().map(|(a, k)| (a, k.id())).collect();
                    let Written { ops, .. } = commit_ops::<A>(
                        &cfg.name,
                        [],
                        &[],
                        &[],
                        &key_ids,
                        &[],
                        SnapshotEntries::default(),
                    )?;
                    part.store.run(move |store| store.write(ops)).await?;
                    part.keys.extend(
                        new_keys
                            .into_iter()
                            .map(|(agent_id, key)| (agent_id.as_str().to_owned(), key)),
                    );
                }
                self.passivate(p, &HashSet::new());
                Ok(())
            }
            Err(StorageError::Fenced) => {
                self.mark_fenced(p).await;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Makes the agents in `named` ready for a unit of work of partition `p`
    /// ([`PartitionState::activate`]); nothing if it is not held.
    async fn activate(
        &mut self,
        p: i32,
        named: impl IntoIterator<Item = AgentId>,
    ) -> Result<(), RuntimeError> {
        if let Some(part) = self.parts.get_mut(&p) {
            part.activate(&self.config, p, named).await?;
            self.observe_resident();
        }
        Ok(())
    }

    /// Evicts agents of partition `p` by its passivation policy
    /// ([`crate::resident::Resident::evict`]), those in `keep` last. Called
    /// only when the partition's store holds every resident cell as it is:
    /// after a unit's store write, or between units. The partition's share
    /// of [`Passivation::max_bytes`] is an equal part for each partition
    /// held now.
    ///
    /// With a [`SnapshotPolicy`], a dirty agent evicted as idle is marked for
    /// a snapshot in the partition's next units
    /// ([`PartitionState::snapshot_wanted`]), unless it is quarantined. This
    /// begins no unit itself.
    ///
    /// Counted in `truso_passivated_total` and logged without agent ids.
    fn passivate(&mut self, p: i32, keep: &HashSet<AgentId>) {
        let held = self.parts.len();
        let Some(part) = self.parts.get_mut(&p) else {
            return;
        };
        let cfg = &self.config;
        let now = cfg.clock.monotonic();
        let share = byte_share(part.cells.policy(), held);
        let evicted = part.cells.evict(now, keep, share);
        part.evicted
            .retain(|_, (at, _)| now.saturating_sub(*at) < THRASH_WINDOW);
        if !evicted.is_empty() {
            let (mut idle, mut count, mut bytes) = (0_u64, 0_u64, 0_u64);
            for (agent_id, reason) in evicted {
                match reason {
                    Reason::Idle => {
                        idle += 1;
                        if cfg.snapshots.is_some()
                            && part.tracker.dirty(&agent_id).is_some()
                            && !part.quarantined.contains(&agent_id)
                        {
                            part.snapshot_wanted.insert(agent_id);
                        }
                        continue;
                    }
                    Reason::Count => count += 1,
                    Reason::Bytes => bytes += 1,
                }
                part.evicted.insert(agent_id, (now, reason));
            }
            for (reason, n) in [
                (Reason::Idle, idle),
                (Reason::Count, count),
                (Reason::Bytes, bytes),
            ] {
                if n > 0 {
                    metrics::counter!(
                        "truso_passivated_total",
                        "agent_type" => cfg.name.clone(),
                        "reason" => reason.as_str()
                    )
                    .increment(n);
                }
            }
            tracing::debug!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition = p,
                idle,
                count,
                bytes,
                resident = part.cells.len(),
                resident_bytes = part.cells.bytes(),
                "agents passivated"
            );
        }
        self.observe_resident();
    }

    /// Evicts agents of every partition held ([`Runner::passivate`]), none
    /// kept. Called between units.
    fn passivate_all(&mut self) {
        let partitions: Vec<i32> = self.parts.keys().copied().collect();
        for p in partitions {
            self.passivate(p, &HashSet::new());
        }
    }

    /// Sets the gauges `truso_resident_agents` and `truso_resident_bytes`
    /// to what the partitions held have in memory.
    fn observe_resident(&self) {
        let (agents, bytes) = self.parts.values().fold((0, 0), |(agents, bytes), part| {
            (agents + part.cells.len(), bytes + part.cells.bytes())
        });
        let name = &self.config.name;
        metrics::gauge!("truso_resident_agents", "agent_type" => name.clone()).set(agents as f64);
        metrics::gauge!("truso_resident_bytes", "agent_type" => name.clone()).set(bytes as f64);
    }

    /// Drops partition `p`: its writer was fenced, so another node owns it
    /// now. Its writer is not re-created, which would fence the new owner,
    /// and its running calls are cancelled, except `AtMostOnce` tool calls,
    /// which finish and send their outcome: the new owner deals with them.
    ///
    /// A fence also follows a unit of work storage aborted because it was
    /// open too long, with no other owner. If the partition is neither revoked nor assigned
    /// again within [`FENCE_GRACE`], [`Runner::check_fences`] stops the
    /// runner (decision 029). The partition was open, so no revocation of it
    /// has been seen: this is logged as an error.
    async fn mark_fenced(&mut self, p: i32) {
        tracing::error!(
            node_id = self.config.node_id,
            agent_type = self.config.name,
            partition = p,
            "writer fenced (another node took the partition, or storage aborted a \
             unit of work open too long); this node no longer processes the partition, \
             and stops if it is not revoked or assigned again within {FENCE_GRACE:?}"
        );
        self.parts.remove(&p);
        self.observe_resident();
        self.fenced
            .entry(p)
            .or_insert(self.config.clock.monotonic());
        self.dispatcher.cancel_partition(p).await;
    }

    /// What the runner handles next, from [`next`] with the earliest fence
    /// deadline, due timer ([`Runner::timer_wake`]) or idle agent
    /// ([`Runner::idle_deadline`]) as its wake time; `None` once `stop` is
    /// true.
    ///
    /// The fence marks are checked only when [`next`] hands out
    /// [`Next::Wake`], which it does after any rebalance event already
    /// queued in `src`: a revocation that explains a fence is applied first,
    /// even if the grace ran out while a batch was processed. The wheels
    /// that want it are then refilled ([`Runner::refill_wheels`]), the due
    /// firings sent ([`Runner::fire_due`]) and every partition is
    /// passivated with no agent kept, so that none is left whose idle
    /// deadline has passed: it would wake the runner again at once.
    async fn poll(
        &mut self,
        src: &mut impl EventSource,
        batches: &mut Batches,
        stop: &mut watch::Receiver<bool>,
    ) -> Option<Result<Next, RuntimeError>> {
        let clock = Arc::clone(&self.config.clock);
        let wake = self
            .fence_deadline()
            .into_iter()
            .chain(self.timer_wake())
            .chain(self.idle_deadline())
            .min();
        let next = next(src, batches, clock.as_ref(), wake, stop).await?;
        if matches!(next, Ok(Next::Wake)) {
            if let Err(e) = self.check_fences() {
                return Some(Err(e));
            }
            if let Err(e) = self.refill_wheels().await {
                return Some(Err(e));
            }
            self.fire_due();
            self.passivate_all();
        }
        Some(next.map_err(RuntimeError::from))
    }

    /// When the wheel of an owned partition is next to be looked at
    /// ([`crate::timers::Wheel::next_wake`]), in [`Clock::monotonic`] time;
    /// `None` if none is. It follows from the clock's current readings, so
    /// it is recomputed at each poll.
    fn timer_wake(&self) -> Option<Duration> {
        let clock = self.config.clock.as_ref();
        let (now, mono) = (clock.now(), clock.monotonic());
        self.parts
            .values()
            .filter_map(|part| part.wheel.next_wake(now, mono))
            .min()
    }

    /// When the next resident agent of an owned partition becomes idle
    /// ([`crate::resident::Resident::idle_deadline`]), in
    /// [`Clock::monotonic`] time; `None` if none does.
    fn idle_deadline(&self) -> Option<Duration> {
        self.parts
            .values()
            .filter_map(|part| part.cells.idle_deadline())
            .min()
    }

    /// Refills the wheel of every owned partition that wants it on the
    /// node's clock ([`crate::timers::Wheel::refill_wanted`]) from its store
    /// ([`PartitionState::refill_wheel`]). Called before
    /// [`Runner::fire_due`], between units of work.
    async fn refill_wheels(&mut self) -> Result<(), RuntimeError> {
        let cfg = &self.config;
        for (p, part) in &mut self.parts {
            if !part.wheel.refill_wanted(cfg.clock.now()) {
                continue;
            }
            part.refill_wheel(cfg).await?;
            tracing::debug!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition = p,
                entries = part.wheel.len(),
                "timer wheel refilled"
            );
        }
        Ok(())
    }

    /// Sends the firings of every owned partition that are due on the
    /// node's clock ([`crate::timers::Wheel::take_due`]), each to its
    /// agent's partition ([`Dispatcher::fire`]). Logged by agent and due
    /// time, never by timer id.
    fn fire_due(&mut self) {
        let clock = self.config.clock.as_ref();
        let (now, mono) = (clock.now(), clock.monotonic());
        let mut partitions: Vec<i32> = self.parts.keys().copied().collect();
        partitions.sort_unstable();
        for p in partitions {
            let Some(part) = self.parts.get_mut(&p) else {
                continue;
            };
            for firing in part.wheel.take_due(now, mono) {
                tracing::debug!(
                    node_id = self.config.node_id,
                    agent_type = self.config.name,
                    partition = p,
                    agent = %firing.agent_id,
                    due = firing.due.as_millis(),
                    "timer or wait timeout due; sending its firing"
                );
                self.dispatcher.fire(p, firing);
            }
        }
    }

    /// Fails with [`RuntimeError::FencedWithoutTakeover`] if a partition was
    /// fenced [`FENCE_GRACE`] or longer ago and has been neither revoked nor
    /// assigned again since.
    fn check_fences(&self) -> Result<(), RuntimeError> {
        let now = self.config.clock.monotonic();
        let expired = self
            .fenced
            .iter()
            .filter(|&(_, &at)| now.saturating_sub(at) >= FENCE_GRACE)
            .map(|(&p, _)| p)
            .min();
        match expired {
            Some(partition) => Err(RuntimeError::FencedWithoutTakeover {
                agent_type: self.config.name.clone(),
                partition,
            }),
            None => Ok(()),
        }
    }

    /// When the earliest fence mark runs out, in [`Clock::monotonic`] time;
    /// `None` if no partition is fenced.
    fn fence_deadline(&self) -> Option<Duration> {
        self.fenced.values().min().map(|&at| at + FENCE_GRACE)
    }

    /// Clears the fence marks of `partitions`, assigned again: the group
    /// gave them back to this node, which opens them anew.
    fn unfence(&mut self, partitions: &[i32]) {
        for p in partitions {
            self.fenced.remove(p);
        }
    }

    /// Drops revoked partition `p`: its writer, its agents' state and its
    /// running calls, except `AtMostOnce` tool calls. Called between
    /// commands, so no transaction is open.
    async fn release(&mut self, p: i32) {
        self.parts.remove(&p);
        self.observe_resident();
        self.fenced.remove(&p);
        self.dispatcher.cancel_partition(p).await;
    }

    /// Hands on a durable effect of `agent_id`, journaled in partition
    /// `partition`, for execution, without waiting for it. Called for the
    /// effects of every committed step ([`Origin::Committed`]) and for the
    /// effects found pending at recovery ([`Origin::Recovered`]); a result
    /// goes back to `partition`.
    ///
    /// For an encrypted type the call captures its agent's key as the
    /// partition holds it now (for [`Origin::Recovered`], the key loaded at
    /// open), so its outcome is sealed. Every log line of a call of an
    /// encrypted type, with a key or not (an effect journaled before the
    /// type was encrypted), shows ids, kinds and sizes only: here the call
    /// id, the effect's kind and the request's size, not the effect. A type
    /// that is not encrypted hands on no key, also for an agent that has
    /// one, and logs as before.
    fn hand_off(
        &mut self,
        agent_id: &AgentId,
        partition: i32,
        effect: EffectRequest,
        origin: Origin,
    ) {
        let cfg = &self.config;
        let key = cfg
            .encrypted
            .then(|| self.parts.get(&partition)?.keys.get(agent_id.as_str()))
            .flatten()
            .cloned();
        let secrecy = Secrecy {
            key,
            hidden: cfg.encrypted,
        };
        if !cfg.encrypted {
            tracing::debug!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                agent = %agent_id,
                ?effect,
                ?origin,
                "dispatching effect"
            );
        } else if tracing::enabled!(tracing::Level::DEBUG) {
            // Measuring the request encodes it: only for a line written.
            let (kind, call_id, request_bytes) = match &effect {
                EffectRequest::Llm { call_id, request } => {
                    ("llm", call_id, JsonCodec::encode(request).map(|r| r.len()))
                }
                EffectRequest::Tool {
                    call_id, request, ..
                } => ("tool", call_id, JsonCodec::encode(request).map(|r| r.len())),
                EffectRequest::Regenerate {
                    call_id,
                    regeneration,
                } => (
                    "regenerate",
                    call_id,
                    JsonCodec::encode(regeneration).map(|r| r.len()),
                ),
            };
            tracing::debug!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                agent = %agent_id,
                %call_id,
                kind,
                request_bytes = request_bytes.ok(),
                ?origin,
                "dispatching effect"
            );
        }
        self.dispatcher
            .dispatch(agent_id, partition, effect, origin, secrecy);
    }
}

impl<A: Agent, W> PartitionState<A, W> {
    /// Starts a unit of work of this partition, `partition` of agent type
    /// `cfg`, on the agents in `named`: reads those not resident from the
    /// store, in one call. After it, each of them is resident or known not
    /// to exist yet, until the next unit starts. A store that fails, or a
    /// stored cell that does not decode ([`RuntimeError::StoredCell`]),
    /// fails it: the agent must not be stepped as a new one. None of them is
    /// marked for a snapshot ([`PartitionState::snapshot_wanted`]) any more.
    ///
    /// The agents read count in `truso_activated_total`, and the time the
    /// read took in `truso_activation_seconds`. Each one evicted for a limit
    /// less than [`THRASH_WINDOW`] ago counts in
    /// `truso_passivation_thrash_total`, with a warning that names the
    /// limit at most once per [`THRASH_WARN_EVERY`].
    async fn activate(
        &mut self,
        cfg: &RunnerConfig,
        partition: i32,
        named: impl IntoIterator<Item = AgentId>,
    ) -> Result<(), RuntimeError> {
        let started = cfg.clock.monotonic();
        // An agent in use is snapshotted by its count or as a straggler.
        let wanted = &mut self.snapshot_wanted;
        let named = named.into_iter().inspect(|agent_id| {
            wanted.remove(agent_id);
        });
        let unloaded = self.cells.begin(named, started);
        if unloaded.is_empty() {
            return Ok(());
        }
        let read = self
            .store
            .run(move |store| store.read_cells::<A>(&unloaded))
            .await?;
        let now = cfg.clock.monotonic();
        let (mut activated, mut thrashed) = (0_u64, 0_u64);
        let mut limit = None;
        for (agent_id, stored) in read {
            let Some((cell, bytes)) = stored else {
                self.cells.missing(agent_id);
                continue;
            };
            activated += 1;
            if let Some((at, reason)) = self.evicted.remove(&agent_id)
                && started.saturating_sub(at) < THRASH_WINDOW
            {
                thrashed += 1;
                limit.get_or_insert(reason.limit());
            }
            self.cells.loaded(agent_id, cell, bytes, now);
        }
        if activated == 0 {
            return Ok(());
        }
        metrics::counter!("truso_activated_total", "agent_type" => cfg.name.clone())
            .increment(activated);
        metrics::histogram!("truso_activation_seconds", "agent_type" => cfg.name.clone())
            .record(now.saturating_sub(started).as_secs_f64());
        tracing::debug!(
            node_id = cfg.node_id,
            agent_type = cfg.name,
            partition,
            activated,
            resident = self.cells.len(),
            "agents activated"
        );
        let Some(limit) = limit else {
            return Ok(());
        };
        metrics::counter!("truso_passivation_thrash_total", "agent_type" => cfg.name.clone())
            .increment(thrashed);
        let due = self
            .thrash_warned
            .is_none_or(|at| now.saturating_sub(at) >= THRASH_WARN_EVERY);
        if due {
            self.thrash_warned = Some(now);
            tracing::warn!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                limit,
                "agents are evicted and read back within a second; the limit is too small for \
                 the workload"
            );
        }
        Ok(())
    }

    /// The agents the next unit of work snapshots for their eviction: the
    /// first `max` marked ones ([`PartitionState::snapshot_wanted`]) in id
    /// order. They stay marked until the unit commits. A marked agent that is
    /// clean, quarantined or resident by now is passed over and unmarked.
    fn take_wanted(&mut self, max: usize) -> Vec<AgentId> {
        let (mut taken, mut stale) = (Vec::new(), Vec::new());
        for agent_id in &self.snapshot_wanted {
            if taken.len() == max {
                break;
            }
            let wanted = self.tracker.dirty(agent_id).is_some()
                && !self.quarantined.contains(agent_id)
                && !self.cells.contains(agent_id);
            let list = if wanted { &mut taken } else { &mut stale };
            list.push(agent_id.clone());
        }
        for agent_id in &stale {
            self.snapshot_wanted.remove(agent_id);
        }
        taken
    }
}

/// The error of a dirty agent `store` holds no cell for, which stops the
/// runner. It has journal records, so it had a cell: the store lost it.
/// Passed over, the agent would hold the watermark back for good. The store
/// is marked untrusted, so its next open rebuilds it from the journal and
/// does not fail here again.
async fn lost_cell(store: &BlockingStore, agent_id: &AgentId) -> RuntimeError {
    let reason = format!("dirty agent {agent_id} has no stored cell");
    let mark = reason.clone();
    match store.run(move |store| store.distrust(&mark)).await {
        Ok(()) => RuntimeError::Runner(reason),
        Err(e) => e,
    }
}

/// The cell of `agent_id` as of the last commit; `None` for an agent that
/// does not exist yet. Fails for one that is neither resident nor known not
/// to exist: taking it for a new agent would lose its state.
fn live<'a, A: Agent, W>(
    part: &'a PartitionState<A, W>,
    agent_id: &AgentId,
) -> Result<Option<&'a AgentCell<A>>, RuntimeError> {
    part.cells.current(agent_id).map_err(|NotActivated| {
        RuntimeError::Runner(format!(
            "agent {agent_id} was not activated before its step"
        ))
    })
}

/// The cell of `agent_id` as the next step of a unit sees it: its copy in
/// `working` if the unit stepped it before, else its [`live`] one.
fn current<'a, A: Agent, W>(
    working: &'a HashMap<AgentId, AgentCell<A>>,
    part: &'a PartitionState<A, W>,
    agent_id: &AgentId,
) -> Result<Option<&'a AgentCell<A>>, RuntimeError> {
    match working.get(agent_id) {
        Some(cell) => Ok(Some(cell)),
        None => live(part, agent_id),
    }
}

/// What to do with a command, given the state of its partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    /// The partition is open: process the command.
    Process,
    /// The partition's writer was fenced: another node owns it now.
    SkipFenced,
    /// The partition is not open, for example a command fetched before a
    /// revocation. A writer is created only on an `Assigned` event, never here:
    /// creating one would fence the partition's actual owner. The owner
    /// processes the command from its committed offset.
    SkipNotOwned,
}

/// Routes a command for a partition that is `open` and/or `fenced`.
fn route(open: bool, fenced: bool) -> Route {
    match (open, fenced) {
        (_, true) => Route::SkipFenced,
        (true, false) => Route::Process,
        (false, false) => Route::SkipNotOwned,
    }
}

/// Records a step's duration, and reports it if it was slow.
fn observe_step(cfg: &RunnerConfig, agent_id: &AgentId, took: Duration) {
    metrics::histogram!("truso_step_seconds", "agent_type" => cfg.name.clone())
        .record(took.as_secs_f64());
    if took > cfg.slow_handle {
        tracing::warn!(
            node_id = cfg.node_id,
            agent_type = cfg.name,
            agent = %agent_id,
            took_ms = took.as_secs_f64() * 1_000.0,
            threshold_ms = cfg.slow_handle.as_secs_f64() * 1_000.0,
            "slow handle"
        );
        metrics::counter!("truso_slow_handle_total").increment(1);
    }
}

/// Reports `rec` as dead-lettered by a committed transaction.
fn log_dead_lettered(cfg: &RunnerConfig, commands_store: &str, rec: &DeadRecord) {
    tracing::error!(
        node_id = cfg.node_id,
        agent_type = cfg.name,
        partition = rec.partition,
        reason = rec.reason.as_str(),
        source = format!("{commands_store}:{}:{}", rec.partition, rec.offset),
        truncated = rec.truncated,
        "command cannot be processed; dead-lettered"
    );
}

/// What the transaction of one command writes besides the command offset.
enum Item {
    /// A step's journal records and outputs.
    Step {
        /// The agent the step belongs to.
        agent_id: AgentId,
        /// The step.
        out: StepOutput,
        /// The step's messages as commands, in order: the target's agent
        /// type and partition, and the command.
        commands: Vec<(String, i32, NewCommand)>,
        /// The agent's key, new in this transaction: stored before the
        /// step's records.
        new_key: Option<AgentKey>,
        /// Whether the step erases its agent (its journal is the `Erased`
        /// record): the transaction also deletes the agent's key and blanks
        /// its commands.
        erase: bool,
    },
    /// A dead-lettered record.
    Dead {
        /// The record as written.
        rec: DeadRecord,
        /// The key of the agent its key names, new in this transaction
        /// (it sealed the record): stored before the record.
        new_key: Option<AgentKey>,
        /// Whether the transaction also blanks the command records of the
        /// agent the record's key names, in this partition
        /// ([`TxnWrite::erase_commands`]); see [`blanks_commands`].
        erase_commands: bool,
    },
}

impl Item {
    /// Dead letter `rec` of agent type `cfg`, with no new key, blanking the
    /// commands of its agent if [`blanks_commands`] says so.
    fn dead(cfg: &RunnerConfig, rec: DeadRecord) -> Item {
        Item::Dead {
            erase_commands: blanks_commands(cfg, &rec),
            rec,
            new_key: None,
        }
    }
}

/// Whether dead-lettering `rec` also blanks, in the same transaction, the
/// command records of the agent its key names in this partition: for a
/// command of an erased agent, so later sends do not keep plaintext; and
/// for a misplaced command of an encrypted type, so the partition it
/// landed in keeps no client payload that erase in the agent's home
/// partition cannot reach. A no-op on Kafka.
fn blanks_commands(cfg: &RunnerConfig, rec: &DeadRecord) -> bool {
    match rec.reason {
        DeadReason::Erased => true,
        DeadReason::Misplaced => cfg.encrypted,
        _ => false,
    }
}

/// `rec`, a command for an erased agent, as it is dead-lettered: reason
/// [`DeadReason::Erased`], without its payload and its `truso-reason`
/// header.
fn erased_dead(rec: DeadRecord) -> DeadRecord {
    stripped_dead(rec, DeadReason::Erased)
}

/// `rec`, a command for a quarantined agent, as it is dead-lettered:
/// reason [`DeadReason::KeyMissing`], without its payload and its
/// `truso-reason` header.
fn key_missing_dead(rec: DeadRecord) -> DeadRecord {
    stripped_dead(rec, DeadReason::KeyMissing)
}

/// `rec` with reason `reason`, without its payload and its `truso-reason`
/// header.
fn stripped_dead(rec: DeadRecord, reason: DeadReason) -> DeadRecord {
    let mut rec = DeadRecord { reason, ..rec }.without_payload();
    rec.headers.retain(|(name, _)| name != headers::REASON);
    rec
}

/// The key `agent_id` encrypts with: the one `keys` holds, else one created
/// earlier in this transaction (in `new_keys`), else a new one, added to
/// `new_keys`. The flag says whether it was created now.
fn key_of(
    keys: &AgentKeys,
    new_keys: &mut HashMap<AgentId, AgentKey>,
    agent_id: &AgentId,
) -> Result<(AgentKey, bool), RuntimeError> {
    if let Some(key) = keys.get(agent_id.as_str()).or(new_keys.get(agent_id)) {
        return Ok((key.clone(), false));
    }
    let key = AgentKey::generate()
        .map_err(|e| RuntimeError::Runner(format!("key of agent {agent_id}: {e}")))?;
    new_keys.insert(agent_id.clone(), key.clone());
    Ok((key, true))
}

/// Protects dead letter `rec` in this partition, whose agents' keys are
/// `keys`, whose quarantined agents are `quarantined` and the keys created
/// earlier in this transaction `new_keys`. Returns the key created for it,
/// if any, which is also added to `new_keys`. Every dead letter of a
/// partition passes here before it is written, and this is the only place
/// a dead letter gets a key.
///
/// A record whose key names a quarantined agent becomes what
/// [`key_missing_dead`] makes of it, whatever its reason (but
/// [`DeadReason::Erased`], which needs no key) and whatever
/// `cfg.encrypted`: its agent never gets a new key. Otherwise, a dead
/// letter of a type that is not encrypted is left as it is; of an
/// encrypted type (`cfg.encrypted`):
///
/// - [`DeadReason::Misplaced`], [`DeadReason::NoKey`] and
///   [`DeadReason::BadKey`]: written without its payload and its
///   `truso-reason` header. This partition holds no key for the agent (or
///   it names none) and must not create one.
/// - [`DeadReason::BadHeader`], [`DeadReason::TooLarge`],
///   [`DeadReason::AgentPanic`] and [`DeadReason::BlobMissing`]: the payload
///   is sealed with the key of the agent its key names
///   ([`crypt::seal_dead`]), created if the agent has none, and its
///   `truso-reason` headers (the sender's plaintext) are dropped. One whose
///   agent is of another partition (a record that did not decode, read
///   before its placement was checked) is treated as misplaced. An empty
///   payload needs no key. A record with a [`headers::ENC`] header is
///   sealed as an outcome only if [`crypt::open_command`] checked that
///   header: for [`DeadReason::AgentPanic`] and [`DeadReason::TooLarge`] it
///   is left as it is (but a reason header that is not sealed text); for
///   [`DeadReason::BadHeader`] and [`DeadReason::BlobMissing`] (read before
///   the check) it is written without its payload and reason headers.
/// - Any other reason: left as it is (already without payload).
fn protect_dead(
    cfg: &RunnerConfig,
    keys: &AgentKeys,
    quarantined: &HashSet<AgentId>,
    new_keys: &mut HashMap<AgentId, AgentKey>,
    rec: &mut DeadRecord,
) -> Result<Option<AgentKey>, RuntimeError> {
    // A command after the agent's erase in the same transaction stays
    // `erased`: the agent leaves the quarantine once that commits.
    let of_quarantined = rec.reason != DeadReason::Erased
        && rec
            .key
            .as_deref()
            .and_then(|key| std::str::from_utf8(key).ok())
            .is_some_and(|agent| quarantined.contains(&AgentId::from(agent)));
    if of_quarantined {
        // Rare path: a copy, as `dead_letter` makes per attempt anyway.
        *rec = key_missing_dead(rec.clone());
        return Ok(None);
    }
    if !cfg.encrypted {
        return Ok(None);
    }
    let strip = |rec: &mut DeadRecord| {
        let payload = std::mem::take(&mut rec.payload);
        rec.truncated = Some(rec.truncated.unwrap_or(payload.len()));
        rec.headers.retain(|(name, _)| name != headers::REASON);
    };
    match rec.reason {
        DeadReason::Misplaced | DeadReason::NoKey | DeadReason::BadKey => {
            strip(rec);
            Ok(None)
        }
        DeadReason::BadHeader
        | DeadReason::TooLarge
        | DeadReason::AgentPanic
        | DeadReason::BlobMissing => {
            let agent = rec
                .key
                .as_deref()
                .and_then(|key| std::str::from_utf8(key).ok())
                .filter(|agent| partition_for(agent, cfg.partitions) == rec.partition)
                .map(AgentId::from);
            let Some(agent) = agent else {
                strip(rec);
                return Ok(None);
            };
            let enc = rec.headers.iter().any(|(name, _)| name == headers::ENC);
            // `open_command` checked the `truso-enc` header of a command that
            // panicked or was too large; the source (bad header) and the
            // blob fetch (blob missing) come before it.
            let verified = matches!(rec.reason, DeadReason::AgentPanic | DeadReason::TooLarge);
            if enc && verified {
                // Sealed as an outcome; its reason is sealed text.
                rec.headers.retain(|(name, value)| {
                    name != headers::REASON
                        || std::str::from_utf8(value).is_ok_and(truso_crypt::is_sealed_text)
                });
                return Ok(None);
            }
            // Any reason header is the sender's plaintext.
            rec.headers.retain(|(name, _)| name != headers::REASON);
            if rec.payload.is_empty() {
                return Ok(None);
            }
            if enc {
                // An unchecked claim of being sealed: nothing to seal with.
                strip(rec);
                return Ok(None);
            }
            let (key, created) = key_of(keys, new_keys, &agent)?;
            crypt::seal_dead(&key, rec, agent.as_str())?;
            Ok(created.then_some(key))
        }
        DeadReason::Erased | DeadReason::KeyMissing | DeadReason::BadEncryption => Ok(None),
    }
}

/// Runs `step` on a copy of `current` (a new cell if there is none) and folds
/// the journal records it returns into the copy.
///
/// Agent code runs here: `apply` and the state's `Clone` and `Deserialize`
/// (`step_with` catches panics in `handle` itself). `current` is only read;
/// on a panic, the outer `Err`, the copy is dropped.
fn fold_step<A: Agent>(
    current: Option<&AgentCell<A>>,
    step: impl FnOnce(&AgentCell<A>) -> StepOutput,
) -> thread::Result<Result<(StepOutput, AgentCell<A>), ReplayError>> {
    panic::catch_unwind(AssertUnwindSafe(|| {
        let mut cell = current.cloned().unwrap_or_default();
        let out = step(&cell);
        for env in &out.journal {
            apply_journal(&mut cell, env)?;
        }
        Ok((out, cell))
    }))
}

/// The commands that carry `messages`, sent by `sender`, an agent of `cfg`'s
/// type, in order: each with its target's agent type and partition
/// ([`crate::targets::Targets`]). The inner `Err` says why the first message
/// that cannot be sent cannot: its target's type is not set up, or it is
/// too large ([`MESSAGE_HEADROOM`]). Before any lookup, a sender whose own
/// type name or id [`check_target`] refuses cannot send at all
/// ([`RejectReason::TargetInvalid`]): its messages would commit here and be
/// refused by their receivers ([`incoming`]). A failed lookup is the outer
/// one.
async fn outgoing_commands(
    cfg: &RunnerConfig,
    sender: &AgentId,
    messages: &[Outgoing],
) -> Result<Result<Vec<(String, i32, NewCommand)>, RejectReason>, StorageError> {
    if !messages.is_empty() && !check_target(&cfg.name, sender.as_str()) {
        return Ok(Err(RejectReason::TargetInvalid));
    }
    let mut commands = Vec::with_capacity(messages.len());
    for msg in messages {
        let to = &msg.to;
        let Some(count) = cfg.targets.partitions(&to.agent_type).await? else {
            return Ok(Err(RejectReason::UnknownTarget));
        };
        let size = to.id.len()
            + msg.body.len()
            + sender.as_str().len()
            + cfg.name.len()
            + to.agent_type.len()
            + MESSAGE_HEADROOM;
        if size > cfg.storage.max_record_bytes() {
            return Ok(Err(RejectReason::MessageTooLarge));
        }
        commands.push((
            to.agent_type.clone(),
            partition_for(&to.id, count),
            outgoing_command(cfg, sender, msg),
        ));
    }
    Ok(Ok(commands))
}

/// The command that carries `msg`, sent by `sender`, an agent of `cfg`'s
/// type: the body in plaintext, also if the sender's type is encrypted,
/// since the target holds no key of the sender's.
fn outgoing_command(cfg: &RunnerConfig, sender: &AgentId, msg: &Outgoing) -> NewCommand {
    let (kind, ask, outcome) = match &msg.what {
        OutgoingKind::Message => (headers::KIND_AGENT_MESSAGE, None, None),
        OutgoingKind::Ask(ask) => (headers::KIND_AGENT_MESSAGE, Some(ask), None),
        OutgoingKind::Reply(ask) => (
            headers::KIND_AGENT_REPLY,
            Some(ask),
            Some(headers::OUTCOME_ANSWERED),
        ),
        OutgoingKind::Rejected(ask) => (
            headers::KIND_AGENT_REPLY,
            Some(ask),
            Some(headers::OUTCOME_REJECTED),
        ),
    };
    let named = [
        (headers::KIND, Some(kind)),
        (headers::CODEC, Some(JsonCodec::NAME)),
        (headers::FROM_TYPE, Some(cfg.name.as_str())),
        (headers::FROM_ID, Some(sender.as_str())),
        (headers::ASK_ID, ask.map(|ask| ask.0.as_str())),
        (headers::REPLY_OUTCOME, outcome),
    ];
    NewCommand {
        agent_id: msg.to.id.clone(),
        payload: msg.body.clone(),
        headers: named
            .into_iter()
            .filter_map(|(name, value)| Some((name.to_owned(), value?.as_bytes().to_vec())))
            .collect(),
    }
}

/// How [`Runner::process_batch`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    /// The batch is done with: committed, or skipped because the partition
    /// is not (or no longer) this node's.
    Committed,
    /// Its transaction held a record over the size limit and was aborted,
    /// or a payload over the blob store's limit and was not begun.
    TooLarge,
}

/// Commits `items` of commands partition `partition`, then `snapshots` and
/// `watermark` if it is set, together with the command offset in one
/// transaction. On an abortable error the transaction is
/// aborted and retried with the same records, up to [`MAX_TXN_ATTEMPTS`]
/// attempts: they were computed from the live state, which an abort leaves
/// unchanged, so computing them again gives the same records. On
/// [`StorageError::RecordTooLarge`] it is aborted and the error returned.
/// Returns the offsets of the committed attempt's journal records.
async fn commit<W: TxnWrite>(
    cfg: &RunnerConfig,
    writer: &W,
    partition: i32,
    items: &[Item],
    snapshots: &[(AgentId, SnapshotRecord)],
    watermark: Option<i64>,
    next_offset: i64,
) -> Result<CommitInfo, StorageError> {
    let started = cfg.clock.monotonic();
    let result = commit_attempts(
        cfg,
        writer,
        partition,
        items,
        snapshots,
        watermark,
        next_offset,
    )
    .await;
    metrics::histogram!("truso_commit_seconds")
        .record(cfg.clock.monotonic().saturating_sub(started).as_secs_f64());
    // An extra unit of the forced pass holds no command.
    if !items.is_empty() {
        metrics::histogram!("truso_batch_commands").record(items.len() as f64);
    }
    result
}

/// The attempts of [`commit`].
async fn commit_attempts<W: TxnWrite>(
    cfg: &RunnerConfig,
    writer: &W,
    partition: i32,
    items: &[Item],
    snapshots: &[(AgentId, SnapshotRecord)],
    watermark: Option<i64>,
    next_offset: i64,
) -> Result<CommitInfo, StorageError> {
    let count = |dead: bool| {
        items
            .iter()
            .filter(|i| matches!(i, Item::Dead { .. }) == dead)
            .count()
    };
    let outputs: usize = items
        .iter()
        .map(|i| match i {
            Item::Step { out, .. } => out.outputs.len(),
            Item::Dead { .. } => 0,
        })
        .sum();
    let mut attempt = 1;
    loop {
        match transaction(writer, items, snapshots, watermark, next_offset).await {
            Err(StorageError::Abortable(reason)) => {
                writer.abort().await?;
                if attempt == MAX_TXN_ATTEMPTS {
                    return Err(StorageError::Fatal(format!(
                        "transaction aborted {attempt} times, last: {reason}"
                    )));
                }
                tracing::warn!(
                    node_id = cfg.node_id,
                    agent_type = cfg.name,
                    partition,
                    offset = next_offset - 1,
                    commands = items.len(),
                    attempt,
                    %reason,
                    "transaction aborted; retrying"
                );
                tokio::time::sleep(RETRY_BACKOFF * attempt).await;
                attempt += 1;
            }
            Err(StorageError::RecordTooLarge) => {
                writer.abort().await?;
                return Err(StorageError::RecordTooLarge);
            }
            Ok(info) => {
                tracing::debug!(
                    node_id = cfg.node_id,
                    agent_type = cfg.name,
                    partition,
                    offset = next_offset - 1,
                    commands = items.len(),
                    steps = count(false),
                    dead = count(true),
                    outputs,
                    snapshots = snapshots.len(),
                    watermark,
                    "transaction committed"
                );
                return Ok(info);
            }
            other => return other,
        }
    }
}

/// One attempt at a transaction of `items`, `snapshots` and `watermark`.
async fn transaction<W: TxnWrite>(
    writer: &W,
    items: &[Item],
    snapshots: &[(AgentId, SnapshotRecord)],
    watermark: Option<i64>,
    next_offset: i64,
) -> Result<CommitInfo, StorageError> {
    writer.begin()?;
    for item in items {
        match item {
            Item::Step {
                agent_id,
                out,
                commands,
                new_key,
                erase,
            } => {
                if let Some(key) = new_key {
                    writer.put_key(agent_id.as_str(), key)?;
                }
                for env in &out.journal {
                    writer.append_journal(env)?;
                }
                for output in &out.outputs {
                    writer.append_output(agent_id.as_str(), output)?;
                }
                for (agent_type, partition, cmd) in commands {
                    writer.append_command(agent_type, *partition, cmd)?;
                }
                if *erase {
                    writer.delete_key(agent_id.as_str())?;
                    writer.erase_commands(agent_id.as_str())?;
                }
            }
            Item::Dead {
                rec,
                new_key,
                erase_commands,
            } => {
                // `protect_dead` creates a key only for a UTF-8 record key,
                // and `blanks_commands` holds only for a decoded command.
                let agent_id = || {
                    rec.key
                        .as_deref()
                        .and_then(|k| std::str::from_utf8(k).ok())
                        .ok_or_else(|| StorageError::Fatal("a dead letter names no agent".into()))
                };
                if let Some(key) = new_key {
                    writer.put_key(agent_id()?, key)?;
                }
                writer.append_dead(rec)?;
                if *erase_commands {
                    writer.erase_commands(agent_id()?)?;
                }
            }
        }
    }
    for (agent_id, record) in snapshots {
        writer.put_snapshot(agent_id.as_str(), record)?;
    }
    if let Some(offset) = watermark {
        writer.put_watermark(offset)?;
    }
    failpoint::hit("after_send_before_commit");
    let erasing = items
        .iter()
        .any(|item| matches!(item, Item::Step { erase: true, .. }));
    if erasing {
        failpoint::hit("erase_before_commit");
    }
    let snapshotting = !snapshots.is_empty();
    if snapshotting {
        failpoint::hit("snapshot_before_commit");
    }
    let committed = writer.commit(next_offset).await;
    if erasing && committed.is_ok() {
        failpoint::hit("erase_after_commit");
    }
    if snapshotting && committed.is_ok() {
        failpoint::hit("snapshot_after_commit");
    }
    committed
}

/// The snapshots a transaction of `items` in partition `partition`, whose
/// state as of the last commit is `part`, writes; built before it begins
/// from `working`, the cells as they will be after it commits
/// ([`snapshots::build`]). [`fit_snapshots`] then makes them fit.
///
/// The agents snapshotted are, in the order of their first step in
/// `items`: with a policy, those whose count of uncovered records reaches
/// [`SnapshotPolicy::every`] with the records of their steps
/// ([`snapshots::Tracker::due`]), and those in `forced`, stragglers of the
/// forced pass; and under every policy, each agent the
/// transaction erases, whose snapshot is its erased marker. A quarantined
/// agent is never snapshotted for its count, its cell not holding what its
/// journal does; once erased, it gets the marker. A snapshot is sealed with
/// the agent's key (in `part.keys`, or created in this transaction, in
/// `new_keys`) if it holds one.
fn snapshot_set<A: Agent, W>(
    cfg: &RunnerConfig,
    partition: i32,
    part: &PartitionState<A, W>,
    new_keys: &HashMap<AgentId, AgentKey>,
    working: &HashMap<AgentId, AgentCell<A>>,
    items: &[Item],
    forced: &HashSet<AgentId>,
) -> Result<Vec<(AgentId, SnapshotRecord)>, RuntimeError> {
    // Each agent with a step, once, with the records of its steps.
    let mut unit: Vec<(&AgentId, u32)> = Vec::new();
    let mut position: HashMap<&AgentId, usize> = HashMap::new();
    for item in items {
        let Item::Step { agent_id, out, .. } = item else {
            continue;
        };
        let records = u32::try_from(out.journal.len()).unwrap_or(u32::MAX);
        match position.get(agent_id) {
            Some(&at) => unit[at].1 = unit[at].1.saturating_add(records),
            None => {
                position.insert(agent_id, unit.len());
                unit.push((agent_id, records));
            }
        }
    }
    let due: HashSet<AgentId> = match cfg.snapshots {
        Some(policy) => part.tracker.due(policy.every, &unit).into_iter().collect(),
        None => HashSet::new(),
    };
    let mut snapshots = Vec::new();
    for (agent_id, _) in unit {
        let Some(cell) = working.get(agent_id) else {
            continue;
        };
        // A working cell is erased only by an erase in this transaction.
        let wanted = due.contains(agent_id) || forced.contains(agent_id);
        let chosen = cell.erased || (wanted && !part.quarantined.contains(agent_id));
        if !chosen {
            continue;
        }
        let key = part
            .keys
            .get(agent_id.as_str())
            .or_else(|| new_keys.get(agent_id));
        let record = snapshots::build::<A>(&cfg.name, partition, agent_id, cell, key)?;
        snapshots.push((agent_id.clone(), record));
    }
    Ok(snapshots)
}

/// The snapshots of `wanted`, agents of partition `partition` that are
/// dirty and not resident, built from the cells its store holds without
/// decoding their state ([`snapshots::build_stored`]) and sealed with the
/// key the partition holds for each. [`fit_snapshots`] then makes them fit.
///
/// Stored bytes that cannot be read, or an agent without a stored cell
/// ([`lost_cell`]), mark the store untrusted and fail it.
async fn wanted_set<A: Agent, W>(
    cfg: &RunnerConfig,
    partition: i32,
    part: &mut PartitionState<A, W>,
    wanted: &[AgentId],
) -> Result<Vec<(AgentId, SnapshotRecord)>, RuntimeError> {
    if wanted.is_empty() {
        return Ok(Vec::new());
    }
    let agents = wanted.to_vec();
    let read = part.store.run(move |store| store.read_raw(&agents)).await?;
    if read.len() < wanted.len() {
        let found: HashSet<&AgentId> = read.iter().map(|(agent_id, _)| agent_id).collect();
        if let Some(lost) = wanted.iter().find(|agent_id| !found.contains(agent_id)) {
            return Err(lost_cell(&part.store, lost).await);
        }
    }
    let mut snapshots = Vec::with_capacity(read.len());
    for (agent_id, stored) in read {
        let key = part.keys.get(agent_id.as_str());
        match snapshots::build_stored::<A>(&cfg.name, partition, &agent_id, stored, key) {
            Ok(record) => snapshots.push((agent_id, record)),
            Err(e) => {
                // Its text holds no content.
                let mark = e.to_string();
                part.store.run(move |store| store.distrust(&mark)).await?;
                return Err(e);
            }
        }
    }
    Ok(snapshots)
}

/// What [`fit`] made of a snapshot.
enum Fit {
    /// The record as it is written.
    Fits(SnapshotRecord),
    /// Its agent id and record, `size` bytes, are longer than `limit`.
    TooLarge {
        /// The agent id's and the encoded record's length.
        size: usize,
        /// [`Storage::max_record_bytes`] less [`SNAPSHOT_HEADROOM`].
        limit: usize,
    },
    /// The blob store failed, with an error of this kind
    /// ([`blob_failure`]), other than [`BlobError::TooLarge`].
    BlobFailed(&'static str),
}

/// `record`, the snapshot of `agent_id`, as it is written: moved to the
/// blob store if there is one and it is over the threshold
/// ([`snapshots::offload`]), a sealed one as its ciphertext. It is not
/// written if the blob store fails (other than with
/// [`BlobError::TooLarge`], which leaves the payload in the record), or if
/// the agent id and the encoded record are longer than
/// [`Storage::max_record_bytes`] less [`SNAPSHOT_HEADROOM`]: storage sizes
/// a record's key and value.
///
/// `failed` is the kind of the first blob store failure of the pass or
/// unit this record belongs to, if any: once set, a record that needs
/// offloading is not offered to the store (whose every failed call is
/// retried with backoff) and gives [`Fit::BlobFailed`] with that kind. A
/// failure here sets it.
async fn fit(
    cfg: &RunnerConfig,
    agent_id: &AgentId,
    mut record: SnapshotRecord,
    failed: &mut Option<&'static str>,
) -> Fit {
    if let Some(store) = &cfg.blobs {
        let offloads = record.blob.is_none() && record.payload.len() > cfg.blob_options.threshold;
        if let (true, Some(kind)) = (offloads, *failed) {
            return Fit::BlobFailed(kind);
        }
        match snapshots::offload(store.as_ref(), &cfg.blob_options, agent_id, &mut record).await {
            Ok(()) => {}
            // Over the blob store's own limit: the payload stays, and the
            // size check below decides.
            Err(BlobError::TooLarge { .. }) => {}
            Err(error) => {
                let kind = blob_failure(&error);
                *failed = Some(kind);
                return Fit::BlobFailed(kind);
            }
        }
    }
    let limit = cfg
        .storage
        .max_record_bytes()
        .saturating_sub(SNAPSHOT_HEADROOM);
    let size = agent_id.as_str().len() + record.encode().len();
    if size > limit {
        return Fit::TooLarge { size, limit };
    }
    Fit::Fits(record)
}

/// The kind of `error`, for a log line: its variant, never its message.
fn blob_failure(error: &BlobError) -> &'static str {
    match error {
        BlobError::NotFound { .. } => "not_found",
        BlobError::Corrupt { .. } => "corrupt",
        BlobError::TooLarge { .. } => "too_large",
        BlobError::InvalidRef(_) => "invalid_ref",
        BlobError::Unavailable(_) => "unavailable",
        BlobError::Config(_) => "config",
    }
}

/// `snapshots`, of agents of partition `partition` whose state as of the
/// last commit is `part`, as they are written ([`fit`]); `failed` as there,
/// shared with the forced pass that ran before. A snapshot that does not
/// fit is left out and its agent stays dirty; neither the transaction nor
/// the batch fails for it. A straggler of the forced pass (in
/// `stragglers`) is then reported as the pass reports one
/// ([`report_blocked`]); for any other agent a warning names it and the
/// size or the blob store's failure kind.
async fn fit_snapshots<A: Agent, W>(
    cfg: &RunnerConfig,
    partition: i32,
    part: &mut PartitionState<A, W>,
    snapshots: Vec<(AgentId, SnapshotRecord)>,
    stragglers: &HashSet<AgentId>,
    failed: &mut Option<&'static str>,
) -> Vec<(AgentId, SnapshotRecord)> {
    let mut fitted = Vec::with_capacity(snapshots.len());
    let mut blocked = Vec::new();
    for (agent_id, record) in snapshots {
        match fit(cfg, &agent_id, record, failed).await {
            Fit::Fits(record) => fitted.push((agent_id, record)),
            Fit::TooLarge { .. } if stragglers.contains(&agent_id) => {
                blocked.push((agent_id, Blocked::TooLarge));
            }
            Fit::BlobFailed(_) if stragglers.contains(&agent_id) => {
                blocked.push((agent_id, Blocked::BlobUnavailable));
            }
            Fit::TooLarge { size, limit } => tracing::warn!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                agent = %agent_id,
                size,
                limit,
                "snapshot is over the record size limit; it is not written and the agent stays dirty"
            ),
            Fit::BlobFailed(failure) => tracing::warn!(
                node_id = cfg.node_id,
                agent_type = cfg.name,
                partition,
                agent = %agent_id,
                failure,
                "snapshot could not be stored in the blob store; it is not written and the agent stays dirty"
            ),
        }
    }
    if !blocked.is_empty() {
        report_blocked(cfg, partition, part, &blocked);
    }
    fitted
}

/// Why a straggler's snapshot, or one storage refused, was not written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Blocked {
    /// The agent is quarantined: its key is missing.
    KeyMissing,
    /// The snapshot is over the record size limit, or storage refused it
    /// as too large.
    TooLarge,
    /// The blob store failed.
    BlobUnavailable,
}

impl Blocked {
    /// The `reason` label of `truso_snapshot_blocked_total`.
    fn reason(self) -> &'static str {
        match self {
            Blocked::KeyMissing => "key_missing",
            Blocked::TooLarge => "too_large",
            Blocked::BlobUnavailable => "blob_unavailable",
        }
    }
}

/// Reports the agents of partition `partition` whose snapshot was not
/// written, `blocked`: stragglers the forced pass could not snapshot, and
/// agents whose snapshot storage refused as too large. Each increments
/// `truso_snapshot_blocked_total` (labels `agent_type` and `reason`), and
/// is named in a warning with its dirty offset and lag unless one was
/// written for it less than [`BLOCKED_WARN_EVERY`] ago by `cfg.clock`. The
/// times of the warnings are kept in `part` for agents still blocked or
/// warned about within that time.
fn report_blocked<A: Agent, W>(
    cfg: &RunnerConfig,
    partition: i32,
    part: &mut PartitionState<A, W>,
    blocked: &[(AgentId, Blocked)],
) {
    let now = cfg.clock.monotonic();
    let head = part.tracker.head();
    for (agent_id, why) in blocked {
        let reason = why.reason();
        metrics::counter!(
            "truso_snapshot_blocked_total",
            "agent_type" => cfg.name.clone(),
            "reason" => reason
        )
        .increment(1);
        let due = part
            .blocked_warned
            .get(agent_id)
            .is_none_or(|&at| now.saturating_sub(at) >= BLOCKED_WARN_EVERY);
        if !due {
            continue;
        }
        part.blocked_warned.insert(agent_id.clone(), now);
        let dirty_offset = part.tracker.dirty(agent_id).map(|d| d.offset);
        tracing::warn!(
            node_id = cfg.node_id,
            agent_type = cfg.name,
            partition,
            agent = %agent_id,
            dirty_offset,
            lag = dirty_offset.map(|offset| head - offset),
            reason,
            "snapshot cannot be written; the agent stays dirty and holds the watermark back"
        );
    }
    let still: HashSet<&AgentId> = blocked.iter().map(|(agent_id, _)| agent_id).collect();
    part.blocked_warned.retain(|agent_id, at| {
        now.saturating_sub(*at) < BLOCKED_WARN_EVERY || still.contains(agent_id)
    });
}

/// What [`command_blob`] found.
enum Fetched {
    /// The command has no `truso-blob` header: its payload is in the record.
    Inline,
    /// The payload the command's `truso-blob` header names.
    Payload(Vec<u8>),
    /// The command's `truso-blob` header names no payload that can be
    /// fetched, for this reason: it is dead-lettered.
    Dead(BlobError),
}

/// Fetches the payload `rec`'s [`headers::BLOB`] header names, if it has
/// one, from the node's blob store (decision 038). A header that is not a
/// valid reference, a missing or corrupt blob, and a header on a node
/// without a blob store give [`Fetched::Dead`]. A blob store that stays
/// unavailable through [`blobs::MAX_BLOB_ATTEMPTS`] attempts, or is
/// misconfigured, fails with [`RuntimeError::CommandBlob`]: the node stops
/// rather than dead-letter a command it could process later.
async fn command_blob(cfg: &RunnerConfig, rec: &CommandRecord) -> Result<Fetched, RuntimeError> {
    let blob = match blobs::command_ref(rec) {
        None => return Ok(Fetched::Inline),
        Some(Ok(blob)) => blob,
        Some(Err(error)) => return Ok(Fetched::Dead(error)),
    };
    let Some(store) = &cfg.blobs else {
        return Ok(Fetched::Dead(BlobError::Config(
            "no blob store is configured on this node".to_owned(),
        )));
    };
    let stalled = format!("command {}:{}", rec.partition, rec.offset);
    match blobs::fetch(store.as_ref(), &blob, &stalled).await {
        Ok(payload) => Ok(Fetched::Payload(payload)),
        Err(source @ (BlobError::Unavailable(_) | BlobError::Config(_))) => {
            Err(RuntimeError::CommandBlob {
                agent_type: cfg.name.clone(),
                partition: rec.partition,
                offset: rec.offset,
                source,
            })
        }
        Err(error) => Ok(Fetched::Dead(error)),
    }
}

/// Decodes a command record into the input of `step`.
///
/// `truso-kind = llm_result` becomes an LLM result with codec `json`, and
/// `llm_failed` an LLM failure with codec `text` (its payload is empty),
/// whatever the codec header says. `tool_result` becomes
/// a tool result with codec `json`; `tool_failed`, `tool_unknown`,
/// `tool_rejected` and `tool_retry` become tool outcomes with codec `text`
/// (their payload is empty), whatever the codec header says.
/// `timer_fired` becomes [`IncomingKind::TimerFired`] with the id of the
/// last [`headers::TIMER_ID`] header and the due time of the last
/// [`headers::DUE`] header, and `wait_timed_out`
/// [`IncomingKind::WaitTimedOut`] with the last [`headers::WAIT_ID`] and
/// [`headers::DUE`]; both with codec `text` and an empty payload, whatever
/// the record holds. `human_input` becomes [`IncomingKind::HumanInput`] with
/// the last [`headers::WAIT_ID`], with codec `json` whatever the codec header
/// says. `agent_message` becomes [`IncomingKind::Message`] and `agent_reply`
/// [`IncomingKind::Reply`], from the agent the last [`headers::FROM_TYPE`] and
/// [`headers::FROM_ID`] name, with the last [`headers::ASK_ID`] (which a
/// message may lack) and, for a reply, [`headers::REPLY_OUTCOME`]; both with
/// codec `json` whatever the codec header says. One of these five whose
/// header is missing, not UTF-8 or invalid (a due time that is not a decimal
/// `i64`, a sender [`check_target`] refuses, an ask id [`ask_id`] refuses,
/// an outcome that is neither value) becomes [`IncomingKind::Unknown`] naming
/// its kind. Any other kind than these and `command` becomes
/// [`IncomingKind::Unknown`], which `step` journals as rejected.
///
/// The last [`headers::CONTROL`] header, if any, decides over the kind:
/// value `erase` becomes [`IncomingKind::Erase`], allowed if `erasable`,
/// and `regenerate` [`IncomingKind::Regenerate`] naming the summariser of
/// the last [`headers::GENERATOR`] header (none if it is absent or empty),
/// both with an empty payload whatever the record holds; any other value
/// [`IncomingKind::Unknown`] `control:<value>`.
fn incoming(commands_store: &str, rec: &CommandRecord, erasable: bool) -> Incoming {
    let text = || TEXT_CODEC.to_owned();
    let (kind, codec) = match rec.kind.as_str() {
        headers::KIND_COMMAND => (IncomingKind::Command, rec.codec.clone()),
        headers::KIND_LLM_RESULT => (IncomingKind::LlmResult, JsonCodec::NAME.to_owned()),
        headers::KIND_LLM_FAILED => (IncomingKind::LlmFailed, text()),
        headers::KIND_TOOL_RESULT => (IncomingKind::ToolResult, JsonCodec::NAME.to_owned()),
        headers::KIND_TOOL_FAILED => (IncomingKind::ToolFailed, text()),
        headers::KIND_TOOL_UNKNOWN => (IncomingKind::ToolUnknown, text()),
        headers::KIND_TOOL_REJECTED => (IncomingKind::ToolRejected, text()),
        headers::KIND_TOOL_RETRY => (
            IncomingKind::ToolRetry {
                ordinal: retry_ordinal(rec),
            },
            text(),
        ),
        headers::KIND_TIMER_FIRED => {
            let fired = utf8_header(rec, headers::TIMER_ID)
                .zip(due(rec))
                .map(|(id, due)| IncomingKind::TimerFired { id, due });
            (fired.unwrap_or_else(|| unknown(rec)), text())
        }
        headers::KIND_WAIT_TIMED_OUT => {
            let timed_out = utf8_header(rec, headers::WAIT_ID)
                .zip(due(rec))
                .map(|(wait, due)| IncomingKind::WaitTimedOut {
                    wait: WaitId(wait),
                    due,
                });
            (timed_out.unwrap_or_else(|| unknown(rec)), text())
        }
        headers::KIND_HUMAN_INPUT => {
            let reply = utf8_header(rec, headers::WAIT_ID)
                .map(|wait| IncomingKind::HumanInput { wait: WaitId(wait) });
            (
                reply.unwrap_or_else(|| unknown(rec)),
                JsonCodec::NAME.to_owned(),
            )
        }
        headers::KIND_AGENT_MESSAGE => (
            agent_message(rec).unwrap_or_else(|| unknown(rec)),
            JsonCodec::NAME.to_owned(),
        ),
        headers::KIND_AGENT_REPLY => (
            agent_reply(rec).unwrap_or_else(|| unknown(rec)),
            JsonCodec::NAME.to_owned(),
        ),
        _ => (unknown(rec), rec.codec.clone()),
    };
    let (kind, payload) = match control(rec).as_deref() {
        // A firing carries nothing but its headers.
        None if is_firing(&kind) => (kind, Vec::new()),
        None => (kind, rec.payload.clone()),
        Some(headers::CONTROL_ERASE) => (IncomingKind::Erase { allowed: erasable }, Vec::new()),
        Some(headers::CONTROL_REGENERATE) => {
            let generator = last_header(rec, headers::GENERATOR)
                .filter(|name| !name.is_empty())
                .map(Cow::into_owned);
            (IncomingKind::Regenerate { generator }, Vec::new())
        }
        Some(other) => (
            IncomingKind::Unknown(format!("control:{other}")),
            rec.payload.clone(),
        ),
    };
    Incoming {
        kind,
        payload,
        codec,
        call_id: rec.call_id.as_deref().map(CallId::from),
        command_id: rec.command_id.clone(),
        reason: rec.reason.clone(),
        cause: Cause {
            topic: commands_store.to_owned(),
            partition: rec.partition,
            offset: rec.offset,
        },
        timestamp: Timestamp::from_millis(rec.timestamp_ms),
    }
}

/// [`IncomingKind::Unknown`] naming `rec`'s kind.
fn unknown(rec: &CommandRecord) -> IncomingKind {
    IncomingKind::Unknown(rec.kind.clone())
}

/// The message `rec` carries; `None` if a header it needs is missing or one
/// is invalid.
fn agent_message(rec: &CommandRecord) -> Option<IncomingKind> {
    let asks = rec.headers.iter().any(|(k, _)| k == headers::ASK_ID);
    Some(IncomingKind::Message {
        from: sender(rec)?,
        ask: if asks { Some(ask_id(rec)?) } else { None },
    })
}

/// The reply `rec` carries; `None` if a header it needs is missing or
/// invalid.
fn agent_reply(rec: &CommandRecord) -> Option<IncomingKind> {
    Some(IncomingKind::Reply {
        from: sender(rec)?,
        ask: ask_id(rec)?,
        rejected: match utf8_header(rec, headers::REPLY_OUTCOME)?.as_str() {
            headers::OUTCOME_ANSWERED => false,
            headers::OUTCOME_REJECTED => true,
            _ => return None,
        },
    })
}

/// The agent that sent `rec`, if its headers name one a message could be
/// sent to ([`check_target`]).
fn sender(rec: &CommandRecord) -> Option<AgentRef> {
    let agent_type = utf8_header(rec, headers::FROM_TYPE)?;
    let id = utf8_header(rec, headers::FROM_ID)?;
    check_target(&agent_type, &id).then_some(AgentRef { agent_type, id })
}

/// The ask `rec` names, if it is one a message could be sent with
/// ([`check_ask_id`]).
fn ask_id(rec: &CommandRecord) -> Option<WaitId> {
    let id = utf8_header(rec, headers::ASK_ID)?;
    check_ask_id(&id).then_some(WaitId(id))
}

/// Whether `kind` is a firing: a timer or a wait timeout that came due.
fn is_firing(kind: &IncomingKind) -> bool {
    matches!(
        kind,
        IncomingKind::TimerFired { .. } | IncomingKind::WaitTimedOut { .. }
    )
}

/// The value of `rec`'s last header `name`, if it has one and it is UTF-8.
fn utf8_header(rec: &CommandRecord, name: &str) -> Option<String> {
    let (_, value) = rec.headers.iter().rev().find(|(k, _)| k == name)?;
    String::from_utf8(value.clone()).ok()
}

/// The due time `rec`'s last [`headers::DUE`] header carries: milliseconds
/// since the Unix epoch as a decimal `i64`; `None` if there is no such
/// header or it does not parse.
fn due(rec: &CommandRecord) -> Option<Timestamp> {
    let (_, value) = rec.headers.iter().rev().find(|(k, _)| k == headers::DUE)?;
    let ms = std::str::from_utf8(value).ok()?.parse().ok()?;
    Some(Timestamp::from_millis(ms))
}

/// The value of `rec`'s last [`headers::CONTROL`] header, if it has one;
/// one that is not UTF-8 with its invalid bytes replaced (U+FFFD), so it
/// is an unknown control value, never a plain command.
fn control(rec: &CommandRecord) -> Option<Cow<'_, str>> {
    last_header(rec, headers::CONTROL)
}

/// The value of `rec`'s last header `name`, if it has one, with invalid
/// UTF-8 replaced (U+FFFD).
fn last_header<'a>(rec: &'a CommandRecord, name: &str) -> Option<Cow<'a, str>> {
    let (_, value) = rec.headers.iter().rev().find(|(k, _)| k == name)?;
    Some(String::from_utf8_lossy(value))
}

/// The retry a `tool_retry` command orders: its last [`headers::RETRY`]
/// header as a decimal `u32`; `None` if there is none or it does not parse.
fn retry_ordinal(rec: &CommandRecord) -> Option<u32> {
    let (_, value) = rec
        .headers
        .iter()
        .rev()
        .find(|(k, _)| k == headers::RETRY)?;
    std::str::from_utf8(value).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use counter::Counter;
    use truso_core::step;
    use truso_kafka::{KafkaConfig, KafkaStorage};
    use truso_state::{Entry, MemoryStore, StateError, StateStore, WriteOp};
    use truso_storage::ConsumerEvent;

    use crate::clock::{SystemClock, TestClock};
    use crate::partition::cache_policy;
    use crate::recovery::{OpenCache, Recovered};
    use crate::resident::Resident;
    use crate::snapshots::{Tracker, open_cell};
    use crate::store::{PartitionStore, Restored, stored_cells};
    use crate::test_support::TypesStorage;

    /// Partition count of the runner under test.
    const PARTS: i32 = 4;

    /// The reason of journal record `env`, opened with `key`. Its
    /// encryption marker, never the reason's prefix, says it is sealed.
    fn open_reason(key: &AgentKey, env: &Envelope) -> String {
        assert!(
            env.encryption.is_some(),
            "a sealed reason without the marker"
        );
        let aad = truso_crypt::Aad::Reason {
            agent_id: &env.agent_id,
            seq: env.seq,
            kind: env.kind,
        };
        truso_crypt::open_text(key, &aad, env.reason.as_deref().expect("a reason"))
            .expect("the reason opens")
    }

    /// A command appended to an agent type's partition.
    type Appended = (String, i32, NewCommand);

    /// What a [`FakeWriter`] was asked to do.
    #[derive(Debug, Default)]
    struct WriterLog {
        begun: u32,
        appended: u32,
        aborted: u32,
        /// Command offsets of the committed transactions.
        committed: Vec<i64>,
        /// Journal records added to the open transaction.
        txn_journal: i64,
        /// Dead records (command offset, reason, truncated) added to the open transaction.
        txn_dead: Vec<(i64, DeadReason, bool)>,
        /// Dead records of the committed transactions.
        dead: Vec<(i64, DeadReason, bool)>,
        /// Dead records added to the open transaction, whole.
        txn_dead_records: Vec<DeadRecord>,
        /// Dead records of the committed transactions, whole.
        dead_records: Vec<DeadRecord>,
        /// Journal offset the next committed journal record takes.
        next_journal_offset: i64,
        /// Every journal record added, as added.
        journal: Vec<Envelope>,
        /// Every key put, as `(agent id, key id)`, as put.
        keys_put: Vec<(String, String)>,
        /// Key puts, journal appends and dead records in call order:
        /// `put_key <agent>`, `journal <agent> <seq>` and `dead <offset>`.
        order: Vec<String>,
        /// Every key deleted, by agent id, as deleted.
        keys_deleted: Vec<String>,
        /// Every agent whose commands were erased, as erased.
        commands_erased: Vec<String>,
        /// The calls of the open transaction, in order: as `order`, plus
        /// `delete_key <agent>`, `erase_commands <agent>` and
        /// `command <type> <partition> <agent>`.
        txn_calls: Vec<String>,
        /// The calls of each committed transaction, as `txn_calls`.
        units: Vec<Vec<String>>,
        /// Every snapshot put, as `(agent id, record)`, as put.
        snapshots_put: Vec<(String, SnapshotRecord)>,
        /// Snapshots put in the open transaction.
        txn_snapshots: Vec<(String, SnapshotRecord)>,
        /// Snapshots of the committed transactions.
        snapshots: Vec<(String, SnapshotRecord)>,
        /// Every watermark put, as put.
        watermarks_put: Vec<i64>,
        /// Watermarks put in the open transaction.
        txn_watermarks: Vec<i64>,
        /// Watermarks of the committed transactions.
        watermarks: Vec<i64>,
        /// Journal records of the committed transactions, with their offsets.
        records: Vec<(i64, Envelope)>,
        /// Commands added to the open transaction.
        txn_commands: Vec<Appended>,
        /// Commands of the committed transactions.
        commands: Vec<Appended>,
    }

    /// A writer whose commits return scripted results (then `Ok`), and which
    /// records its calls in a log that outlives it. Records whose payload is
    /// longer than `max_payload` are refused as too large when added.
    #[derive(Default)]
    struct FakeWriter {
        log: Arc<Mutex<WriterLog>>,
        commits: Mutex<VecDeque<Result<(), StorageError>>>,
        max_payload: Option<usize>,
        /// Snapshot records longer than this, encoded, are refused as too
        /// large when put: a limit storage applies that the runner does not
        /// see.
        max_snapshot: Option<usize>,
        /// A clock every commit moves forward, by this much, before it
        /// returns: a commit that takes this long.
        commit_takes: Option<(TestClock, Duration)>,
    }

    impl FakeWriter {
        fn new(commits: impl IntoIterator<Item = Result<(), StorageError>>) -> Self {
            FakeWriter {
                log: Arc::default(),
                commits: Mutex::new(commits.into_iter().collect()),
                max_payload: None,
                max_snapshot: None,
                commit_takes: None,
            }
        }

        /// Fails with [`StorageError::RecordTooLarge`] if `payload` is over the limit.
        fn check_size(&self, payload: &[u8]) -> Result<(), StorageError> {
            match self.max_payload {
                Some(max) if payload.len() > max => Err(StorageError::RecordTooLarge),
                _ => Ok(()),
            }
        }
    }

    impl TxnWrite for FakeWriter {
        fn begin(&self) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.begun += 1;
            log.txn_journal = 0;
            log.txn_dead.clear();
            log.txn_dead_records.clear();
            log.txn_calls.clear();
            log.txn_snapshots.clear();
            log.txn_watermarks.clear();
            log.txn_commands.clear();
            Ok(())
        }

        fn append_journal(&self, env: &Envelope) -> Result<(), StorageError> {
            self.check_size(&env.payload)?;
            let mut log = self.log.lock().unwrap();
            log.appended += 1;
            log.txn_journal += 1;
            log.journal.push(env.clone());
            let call = format!("journal {} {}", env.agent_id, env.seq);
            log.order.push(call.clone());
            log.txn_calls.push(call);
            Ok(())
        }

        fn put_key(&self, agent_id: &str, key: &AgentKey) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.keys_put
                .push((agent_id.to_owned(), key.id().to_owned()));
            log.order.push(format!("put_key {agent_id}"));
            log.txn_calls.push(format!("put_key {agent_id}"));
            Ok(())
        }

        fn delete_key(&self, agent_id: &str) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.keys_deleted.push(agent_id.to_owned());
            log.txn_calls.push(format!("delete_key {agent_id}"));
            Ok(())
        }

        fn erase_commands(&self, agent_id: &str) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.commands_erased.push(agent_id.to_owned());
            log.txn_calls.push(format!("erase_commands {agent_id}"));
            Ok(())
        }

        fn append_output(&self, _agent_id: &str, _out: &OutputRecord) -> Result<(), StorageError> {
            self.log.lock().unwrap().appended += 1;
            Ok(())
        }

        fn append_command(
            &self,
            agent_type: &str,
            partition: i32,
            cmd: &NewCommand,
        ) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.txn_calls
                .push(format!("command {agent_type} {partition} {}", cmd.agent_id));
            log.txn_commands
                .push((agent_type.to_owned(), partition, cmd.clone()));
            Ok(())
        }

        fn put_snapshot(
            &self,
            agent_id: &str,
            record: &SnapshotRecord,
        ) -> Result<(), StorageError> {
            let encoded = record.encode();
            self.check_size(&encoded)?;
            if self.max_snapshot.is_some_and(|max| encoded.len() > max) {
                return Err(StorageError::RecordTooLarge);
            }
            let mut log = self.log.lock().unwrap();
            let entry = (agent_id.to_owned(), record.clone());
            log.snapshots_put.push(entry.clone());
            log.txn_snapshots.push(entry);
            log.txn_calls
                .push(format!("snapshot {agent_id} {}", record.next_seq));
            Ok(())
        }

        fn put_watermark(&self, offset: i64) -> Result<(), StorageError> {
            let mut log = self.log.lock().unwrap();
            log.watermarks_put.push(offset);
            log.txn_watermarks.push(offset);
            log.txn_calls.push(format!("watermark {offset}"));
            Ok(())
        }

        fn append_dead(&self, rec: &DeadRecord) -> Result<(), StorageError> {
            self.check_size(&rec.payload)?;
            let mut log = self.log.lock().unwrap();
            log.appended += 1;
            log.txn_dead
                .push((rec.offset, rec.reason, rec.truncated.is_some()));
            log.txn_dead_records.push(rec.clone());
            log.order.push(format!("dead {}", rec.offset));
            log.txn_calls.push(format!("dead {}", rec.offset));
            Ok(())
        }

        /// Journal records take consecutive offsets; each commit marker takes one.
        async fn commit(&self, next_offset: i64) -> Result<CommitInfo, StorageError> {
            if let Some((clock, took)) = &self.commit_takes {
                clock.advance(*took);
            }
            self.commits.lock().unwrap().pop_front().unwrap_or(Ok(()))?;
            let mut log = self.log.lock().unwrap();
            log.committed.push(next_offset);
            let dead = std::mem::take(&mut log.txn_dead);
            log.dead.extend(dead);
            let dead = std::mem::take(&mut log.txn_dead_records);
            log.dead_records.extend(dead);
            let unit = std::mem::take(&mut log.txn_calls);
            log.units.push(unit);
            let snapshots = std::mem::take(&mut log.txn_snapshots);
            log.snapshots.extend(snapshots);
            let watermarks = std::mem::take(&mut log.txn_watermarks);
            log.watermarks.extend(watermarks);
            let commands = std::mem::take(&mut log.txn_commands);
            log.commands.extend(commands);
            let first = log.next_journal_offset;
            let journal_offsets: Vec<i64> = (first..first + log.txn_journal).collect();
            let appended = log.journal.len() - journal_offsets.len();
            let records: Vec<(i64, Envelope)> = journal_offsets
                .iter()
                .copied()
                .zip(log.journal[appended..].iter().cloned())
                .collect();
            log.records.extend(records);
            log.next_journal_offset = first + log.txn_journal + 1;
            Ok(CommitInfo { journal_offsets })
        }

        async fn abort(&self) -> Result<(), StorageError> {
            self.log.lock().unwrap().aborted += 1;
            Ok(())
        }
    }

    /// A counter runner owning the partition of agent `a` with `writer`, no
    /// LLM provider, no Kafka connection and an empty in-memory store,
    /// opened as a takeover opens it. Returns it with that partition.
    async fn fake_runner(writer: FakeWriter) -> (Runner<Counter, FakeWriter>, i32) {
        let (runner, p) = fake_runner_with_store(writer, Box::new(MemoryStore::default()));
        let store = &runner.parts[&p].store;
        let restored = store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none() && !restored.has_cells);
        (runner, p)
    }

    /// A counter runner owning the partition of agent `a` with `writer` and
    /// `store`, used as is.
    fn fake_runner_with_store(
        writer: FakeWriter,
        store: Box<dyn StateStore>,
    ) -> (Runner<Counter, FakeWriter>, i32) {
        let config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        runner_with(config, writer, store)
    }

    /// The configuration of a runner under test with `clock` and the tools
    /// `tools`, of which the agent type may call those on `allowed`.
    fn test_config(clock: Arc<dyn Clock>, tools: ToolRegistry, allowed: AllowList) -> RunnerConfig {
        let storage = Arc::new(KafkaStorage::new(KafkaConfig {
            bootstrap_servers: "127.0.0.1:9".into(),
            overrides: Vec::new(),
        }));
        RunnerConfig {
            targets: Arc::new(Targets::new(storage.clone())),
            storage,
            node_id: "node-1".into(),
            advertise: String::new(),
            name: "t".into(),
            partitions: PARTS,
            batch: BatchOptions::default(),
            slow_handle: Duration::from_millis(50),
            clock,
            llm: None,
            tools,
            allowed,
            store: Arc::new(|_: &str, _: i32| Ok(Box::new(MemoryStore::default()))),
            blobs: None,
            blob_options: BlobOptions::default(),
            encrypted: false,
            snapshots: Some(SnapshotPolicy::default()),
            passivation: Passivation::off(),
            conversation: None,
            limit: EffectLimit::new(None),
        }
    }

    /// A runner of `A` with `config`, owning the partition of agent `a`
    /// with `writer` and `store`, used as is. Returns it with that partition.
    fn runner_with<A: Agent>(
        config: RunnerConfig,
        writer: FakeWriter,
        store: Box<dyn StateStore>,
    ) -> (Runner<A, FakeWriter>, i32) {
        let mut runner = Runner::new(config).unwrap();
        let p = partition_for("a", PARTS);
        let store = BlockingStore::new(PartitionStore::new(store, "t", p, A::SCHEMA_VERSION));
        runner.parts.insert(
            p,
            PartitionState {
                writer,
                cells: Resident::new(cache_policy(&store, &runner.config)),
                evicted: HashMap::new(),
                thrash_warned: None,
                snapshot_wanted: BTreeSet::new(),
                store,
                keys: Default::default(),
                quarantined: HashSet::new(),
                tracker: crate::snapshots::Tracker::default(),
                blocked_warned: HashMap::new(),
                wheel: crate::timers::Wheel::default(),
            },
        );
        (runner, p)
    }

    /// `cells`, which `store` holds, all resident in the cache its partition
    /// has under `cfg`.
    fn resident<A: Agent>(
        cells: HashMap<AgentId, AgentCell<A>>,
        store: &BlockingStore,
        cfg: &RunnerConfig,
    ) -> Resident<A> {
        let mut resident = Resident::new(cache_policy(store, cfg));
        for (agent_id, cell) in cells {
            let bytes = crate::store::encode_cell(&cell).unwrap().len();
            resident.loaded(agent_id, cell, bytes, cfg.clock.monotonic());
        }
        resident
    }

    /// `Add 1` for agent `a` at `offset` of commands partition `p`.
    fn add_one(p: i32, offset: i64) -> CommandRecord {
        let mut rec = record("command", "json");
        rec.payload = br#"{"Add":{"amount":1}}"#.to_vec();
        rec.partition = p;
        rec.offset = offset;
        rec
    }

    /// Counter value of agent `a` in partition `p`, if the runner holds it.
    fn value(runner: &Runner<Counter, FakeWriter>, p: i32) -> Option<i64> {
        let cell = runner.parts.get(&p)?.cells.get(&AgentId::from("a"))?;
        Some(cell.state.value)
    }

    #[tokio::test]
    async fn fenced_commit_marks_partition_and_skips_its_commands() {
        let writer = FakeWriter::new([Err(StorageError::Fenced)]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;

        // The node keeps running: a fenced commit is not an error.
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        assert!(runner.fenced.contains_key(&p));
        assert!(!runner.parts.contains_key(&p), "fenced writer kept");
        assert!(!runner.owns(p, 1));

        // Later commands of the partition are skipped: no transaction is begun.
        runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.begun, 1);
        assert!(log.committed.is_empty());
        assert_eq!(log.aborted, 0, "a fenced writer cannot abort");
    }

    #[tokio::test(start_paused = true)]
    async fn abortable_error_is_retried_then_stops_after_five() {
        let abortable = || Err(StorageError::Abortable("busy".into()));
        let writer = FakeWriter::new(
            [abortable(), abortable(), Ok(())]
                .into_iter()
                .chain(std::iter::repeat_with(abortable).take(5)),
        );
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;

        // Aborted twice, committed at the third attempt.
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (3, 2));
            assert_eq!(log.committed, [1]);
        }
        assert_eq!(value(&runner, p), Some(1));

        // Aborted five times: the runner stops with an error, and the state
        // does not take the step that never committed.
        let err = runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Storage(StorageError::Fatal(m))
                if m.contains("aborted 5 times") && m.contains("busy")),
            "{err:?}"
        );
        let log = log.lock().unwrap();
        assert_eq!((log.begun, log.aborted), (3 + 5, 2 + 5));
        assert_eq!(log.committed, [1]);
        assert_eq!(value(&runner, p), Some(1));
    }

    /// `Add amount` for `agent` at `offset` of commands partition `p`.
    fn add_to(agent: &str, p: i32, offset: i64, amount: i64) -> CommandRecord {
        let mut rec = add_one(p, offset);
        rec.agent_id = agent.into();
        rec.payload = format!(r#"{{"Add":{{"amount":{amount}}}}}"#).into_bytes();
        rec
    }

    /// `n` agent ids whose key hashes to partition `p`, `a` first.
    fn agents_in(p: i32, n: usize) -> Vec<String> {
        let others = (0..).map(|i| format!("x{i}"));
        std::iter::once("a".to_owned())
            .chain(others.filter(|id| partition_for(id, PARTS) == p))
            .take(n)
            .collect()
    }

    /// Counter value of `agent` in partition `p`, if the runner holds it.
    fn value_of(runner: &Runner<Counter, FakeWriter>, p: i32, agent: &str) -> Option<i64> {
        let cell = runner.parts.get(&p)?.cells.get(&AgentId::from(agent))?;
        Some(cell.state.value)
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_batch_leaves_no_trace_and_is_reprocessed() {
        let abortable = || Err(StorageError::Abortable("busy".into()));
        // Five aborts stop the runner; then one abort and a commit.
        let writer = FakeWriter::new((0..6).map(|_| abortable()));
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let agents = agents_in(p, 3);
        let batch: Vec<CommandRecord> = (0..8)
            .map(|i| add_to(&agents[i % 3], p, i as i64, i as i64 + 1))
            .collect();
        let mut reference: HashMap<&str, i64> = HashMap::new();
        for i in 0..8 {
            *reference.entry(agents[i % 3].as_str()).or_default() += i as i64 + 1;
        }

        // Aborted five times: nothing of the batch is in the live state or
        // the store.
        let err = runner
            .process("t.commands", batch.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
        assert!(
            runner.parts[&p].cells.len() == 0,
            "aborted batch changed the state"
        );
        assert_store_matches(&runner, p).await;
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (5, 5));
            assert!(log.committed.is_empty());
        }

        // Processed again, as by the partition's next owner: aborted once,
        // then committed whole, in one transaction.
        runner.process("t.commands", batch).await.unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (7, 6));
            assert_eq!(log.committed, [8]);
        }
        for (agent, sum) in reference {
            assert_eq!(value_of(&runner, p, agent), Some(sum), "{agent}");
        }
        assert_store_matches(&runner, p).await;
    }

    #[tokio::test]
    async fn poison_command_in_a_batch_is_dead_lettered_in_its_transaction() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let elsewhere = (0..)
            .map(|i| format!("y{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        let mut batch: Vec<CommandRecord> = (0..4).map(|o| add_one(p, o)).collect();
        // In partition p, keyed by an agent of another partition.
        batch[2] = add_to(&elsewhere, p, 2, 100);

        runner.process("t.commands", batch).await.unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (1, 0), "one transaction");
            assert_eq!(log.committed, [4]);
            assert_eq!(log.dead, [(2, DeadReason::Misplaced, false)]);
        }
        assert_eq!(value(&runner, p), Some(3));
        assert_eq!(value_of(&runner, p, &elsewhere), None);
        assert_store_matches(&runner, p).await;
    }

    #[tokio::test]
    async fn too_large_batch_is_split_and_only_its_offender_is_dead_lettered() {
        let mut writer = FakeWriter::new([]);
        writer.max_payload = Some(200);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let mut batch: Vec<CommandRecord> = (0..4).map(|o| add_one(p, o)).collect();
        // Valid JSON, but its journal record and its dead record are too large.
        batch[1].payload.extend([b' '; 300]);

        runner.process("t.commands", batch).await.unwrap();
        {
            let log = log.lock().unwrap();
            // The batch, the offender alone and its dead record with its
            // payload were aborted; then each command committed in order, the
            // offender as a dead record without its payload.
            assert_eq!(log.aborted, 3);
            assert_eq!(log.committed, [1, 2, 3, 4]);
            assert_eq!(log.dead, [(1, DeadReason::TooLarge, true)]);
        }
        assert_eq!(value(&runner, p), Some(3));
        assert_store_matches(&runner, p).await;
    }

    #[tokio::test]
    async fn too_large_single_command_is_dead_lettered() {
        let mut writer = FakeWriter::new([]);
        writer.max_payload = Some(200);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let mut rec = add_one(p, 0);
        rec.payload.extend([b' '; 300]);

        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.aborted, 2,
            "the step, then the dead record with its payload"
        );
        assert_eq!(log.committed, [1]);
        assert_eq!(log.dead, [(0, DeadReason::TooLarge, true)]);
        drop(log);
        assert_eq!(value(&runner, p), None);
    }

    /// A store whose writes all fail, after recording that they were tried.
    struct BrokenStore(Arc<Mutex<u32>>);

    impl StateStore for BrokenStore {
        fn get(&self, _key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            Ok(None)
        }
        fn write(&mut self, _batch: Vec<WriteOp>) -> Result<(), StateError> {
            *self.0.lock().unwrap() += 1;
            Err(StateError::Backend("disk full".into()))
        }
        fn scan_prefix(&self, _prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            Ok(Vec::new())
        }
        fn scan_range(
            &self,
            _start: &[u8],
            _end: &[u8],
            _limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            Ok(Vec::new())
        }
        fn clear(&mut self) -> Result<(), StateError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn store_write_failure_after_commit_stops_the_runner() {
        let writes = Arc::new(Mutex::new(0));
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let store = Box::new(BrokenStore(Arc::clone(&writes)));
        let (mut runner, p) = fake_runner_with_store(writer, store);

        let err = runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::State { agent_type, partition, .. }
                if agent_type == "t" && *partition == p),
            "{err:?}"
        );
        // Committed, then the store write was tried; the live state does not
        // run ahead of the store (the node stops either way).
        assert_eq!(log.lock().unwrap().committed, [1]);
        assert_eq!(*writes.lock().unwrap(), 1);
        assert_eq!(value(&runner, p), None);
    }

    #[tokio::test]
    async fn committed_step_is_written_to_the_store() {
        let (mut runner, p) = fake_runner(FakeWriter::new([])).await;
        for offset in 0..2 {
            runner
                .process("t.commands", vec![add_one(p, offset)])
                .await
                .unwrap();
        }
        assert_eq!(value(&runner, p), Some(2));
        // Restoring the store as a takeover would gives what the runner
        // holds, with nothing left to replay.
        assert_store_matches(&runner, p).await;
    }

    /// A counter runner on a [`TestClock`] whose partition `p` was just
    /// fenced by a commit; returns it with `p` and the clock.
    async fn fenced_runner() -> (Runner<Counter, FakeWriter>, i32, TestClock) {
        let (mut runner, p) = fake_runner(FakeWriter::new([Err(StorageError::Fenced)])).await;
        let clock = TestClock::default();
        runner.config.clock = Arc::new(clock.clone());
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        assert!(runner.fenced.contains_key(&p));
        runner.check_fences().unwrap();
        (runner, p, clock)
    }

    #[tokio::test]
    async fn fence_without_revocation_stops_the_runner_after_the_grace() {
        let (runner, p, clock) = fenced_runner().await;
        clock.advance(FENCE_GRACE - Duration::from_millis(1));
        runner.check_fences().unwrap();

        clock.advance(Duration::from_millis(1));
        let err = runner.check_fences().unwrap_err();
        assert!(
            matches!(&err, RuntimeError::FencedWithoutTakeover { agent_type, partition }
                if agent_type == "t" && *partition == p),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn fence_followed_by_revocation_keeps_the_runner() {
        let (mut runner, p, clock) = fenced_runner().await;
        clock.advance(FENCE_GRACE / 2);
        runner.release(p).await;

        clock.advance(FENCE_GRACE * 2);
        runner.check_fences().unwrap();
        assert!(runner.fenced.is_empty());
    }

    /// A source with only queued rebalance events; [`EventSource::next`]
    /// never yields.
    struct Queued(VecDeque<ConsumerEvent>);

    impl EventSource for Queued {
        async fn next(&mut self) -> Result<ConsumerEvent, StorageError> {
            std::future::pending().await
        }

        fn try_rebalance(&mut self) -> Option<ConsumerEvent> {
            self.0.pop_front()
        }
    }

    /// The grace runs out while a revocation of the fenced partition is
    /// already queued in the consumer (for example during a long batch): the
    /// revocation is handed out and the runner does not stop.
    #[tokio::test(start_paused = true)]
    async fn queued_revocation_is_applied_before_the_fence_check() {
        let (mut runner, p, clock) = fenced_runner().await;
        let mut src = Queued(VecDeque::from([ConsumerEvent::Revoked(vec![p])]));
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        clock.advance(FENCE_GRACE * 2);

        let next = runner.poll(&mut src, &mut batches, &mut stop).await;
        let next = next.unwrap().unwrap();
        assert_eq!(
            next,
            Next::Revoked {
                partitions: vec![p],
                dropped: 0
            }
        );
        runner.release(p).await;
        runner.check_fences().unwrap();
    }

    /// With nothing queued, `poll` returns the fence error once the grace
    /// has run out, without waiting for an event.
    #[tokio::test(start_paused = true)]
    async fn poll_stops_the_runner_when_the_grace_runs_out() {
        let (mut runner, p, clock) = fenced_runner().await;
        let mut src = Queued(VecDeque::new());
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        clock.advance(FENCE_GRACE);

        let err = runner
            .poll(&mut src, &mut batches, &mut stop)
            .await
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::FencedWithoutTakeover { partition, .. } if *partition == p),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn fence_followed_by_reassignment_clears_the_mark() {
        let (mut runner, p, clock) = fenced_runner().await;
        clock.advance(FENCE_GRACE / 2);
        runner.unfence(&[p]);

        clock.advance(FENCE_GRACE * 2);
        runner.check_fences().unwrap();
        assert!(runner.fenced.is_empty());
    }

    /// The resident cells of `part`.
    fn cells_of<A: Agent>(part: &PartitionState<A, FakeWriter>) -> HashMap<AgentId, AgentCell<A>> {
        part.cells
            .entries()
            .map(|(agent_id, cell, _)| (agent_id.clone(), cell.clone()))
            .collect()
    }

    /// Asserts that restoring the store of partition `p` as a takeover
    /// would gives what the runner holds, with nothing left to replay.
    async fn assert_store_matches(runner: &Runner<Counter, FakeWriter>, p: i32) {
        let journal_end = log_end(runner, p);
        let part = &runner.parts[&p];
        let restored = part
            .store
            .run(move |s| s.restore(0, journal_end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        // The last commit marker follows the last record.
        let after_last_record = (journal_end - 1).max(0);
        assert_eq!(
            restored.from, after_last_record,
            "offset after the last record"
        );
        assert_eq!(stored_cells(&part.store).await, cells_of(part));
    }

    /// The fake journal's end: the offset after the last commit marker.
    fn log_end<A: Agent>(runner: &Runner<A, FakeWriter>, p: i32) -> i64 {
        runner.parts[&p]
            .writer
            .log
            .lock()
            .unwrap()
            .next_journal_offset
    }

    fn record(kind: &str, codec: &str) -> CommandRecord {
        CommandRecord {
            agent_id: "a".into(),
            payload: b"p".to_vec(),
            kind: kind.into(),
            codec: codec.into(),
            call_id: Some("a:2".into()),
            command_id: None,
            reason: None,
            partition: 3,
            offset: 41,
            timestamp_ms: 1_700_000_000_123,
            headers: Vec::new(),
        }
    }

    #[test]
    fn commands_store_is_named_after_the_agent_type_on_every_backend() {
        assert_eq!(commands_store("x"), "truso.x.commands");
        // The Kafka commands topic is the commands store.
        assert_eq!(
            truso_kafka::TopicSet::new("x").commands,
            commands_store("x")
        );
    }

    #[test]
    fn only_open_unfenced_partitions_are_processed() {
        assert_eq!(route(true, false), Route::Process);
        assert_eq!(route(false, true), Route::SkipFenced);
        assert_eq!(route(true, true), Route::SkipFenced);
        // Never opened (or already revoked): skipped, not opened.
        assert_eq!(route(false, false), Route::SkipNotOwned);
    }

    #[test]
    fn command_record_maps_to_incoming() {
        let mut rec = record("command", "json");
        rec.command_id = Some("cmd-1".into());
        let i = incoming("truso.t.commands", &rec, false);
        assert_eq!(i.kind, IncomingKind::Command);
        assert_eq!(i.codec, "json");
        assert_eq!(i.payload, b"p");
        assert_eq!(i.call_id, Some(CallId::from("a:2")));
        assert_eq!(i.command_id.as_deref(), Some("cmd-1"));
        assert_eq!(
            i.cause,
            Cause {
                topic: "truso.t.commands".into(),
                partition: 3,
                offset: 41
            }
        );
        assert_eq!(i.timestamp, Timestamp::from_millis(1_700_000_000_123));
    }

    #[test]
    fn llm_result_is_json_whatever_the_codec_header() {
        for codec in ["text", "json", "cbor"] {
            let i = incoming("t", &record("llm_result", codec), false);
            assert_eq!(i.kind, IncomingKind::LlmResult);
            assert_eq!(i.codec, "json", "{codec}");
        }
    }

    #[test]
    fn llm_failed_carries_its_reason() {
        let mut rec = record("llm_failed", "json");
        rec.reason = Some("down".into());
        let i = incoming("t", &rec, false);
        assert_eq!(i.kind, IncomingKind::LlmFailed);
        assert_eq!(i.codec, "text");
        assert_eq!(i.reason.as_deref(), Some("down"));
    }

    #[test]
    fn tool_outcome_kinds_map_to_incoming() {
        for (kind, expected, codec) in [
            ("tool_result", IncomingKind::ToolResult, "json"),
            ("tool_failed", IncomingKind::ToolFailed, "text"),
            ("tool_unknown", IncomingKind::ToolUnknown, "text"),
            ("tool_rejected", IncomingKind::ToolRejected, "text"),
            (
                "tool_retry",
                IncomingKind::ToolRetry { ordinal: None },
                "text",
            ),
        ] {
            let mut rec = record(kind, "cbor");
            rec.reason = Some("why".into());
            let i = incoming("t", &rec, false);
            assert_eq!(i.kind, expected, "{kind}");
            assert_eq!(i.codec, codec, "{kind}");
            assert_eq!(i.call_id, Some(CallId::from("a:2")), "{kind}");
            assert_eq!(i.reason.as_deref(), Some("why"), "{kind}");
        }
    }

    #[test]
    fn tool_retry_carries_its_ordinal() {
        let ordinal = |values: &[&[u8]]| {
            let mut rec = record("tool_retry", "text");
            for v in values {
                rec.headers.push((headers::RETRY.to_owned(), v.to_vec()));
            }
            incoming("t", &rec, false).kind
        };
        let retry = |ordinal| IncomingKind::ToolRetry { ordinal };
        assert_eq!(ordinal(&[b"2"]), retry(Some(2)));
        // The last header wins, as for the other headers.
        assert_eq!(ordinal(&[b"1", b"3"]), retry(Some(3)));
        for bad in [&b""[..], b"x", b"-1", b"4294967296", b"\xff"] {
            assert_eq!(ordinal(&[bad]), retry(None), "{bad:?}");
        }
        assert_eq!(ordinal(&[]), retry(None));
    }

    /// A record of `kind` with the headers `headers`, as a firing or a
    /// reply arrives: no call id, no command id.
    fn with_headers(kind: &str, payload: &[u8], headers: &[(&str, &[u8])]) -> CommandRecord {
        let mut rec = record(kind, "json");
        rec.payload = payload.to_vec();
        rec.call_id = None;
        rec.command_id = None;
        rec.headers = headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.to_vec()))
            .collect();
        rec
    }

    #[test]
    fn incoming_maps_firing_and_reply_headers() {
        let rec = with_headers(
            headers::KIND_TIMER_FIRED,
            b"ignored",
            &[
                (headers::TIMER_ID, b"old"),
                (headers::TIMER_ID, b"remind me"),
                (headers::DUE, b"1700000000999"),
            ],
        );
        let i = incoming("t", &rec, false);
        assert_eq!(
            i.kind,
            IncomingKind::TimerFired {
                id: "remind me".into(),
                due: Timestamp::from_millis(1_700_000_000_999),
            }
        );
        assert!(i.payload.is_empty());
        assert_eq!(i.codec, TEXT_CODEC);

        let rec = with_headers(
            headers::KIND_WAIT_TIMED_OUT,
            b"",
            &[(headers::WAIT_ID, b"a:w2"), (headers::DUE, b"-5")],
        );
        let i = incoming("t", &rec, false);
        assert_eq!(
            i.kind,
            IncomingKind::WaitTimedOut {
                wait: truso_core::WaitId("a:w2".into()),
                due: Timestamp::from_millis(-5),
            }
        );
        assert!(i.payload.is_empty());
        assert_eq!(i.codec, TEXT_CODEC);

        let mut rec = with_headers(
            headers::KIND_HUMAN_INPUT,
            br#"{"ok":true}"#,
            &[(headers::WAIT_ID, b"a:w1")],
        );
        rec.codec = "text".into();
        let i = incoming("t", &rec, false);
        assert_eq!(
            i.kind,
            IncomingKind::HumanInput {
                wait: truso_core::WaitId("a:w1".into())
            }
        );
        assert_eq!(i.payload, br#"{"ok":true}"#);
        assert_eq!(i.codec, "json", "a reply is JSON whatever the codec header");
    }

    #[test]
    fn firing_with_a_bad_due_header_is_an_unknown_kind() {
        let unknown = |kind: &str| IncomingKind::Unknown(kind.to_owned());
        let fired = headers::KIND_TIMER_FIRED;
        let timed_out = headers::KIND_WAIT_TIMED_OUT;
        for due in [
            &b""[..],
            b"x",
            b"1.5",
            b" 12",
            b"99999999999999999999",
            b"\xff",
        ] {
            let rec = with_headers(
                fired,
                b"",
                &[(headers::TIMER_ID, b"t"), (headers::DUE, due)],
            );
            assert_eq!(incoming("t", &rec, false).kind, unknown(fired), "{due:?}");
            let rec = with_headers(
                timed_out,
                b"",
                &[(headers::WAIT_ID, b"a:w1"), (headers::DUE, due)],
            );
            assert_eq!(
                incoming("t", &rec, false).kind,
                unknown(timed_out),
                "{due:?}"
            );
        }
        // A missing header, or an id that is not UTF-8.
        for rec in [
            with_headers(fired, b"", &[(headers::TIMER_ID, b"t")]),
            with_headers(fired, b"", &[(headers::DUE, b"5")]),
            with_headers(
                fired,
                b"",
                &[(headers::TIMER_ID, b"\xff"), (headers::DUE, b"5")],
            ),
        ] {
            assert_eq!(incoming("t", &rec, false).kind, unknown(fired));
        }
        for rec in [
            with_headers(timed_out, b"", &[(headers::DUE, b"5")]),
            with_headers(timed_out, b"", &[(headers::WAIT_ID, b"a:w1")]),
        ] {
            assert_eq!(incoming("t", &rec, false).kind, unknown(timed_out));
        }
        let rec = with_headers(headers::KIND_HUMAN_INPUT, b"{}", &[]);
        assert_eq!(
            incoming("t", &rec, false).kind,
            unknown(headers::KIND_HUMAN_INPUT)
        );
        // Journaled as rejected.
        let cell = truso_core::AgentCell::<counter::Counter>::default();
        let rec = with_headers(fired, b"", &[(headers::TIMER_ID, b"t")]);
        let out = step(&AgentId::from("a"), &cell, incoming("t", &rec, false));
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_kind"));
    }

    #[test]
    fn unknown_kind_is_journaled_as_rejected() {
        let mut rec = record("timer", "json");
        rec.payload = br#"{"Add":{"amount":1}}"#.to_vec();
        let cell = truso_core::AgentCell::<counter::Counter>::default();
        let out = step(&AgentId::from("a"), &cell, incoming("t", &rec, false));
        let kinds: Vec<_> = out.journal.iter().map(|e| e.kind()).collect();
        assert_eq!(kinds, [truso_core::Kind::InputRejected]);
        assert_eq!(out.journal[0].reason.as_deref(), Some("unknown_kind"));
        assert_eq!(out.journal[0].payload, br#"<unsupported kind "timer">"#);
        assert_eq!(out.journal[0].call_id, None);
        assert!(out.outputs.is_empty());
    }

    /// An agent whose command `n` records an event of `n` bytes of text,
    /// which its state appends.
    struct Big;

    impl Agent for Big {
        const TYPE: &'static str = "big";
        type State = String;
        type Command = usize;
        type Event = String;

        fn handle(
            _state: &String,
            input: truso_core::Input<usize>,
            _ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<String> {
            match input {
                truso_core::Input::Command(n) => truso_core::Decision::Accept(vec!["x".repeat(n)]),
                _ => truso_core::Decision::Reject("commands only".into()),
            }
        }

        fn apply(state: &mut String, event: &String) {
            state.push_str(event);
        }
    }

    /// Length of the event [`Big`] records for [`grow`]: over the default
    /// blob threshold.
    const BIG: usize = 100_000;

    /// A [`Big`] runner with `blobs` as its blob store, owning the partition
    /// of agent `a` with `writer` and an empty in-memory store, opened as a
    /// takeover opens it.
    async fn big_runner(
        writer: FakeWriter,
        blobs: Arc<dyn BlobStore>,
    ) -> (Runner<Big, FakeWriter>, i32) {
        let mut config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        config.blobs = Some(blobs);
        let (runner, p) = runner_with(config, writer, Box::new(MemoryStore::default()));
        let store = &runner.parts[&p].store;
        store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        (runner, p)
    }

    /// Command `n` for agent `a` at `offset` of commands partition `p`.
    fn grow_by(p: i32, offset: i64, n: usize) -> CommandRecord {
        let mut rec = add_one(p, offset);
        rec.payload = n.to_string().into_bytes();
        rec
    }

    /// Command [`BIG`] for agent `a` at `offset` of commands partition `p`.
    fn grow(p: i32, offset: i64) -> CommandRecord {
        grow_by(p, offset, BIG)
    }

    #[tokio::test]
    async fn oversized_event_is_appended_with_a_ref_and_empty_payload() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;

        runner
            .process("t.commands", vec![grow(p, 0)])
            .await
            .unwrap();
        let journal = {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [1]);
            log.journal.clone()
        };
        let kinds: Vec<_> = journal.iter().map(Envelope::kind).collect();
        assert_eq!(
            kinds,
            [truso_core::Kind::InputReceived, truso_core::Kind::Event]
        );
        // The command's own record is small and stays inline.
        assert_eq!(journal[0].payload, b"100000");
        assert!(journal[0].blob.is_none());
        let event = &journal[1];
        assert!(event.payload.is_empty(), "payload left in the record");
        assert_eq!(event.payload_codec, "json");
        let wire = event.blob.clone().expect("a blob reference");
        let expected = serde_json::to_vec(&"x".repeat(BIG)).unwrap();
        assert_eq!(wire.size, expected.len() as u64);
        assert_eq!(wire.media_type, "application/json");
        let blob = truso_blob::BlobRef {
            hash: wire.hash.as_slice().try_into().unwrap(),
            size: wire.size,
            media_type: wire.media_type,
        };
        assert_eq!(blobs.get(&blob).await.unwrap(), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn blob_put_failure_commits_nothing() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;

        let err = runner
            .process("t.commands", vec![grow(p, 0)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Blob { agent_id, seq: 2, source: BlobError::Unavailable(_) }
                if agent_id == "a"),
            "{err:?}"
        );
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS
        );
        let log = log.lock().unwrap();
        assert_eq!(log.begun, 0, "a transaction was begun");
        assert!(log.committed.is_empty() && log.journal.is_empty());
        assert!(runner.parts[&p].cells.len() == 0);
    }

    #[tokio::test]
    async fn payload_over_the_blob_limit_dead_letters_its_command() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| BlobError::TooLarge {
            size: BIG,
        }));
        let (mut runner, p) = big_runner(writer, blobs).await;

        runner
            .process("t.commands", vec![grow_by(p, 0, 1), grow(p, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        // The batch, then each command alone: the first commits, the
        // second is dead-lettered with its payload.
        assert_eq!(log.committed, [1, 2]);
        assert_eq!(log.dead, [(1, DeadReason::TooLarge, false)]);
        drop(log);
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state.len(), 1);
    }

    #[tokio::test]
    async fn cell_holds_the_full_payload_after_commit() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs).await;

        runner
            .process("t.commands", vec![grow(p, 0)])
            .await
            .unwrap();
        let part = &runner.parts[&p];
        let cell = &part.cells[&AgentId::from("a")];
        assert_eq!(cell.state, "x".repeat(BIG));
        assert_eq!(cell.next_seq, 3);
        // The store holds the same full cell.
        let end = log.lock().unwrap().next_journal_offset;
        let restored = part
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(stored_cells(&part.store).await, cells_of(part));
    }

    /// Command `n` for agent `a` at `offset` of commands partition `p`, sent
    /// with an empty payload and the `truso-blob` header `value`.
    fn grow_by_ref(p: i32, offset: i64, value: &[u8]) -> CommandRecord {
        let mut rec = grow_by(p, offset, 0);
        rec.payload = Vec::new();
        rec.headers.push((headers::BLOB.to_owned(), value.to_vec()));
        rec
    }

    #[tokio::test]
    async fn command_with_a_blob_ref_reaches_step_with_the_full_payload() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let payload = b"100000";
        let blob = blobs.put(payload, "application/json").await.unwrap();
        let (mut runner, p) = big_runner(writer, blobs).await;

        let rec = grow_by_ref(p, 0, blob.to_header().as_bytes());
        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [1]);
        assert!(log.dead.is_empty(), "{:?}", log.dead);
        // `step` saw the fetched payload: the journal holds it.
        assert_eq!(log.journal[0].kind(), truso_core::Kind::InputReceived);
        assert_eq!(log.journal[0].payload, payload);
        drop(log);
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state.len(), 100_000);
    }

    #[tokio::test]
    async fn command_with_a_missing_blob_is_dead_lettered() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs).await;

        let missing = truso_blob::BlobRef::of(b"never stored", "application/json");
        let batch = vec![
            grow_by(p, 0, 1),
            grow_by_ref(p, 1, missing.to_header().as_bytes()),
            grow_by(p, 2, 2),
        ];
        runner.process("t.commands", batch).await.unwrap();
        let log = log.lock().unwrap();
        // One transaction: the others are processed, the one dead-lettered.
        assert_eq!(log.committed, [3]);
        assert_eq!(log.dead, [(1, DeadReason::BlobMissing, false)]);
        drop(log);
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state.len(), 3);
    }

    #[tokio::test]
    async fn command_with_a_corrupt_blob_is_dead_lettered() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let mut blob = blobs.put(b"12", "application/json").await.unwrap();
        // The reference says another size than the stored bytes have.
        blob.size = 3;
        let (mut runner, p) = big_runner(writer, blobs).await;

        let rec = grow_by_ref(p, 0, blob.to_header().as_bytes());
        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(0, DeadReason::BlobMissing, false)]);
        assert!(log.journal.is_empty());
    }

    #[tokio::test]
    async fn blob_header_that_is_not_a_valid_ref_is_dead_lettered() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs).await;

        let batch = vec![
            grow_by_ref(p, 0, b"not a reference"),
            grow_by_ref(p, 1, &[0xff, 0xfe]),
            grow_by(p, 2, 4),
        ];
        runner.process("t.commands", batch).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [3]);
        assert_eq!(
            log.dead,
            [
                (0, DeadReason::BlobMissing, false),
                (1, DeadReason::BlobMissing, false)
            ]
        );
        drop(log);
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state.len(), 4);
    }

    #[tokio::test]
    async fn command_with_a_blob_ref_and_no_blob_store_is_dead_lettered() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        let (mut runner, p) = runner_with::<Big>(config, writer, Box::new(MemoryStore::default()));
        let store = &runner.parts[&p].store;
        store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();

        let blob = truso_blob::BlobRef::of(b"5", "application/json");
        let rec = grow_by_ref(p, 0, blob.to_header().as_bytes());
        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(0, DeadReason::BlobMissing, false)]);
        assert!(log.journal.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn unavailable_blob_of_a_command_stops_the_runner() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;

        let blob = truso_blob::BlobRef::of(b"5", "application/json");
        let rec = grow_by_ref(p, 7, blob.to_header().as_bytes());
        let err = runner.process("t.commands", vec![rec]).await.unwrap_err();
        assert!(
            matches!(&err, RuntimeError::CommandBlob { partition, offset: 7, source: BlobError::Unavailable(_), .. }
                if *partition == p),
            "{err:?}"
        );
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS
        );
        let log = log.lock().unwrap();
        assert_eq!(log.begun, 0, "a transaction was begun");
        assert!(log.dead.is_empty());
    }

    /// An agent that calls the tool [`PROBE`] for every command.
    struct Caller;

    impl Agent for Caller {
        const TYPE: &'static str = "caller";
        type State = ();
        type Command = ();
        type Event = ();

        fn handle(
            _state: &(),
            _input: truso_core::Input<()>,
            ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<()> {
            ctx.call_tool(PROBE, &serde_json::json!({}));
            truso_core::Decision::Accept(vec![()])
        }

        fn apply(_state: &mut (), _event: &()) {}
    }

    /// Name of the [`Probe`] tool.
    const PROBE: &str = "probe";

    /// A `Queryable` tool that counts its calls and its status questions,
    /// notifying `touched` on each; every status answer is `Done`.
    #[derive(Default)]
    struct Probe {
        calls: std::sync::atomic::AtomicU32,
        asked: std::sync::atomic::AtomicU32,
        touched: tokio::sync::Notify,
    }

    impl truso_effects::Tool for Probe {
        fn name(&self) -> &str {
            PROBE
        }

        fn semantics(&self) -> truso_effects::Semantics {
            truso_effects::Semantics::Queryable
        }

        fn schema(&self) -> serde_json::Value {
            serde_json::json!({"type": "object"})
        }

        fn timeout(&self) -> Duration {
            Duration::from_secs(1)
        }

        fn call<'a>(
            &'a self,
            _call: &'a truso_effects::ToolCall,
        ) -> std::pin::Pin<
            Box<
                dyn Future<Output = Result<serde_json::Value, truso_effects::ToolError>>
                    + Send
                    + 'a,
            >,
        > {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.touched.notify_one();
            Box::pin(std::future::ready(Ok(serde_json::Value::Null)))
        }

        fn status<'a>(
            &'a self,
            _call: &'a truso_effects::ToolCall,
        ) -> std::pin::Pin<Box<dyn Future<Output = truso_effects::ToolStatus> + Send + 'a>>
        {
            self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.touched.notify_one();
            Box::pin(std::future::ready(truso_effects::ToolStatus::Done(Ok(
                serde_json::Value::Null,
            ))))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queryable_call_is_not_started_when_its_commit_outlasts_the_start_window() {
        // The start window counts from before the commit is issued: a new
        // owner's open is only known to come after the commit in storage, so
        // a reading taken once the commit has returned could start the call
        // after a new owner has already found it not done and run it again.
        let clock = TestClock::default();
        let probe = Arc::new(Probe::default());
        let mut tools = ToolRegistry::default();
        tools
            .register(Arc::clone(&probe) as Arc<dyn truso_effects::Tool>)
            .unwrap();
        let config = test_config(Arc::new(clock.clone()), tools, AllowList::All);
        let mut writer = FakeWriter::new([]);
        writer.commit_takes = Some((clock, crate::tools::START_WINDOW));
        let (mut runner, p) =
            runner_with::<Caller>(config, writer, Box::new(MemoryStore::default()));
        let mut rec = record("command", "json");
        rec.payload = b"null".to_vec();
        rec.partition = p;
        rec.offset = 0;
        runner.process("t.commands", vec![rec]).await.unwrap();

        tokio::time::timeout(Duration::from_secs(3_600), probe.touched.notified())
            .await
            .expect("the tool was neither called nor asked its status");
        let calls = probe.calls.load(std::sync::atomic::Ordering::SeqCst);
        let asked = probe.asked.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!((calls, asked), (0, 1), "(calls, status questions)");
    }

    /// A counter runner of an encrypted type owning the partition of agent
    /// `a` with `writer` and an empty in-memory store, opened as a takeover
    /// opens it.
    async fn encrypted_runner(writer: FakeWriter) -> (Runner<Counter, FakeWriter>, i32) {
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.encrypted = true;
        (runner, p)
    }

    /// `Add amount` for `agent` at `offset` of commands partition `p`,
    /// whose payload also holds the text `marker`.
    fn marked(agent: &str, p: i32, offset: i64, amount: i64) -> CommandRecord {
        let mut rec = add_to(agent, p, offset, amount);
        rec.payload = format!(r#"{{"Add":{{"amount":{amount},"note":"marker"}}}}"#).into_bytes();
        rec
    }

    fn holds_marker(bytes: &[u8]) -> bool {
        bytes.windows(6).any(|w| w == b"marker")
    }

    /// The key ids of the non-empty records of `journal`.
    fn key_ids(journal: &[Envelope]) -> Vec<String> {
        journal
            .iter()
            .filter(|env| !env.payload.is_empty())
            .map(|env| {
                let enc = env.encryption.as_ref().expect("encrypted record");
                enc.key_id.clone()
            })
            .collect()
    }

    #[tokio::test]
    async fn encrypted_type_appends_ciphertext_and_puts_one_key_in_the_first_transaction() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        let key_id = {
            let log = log.lock().unwrap();
            assert_eq!(log.keys_put.len(), 1, "{:?}", log.keys_put);
            let (agent, key_id) = log.keys_put[0].clone();
            assert_eq!(agent, "a");
            let appended: Vec<String> = log
                .journal
                .iter()
                .map(|env| format!("journal a {}", env.seq))
                .collect();
            assert!(appended.len() >= 2, "{appended:?}");
            let mut expected = vec!["put_key a".to_owned()];
            expected.extend(appended);
            assert_eq!(
                log.order, expected,
                "the key is put before the agent's records"
            );
            assert!(!log.journal.is_empty());
            for env in &log.journal {
                assert!(!holds_marker(&env.payload), "plaintext appended: {env:?}");
            }
            assert!(key_ids(&log.journal).iter().all(|id| *id == key_id));
            assert_eq!(key_ids(&log.journal).len(), log.journal.len());
            key_id
        };
        assert_eq!(runner.parts[&p].keys["a"].id(), key_id);
        // The store records the key id with the cell.
        let end = log_end(&runner, p);
        let restored = runner.parts[&p]
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert_eq!(restored.key_ids[&AgentId::from("a")], key_id);
    }

    #[tokio::test]
    async fn second_command_reuses_the_key() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        for offset in 0..2 {
            runner
                .process("t.commands", vec![marked("a", p, offset, 1)])
                .await
                .unwrap();
        }
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [1, 2]);
        assert_eq!(log.keys_put.len(), 1, "{:?}", log.keys_put);
        let ids = key_ids(&log.journal);
        assert_eq!(ids.len(), log.journal.len());
        assert!(ids.iter().all(|id| *id == log.keys_put[0].1), "{ids:?}");
    }

    #[tokio::test]
    async fn two_commands_of_one_new_agent_in_one_batch_share_one_key() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let batch = vec![marked("a", p, 0, 1), marked("a", p, 1, 2)];
        runner.process("t.commands", batch).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [2], "one transaction");
        assert_eq!(log.keys_put.len(), 1, "{:?}", log.keys_put);
        assert_eq!(log.order[0], "put_key a");
        let ids = key_ids(&log.journal);
        assert_eq!(ids.len(), log.journal.len());
        assert!(ids.iter().all(|id| *id == log.keys_put[0].1), "{ids:?}");
        drop(log);
        assert_eq!(value(&runner, p), Some(3));
    }

    #[tokio::test(start_paused = true)]
    async fn committed_batch_marks_its_agents_dirty_and_a_failed_one_does_not() {
        // An aborted attempt, its retry committed, then a commit that fails.
        let writer = FakeWriter::new([
            Err(StorageError::Abortable("busy".into())),
            Ok(()),
            Err(StorageError::Fatal("down".into())),
        ]);
        let (mut runner, p) = fake_runner(writer).await;
        runner
            .process("t.commands", vec![add_one(p, 0), add_one(p, 1)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        let part = &runner.parts[&p];
        // Counted once, from the first record's offset: the aborted
        // attempt left the tracker as it was.
        let records = part.cells[&a].next_seq - 1;
        let expected = Dirty {
            offset: 0,
            count: records as u32,
        };
        assert_eq!(part.tracker.dirty(&a), Some(expected));
        // The store holds the tracker's value.
        let restored = part
            .store
            .run(|s| s.restore(0, i64::MAX, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.dirty, HashMap::from([(a.clone(), expected)]));

        // A failed commit leaves the tracker unchanged.
        let result = runner.process("t.commands", vec![add_one(p, 2)]).await;
        assert!(result.is_err());
        assert_eq!(runner.parts[&p].tracker.dirty(&a), Some(expected));
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_and_retried_transaction_puts_the_same_key() {
        let writer = FakeWriter::new([Err(StorageError::Abortable("busy".into())), Ok(())]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!((log.begun, log.aborted), (2, 1));
        assert_eq!(log.keys_put.len(), 2, "one put per attempt");
        assert_eq!(log.keys_put[0], log.keys_put[1], "the same key");
        let keys = &runner.parts[&p].keys;
        assert_eq!(keys.len(), 1);
        assert_eq!(keys["a"].id(), log.keys_put[0].1);
    }

    #[tokio::test]
    async fn unencrypted_type_appends_exactly_what_it_did_before() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let commands = vec![marked("a", p, 0, 1), marked("a", p, 1, 2)];
        runner
            .process("t.commands", commands.clone())
            .await
            .unwrap();

        // The golden run: the same commands through `step` alone.
        let id = AgentId::from("a");
        let mut cell = AgentCell::<Counter>::default();
        let mut golden = Vec::new();
        for rec in &commands {
            let out = step(&id, &cell, incoming("t.commands", rec, false));
            for env in &out.journal {
                apply_journal(&mut cell, env).unwrap();
            }
            golden.extend(out.journal);
        }
        let log = log.lock().unwrap();
        assert_eq!(log.journal, golden);
        assert!(log.journal.iter().all(|env| env.encryption.is_none()));
        assert!(holds_marker(&log.journal[0].payload));
        assert!(log.keys_put.is_empty());
        assert!(runner.parts[&p].keys.is_empty());
    }

    #[tokio::test]
    async fn flag_off_with_an_existing_key_writes_plaintext_and_keeps_the_key() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 1)])
            .await
            .unwrap();
        let key_id = runner.parts[&p].keys["a"].id().to_owned();
        let first = log.lock().unwrap().journal.len() as u64;

        runner.config.encrypted = false;
        runner
            .process("t.commands", vec![marked("a", p, 1, 2)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.keys_put.len(), 1, "no key put with the flag off");
        let later: Vec<&Envelope> = log.journal.iter().filter(|e| e.seq > first).collect();
        assert_eq!(later.len() as u64, first);
        assert!(later.iter().all(|env| env.encryption.is_none()));
        assert!(holds_marker(&later[0].payload));
        drop(log);
        assert_eq!(runner.parts[&p].keys["a"].id(), key_id, "key kept");
        assert_eq!(value(&runner, p), Some(3));
    }

    #[tokio::test]
    async fn live_state_is_folded_from_plaintext() {
        let writer = FakeWriter::new([]);
        let (mut runner, p) = encrypted_runner(writer).await;
        for offset in 0..3 {
            runner
                .process("t.commands", vec![marked("a", p, offset, offset + 1)])
                .await
                .unwrap();
        }
        assert_eq!(value(&runner, p), Some(6));
        assert_store_matches(&runner, p).await;
    }

    // ---- Encrypted result commands and dead letters ----------------------

    /// Text the tests' commands, results and reasons hold.
    const MARKER: &str = "MARKER-7f3a";

    fn holds(bytes: &[u8]) -> bool {
        bytes.windows(MARKER.len()).any(|w| w == MARKER.as_bytes())
    }

    /// A runner of `A`, encrypted if `encrypted`, owning the partition of
    /// agent `a` with `writer` and an empty in-memory store, opened as a
    /// takeover opens it.
    async fn runner_of<A: Agent>(
        writer: FakeWriter,
        encrypted: bool,
    ) -> (Runner<A, FakeWriter>, i32) {
        let mut config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::All,
        );
        config.encrypted = encrypted;
        let (runner, p) = runner_with::<A>(config, writer, Box::new(MemoryStore::default()));
        let restored = runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none() && !restored.has_cells);
        (runner, p)
    }

    /// A command of `agent` at `offset` of commands partition `p` with `payload`.
    fn command(agent: &str, p: i32, offset: i64, payload: &[u8]) -> CommandRecord {
        let mut rec = record("command", "json");
        rec.agent_id = agent.into();
        rec.payload = payload.to_vec();
        rec.call_id = None;
        rec.partition = p;
        rec.offset = offset;
        rec
    }

    /// Asks agent `a` of an [`echo_llm::EchoLlm`] runner a question holding
    /// [`MARKER`] at offset 0; returns the call id of its LLM call.
    async fn ask(runner: &mut Runner<echo_llm::EchoLlm, FakeWriter>, p: i32) -> String {
        let ask = serde_json::to_vec(&echo_llm::Cmd::Ask {
            text: format!("hi {MARKER}"),
        })
        .unwrap();
        runner
            .process("t.commands", vec![command("a", p, 0, &ask)])
            .await
            .unwrap();
        let log = runner.parts[&p].writer.log.lock().unwrap();
        let intent = log
            .journal
            .iter()
            .find(|env| env.kind() == truso_core::Kind::LlmIntent)
            .expect("an LlmIntent record");
        intent.call_id.clone().expect("a call id")
    }

    /// An outcome command of kind `kind` for call `call_id` of agent `a`, as
    /// an executor holding `key` sends it.
    fn outcome(
        p: i32,
        offset: i64,
        kind: &str,
        call_id: &str,
        payload: &[u8],
        reason: Option<&str>,
        key: &AgentKey,
    ) -> CommandRecord {
        let mut payload = payload.to_vec();
        let mut reason = reason.map(str::to_owned);
        let enc = crypt::seal_outcome(
            key,
            &AgentId::from("a"),
            &CallId::from(call_id),
            &mut payload,
            &mut reason,
        )
        .unwrap();
        let mut rec = command("a", p, offset, &payload);
        rec.kind = kind.into();
        rec.call_id = Some(call_id.into());
        rec.reason.clone_from(&reason);
        if let Some(reason) = &reason {
            rec.headers
                .push((headers::REASON.into(), reason.clone().into_bytes()));
        }
        rec.headers.push((headers::ENC.into(), enc.into_bytes()));
        rec
    }

    fn header_of<'a>(rec: &'a DeadRecord, name: &str) -> Option<&'a [u8]> {
        rec.headers
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_slice())
    }

    #[tokio::test]
    async fn runner_steps_with_the_agent_types_conversation_policy() {
        use crate::test_support::{Talk, TalkCmd, policy};
        let mut config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::All,
        );
        config.conversation = Some(policy(2, 1));
        let (mut runner, p) = runner_with::<Talk>(
            config,
            FakeWriter::new([]),
            Box::new(MemoryStore::default()),
        );
        let say = |offset, text: &str| {
            let payload = serde_json::to_vec(&TalkCmd::Say(text.into())).unwrap();
            command("a", p, offset, &payload)
        };
        runner
            .process("t.commands", vec![say(0, "one")])
            .await
            .unwrap();
        let a = AgentId::from("a");
        let call = runner.parts[&p].cells[&a].conversation.call.clone();
        let call = call.expect("a conversation call").call_id;
        let output = truso_core::LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text {
                    text: "reply".into(),
                }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage::default(),
            model: "fake".into(),
            latency_ms: 3,
        };
        let mut result = command("a", p, 1, &serde_json::to_vec(&output).unwrap());
        result.kind = headers::KIND_LLM_RESULT.into();
        result.call_id = Some(call.to_string());
        runner
            .process("t.commands", vec![result, say(2, "two")])
            .await
            .unwrap();
        // Three turns are over the policy's two: the call is compacted first.
        let cell = &runner.parts[&p].cells[&a];
        assert_eq!(cell.state.replies, 1);
        assert!(cell.conversation.compacting.is_some());
        let log = runner.parts[&p].writer.log.lock().unwrap();
        assert!(log.dead.is_empty(), "{:?}", log.dead);
        assert!(
            log.journal
                .iter()
                .any(|env| env.kind() == truso_core::Kind::CompactionStarted)
        );
    }

    #[tokio::test]
    async fn encrypted_result_command_is_decrypted_before_step() {
        let writer = FakeWriter::new([]);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, true).await;
        let call_id = ask(&mut runner, p).await;
        let key = runner.parts[&p].keys["a"].clone();
        let output = truso_core::LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text {
                    text: format!("echo {MARKER}"),
                }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage::default(),
            model: "fake".into(),
            latency_ms: 3,
        };
        let json = serde_json::to_vec(&output).unwrap();
        let rec = outcome(p, 1, headers::KIND_LLM_RESULT, &call_id, &json, None, &key);
        assert!(!holds(&rec.payload));
        runner.process("t.commands", vec![rec]).await.unwrap();

        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state.answers, [format!("echo {MARKER}")]);
        let log = runner.parts[&p].writer.log.lock().unwrap();
        assert!(log.dead.is_empty(), "{:?}", log.dead);
        // Journaled encrypted again, under the journal's own binding.
        let result = log
            .journal
            .iter()
            .find(|env| env.kind() == truso_core::Kind::LlmResult)
            .expect("an LlmResult record");
        assert!(!holds(&result.payload));
        assert_eq!(result.encryption.as_ref().unwrap().key_id, key.id());
    }

    #[tokio::test]
    async fn sealed_reason_header_reaches_the_journal_re_encrypted() {
        let writer = FakeWriter::new([]);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, true).await;
        let call_id = ask(&mut runner, p).await;
        let key = runner.parts[&p].keys["a"].clone();
        let why = format!("permanent LLM error: refused {MARKER}");
        let rec = outcome(
            p,
            1,
            headers::KIND_LLM_FAILED,
            &call_id,
            b"",
            Some(&why),
            &key,
        );
        let sent_reason = rec.reason.clone().unwrap();
        assert!(sent_reason.starts_with("enc:"));
        // The empty payload is sealed too, and truso-enc marks it.
        assert!(!rec.payload.is_empty());
        assert!(rec.headers.iter().any(|(k, _)| k == headers::ENC));
        runner.process("t.commands", vec![rec]).await.unwrap();

        let log = runner.parts[&p].writer.log.lock().unwrap();
        assert!(log.dead.is_empty(), "{:?}", log.dead);
        let failed = log
            .journal
            .iter()
            .find(|env| env.kind() == truso_core::Kind::LlmFailed)
            .expect("an LlmFailed record");
        let reason = failed.reason.as_deref().expect("a reason");
        assert!(reason.starts_with("enc:"), "{reason}");
        assert_ne!(reason, sent_reason, "the outcome's sealed bytes journaled");
        assert_eq!(open_reason(&key, failed), why);
    }

    /// Processes, in one batch, a client command of agent `a` at offset 1
    /// with `enc` as its `truso-enc` header, a reason holding [`MARKER`]
    /// and `call_id`, then `Add 1` at offset 2; returns the runner's log
    /// and the counter value after.
    async fn with_enc_header(
        enc: &[u8],
        call_id: Option<&str>,
        payload: impl FnOnce(&AgentKey) -> Vec<u8>,
    ) -> (Arc<Mutex<WriterLog>>, Option<i64>) {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        let key = runner.parts[&p].keys["a"].clone();
        let mut forged = command("a", p, 1, &payload(&key));
        forged.call_id = call_id.map(str::to_owned);
        forged.reason = Some(format!("why {MARKER}"));
        forged.headers = vec![
            (headers::REASON.into(), format!("why {MARKER}").into_bytes()),
            (headers::ENC.into(), enc.to_vec()),
        ];
        runner
            .process("t.commands", vec![forged, add_one(p, 2)])
            .await
            .unwrap();
        (log, value(&runner, p))
    }

    fn assert_bad_encryption(log: &WriterLog) {
        assert_eq!(log.committed, [1, 3], "one transaction for the batch");
        assert_eq!(log.dead, [(1, DeadReason::BadEncryption, true)]);
        let dead = &log.dead_records[0];
        assert!(dead.payload.is_empty(), "{dead:?}");
        assert_eq!(header_of(dead, headers::REASON), None, "{dead:?}");
        assert!(dead.headers.iter().all(|(_, v)| !holds(v)), "{dead:?}");
    }

    #[tokio::test]
    async fn forged_enc_header_on_a_client_command_is_dead_lettered() {
        let forged = b"deadbeefdeadbeef:aes-256-gcm:AAAAAAAAAAAAAAAA";
        // A client command: no call id.
        let (log, value) = with_enc_header(forged, None, |_| MARKER.into()).await;
        assert_bad_encryption(&log.lock().unwrap());
        assert_eq!(value, Some(2), "the next command was not processed");
        // With a call id: a key the agent does not hold.
        let (log, value) = with_enc_header(forged, Some("a:2"), |_| MARKER.into()).await;
        assert_bad_encryption(&log.lock().unwrap());
        assert_eq!(value, Some(2));
    }

    #[tokio::test]
    async fn garbled_enc_header_is_dead_lettered() {
        let (log, after) = with_enc_header(b"x", Some("a:2"), |_| MARKER.into()).await;
        assert_bad_encryption(&log.lock().unwrap());
        assert_eq!(after, Some(2));

        // A valid header of the agent's key, whose ciphertext was flipped.
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        let key = runner.parts[&p].keys["a"].clone();
        let mut rec = outcome(
            p,
            1,
            headers::KIND_TOOL_RESULT,
            "a:2",
            format!("\"{MARKER}\"").as_bytes(),
            None,
            &key,
        );
        rec.payload[0] ^= 1;
        runner
            .process("t.commands", vec![rec, add_one(p, 2)])
            .await
            .unwrap();
        assert_bad_encryption(&log.lock().unwrap());
        assert_eq!(value(&runner, p), Some(2));
    }

    #[tokio::test]
    async fn misplaced_command_of_an_encrypted_type_is_dead_lettered_without_payload_and_creates_no_key()
     {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let elsewhere = (0..)
            .map(|i| format!("y{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        let mut misplaced = marked(&elsewhere, p, 1, 5);
        misplaced.reason = Some(format!("why {MARKER}"));
        misplaced
            .headers
            .push((headers::REASON.into(), format!("why {MARKER}").into_bytes()));
        // Alone (the single dead letter path), then in a batch.
        runner
            .process("t.commands", vec![misplaced.clone()])
            .await
            .unwrap();
        misplaced.offset = 3;
        runner
            .process("t.commands", vec![marked("a", p, 2, 1), misplaced])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead,
            [
                (1, DeadReason::Misplaced, true),
                (3, DeadReason::Misplaced, true)
            ]
        );
        for dead in &log.dead_records {
            assert!(dead.payload.is_empty(), "{dead:?}");
            assert!(dead.truncated.is_some_and(|n| n > 0), "{dead:?}");
            assert_eq!(header_of(dead, headers::REASON), None, "{dead:?}");
        }
        let agents: Vec<&str> = log.keys_put.iter().map(|(a, _)| a.as_str()).collect();
        assert_eq!(agents, ["a"], "a key for the misplaced agent");
        drop(log);
        assert!(!runner.parts[&p].keys.contains_key(&elsewhere));
    }

    /// An agent keeping each command's text; folding a text that starts
    /// with `boom` panics.
    struct Brittle;

    impl Agent for Brittle {
        const TYPE: &'static str = "brittle";
        type State = Vec<String>;
        type Command = String;
        type Event = String;

        fn handle(
            _state: &Vec<String>,
            input: truso_core::Input<String>,
            _ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<String> {
            match input {
                truso_core::Input::Command(text) => truso_core::Decision::Accept(vec![text]),
                _ => truso_core::Decision::Reject("commands only".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            assert!(!event.starts_with("boom"), "brittle");
            state.push(event.clone());
        }
    }

    /// A command of `agent` at `offset` of `p` whose fold panics, holding [`MARKER`].
    fn boom(agent: &str, p: i32, offset: i64) -> CommandRecord {
        let text = serde_json::to_vec(&format!("boom {MARKER}")).unwrap();
        command(agent, p, offset, &text)
    }

    /// Asserts that `dead` is sealed for agent `agent` with `key`, and opens
    /// to `plain`.
    fn assert_sealed_dead(dead: &DeadRecord, agent: &str, key: &AgentKey, plain: &[u8]) {
        assert!(!holds(&dead.payload), "plaintext dead letter: {dead:?}");
        let value = header_of(dead, headers::DEAD_ENC).expect("truso-dead-enc");
        let enc = truso_crypt::EncHeader::parse(std::str::from_utf8(value).unwrap()).unwrap();
        assert_eq!(enc.key_id, key.id());
        let aad = truso_crypt::Aad::Dead {
            agent_id: agent,
            partition: dead.partition,
            offset: dead.offset,
        };
        let opened = truso_crypt::open(key, &aad, &enc.nonce, &dead.payload).unwrap();
        assert_eq!(opened, plain);
    }

    #[tokio::test]
    async fn panicking_command_of_an_encrypted_type_is_dead_lettered_encrypted() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<Brittle>(writer, true).await;
        let fine = serde_json::to_vec("fine").unwrap();
        runner
            .process("t.commands", vec![command("a", p, 0, &fine)])
            .await
            .unwrap();
        let key = runner.parts[&p].keys["a"].clone();
        let rec = boom("a", p, 1);
        runner
            .process("t.commands", vec![rec.clone(), command("a", p, 2, &fine)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(1, DeadReason::AgentPanic, false)]);
        assert_sealed_dead(&log.dead_records[0], "a", &key, &rec.payload);
        assert_eq!(log.keys_put.len(), 1, "a second key: {:?}", log.keys_put);
    }

    #[tokio::test]
    async fn dead_letter_of_a_new_agent_puts_its_key_in_the_same_transaction() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<Brittle>(writer, true).await;
        let other = (0..)
            .map(|i| format!("z{i}"))
            .find(|id| partition_for(id, PARTS) == p && id != "a")
            .unwrap();
        // Alone (the single dead letter path), then in a batch with
        // another agent's command.
        let first = boom("a", p, 0);
        runner
            .process("t.commands", vec![first.clone()])
            .await
            .unwrap();
        let fine = serde_json::to_vec("fine").unwrap();
        let second = boom(&other, p, 2);
        runner
            .process(
                "t.commands",
                vec![command("a", p, 1, &fine), second.clone()],
            )
            .await
            .unwrap();
        let (key_a, key_other) = {
            let keys = &runner.parts[&p].keys;
            (keys["a"].clone(), keys[&other].clone())
        };
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [1, 3]);
            assert_eq!(
                log.dead,
                [
                    (0, DeadReason::AgentPanic, false),
                    (2, DeadReason::AgentPanic, false)
                ]
            );
            assert_eq!(
                log.keys_put,
                [
                    ("a".to_owned(), key_a.id().to_owned()),
                    (other.clone(), key_other.id().to_owned())
                ]
            );
            let order: Vec<&str> = log.order.iter().map(String::as_str).collect();
            assert_eq!(order[..2], ["put_key a", "dead 0"], "{order:?}");
            let put = order
                .iter()
                .position(|o| *o == format!("put_key {other}"))
                .unwrap();
            let dead = order.iter().position(|o| *o == "dead 2").unwrap();
            assert!(put < dead, "{order:?}");
            assert_sealed_dead(&log.dead_records[0], "a", &key_a, &first.payload);
            assert_sealed_dead(&log.dead_records[1], &other, &key_other, &second.payload);
        }
        // The store records both key ids.
        let end = log_end(&runner, p);
        let restored = runner.parts[&p]
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(restored.key_ids[&AgentId::from("a")], key_a.id());
        assert_eq!(
            restored.key_ids[&AgentId::from(other.as_str())],
            key_other.id()
        );
    }

    #[tokio::test]
    async fn dead_letters_from_the_source_of_an_encrypted_type() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let base = DeadRecord {
            partition: p,
            offset: 0,
            key: None,
            payload: MARKER.into(),
            headers: vec![(headers::REASON.into(), MARKER.into())],
            reason: DeadReason::NoKey,
            truncated: None,
        };
        // No key: no agent to seal for, stripped.
        runner
            .dead_letter("t.commands", base.clone())
            .await
            .unwrap();
        // A header that is not UTF-8, of agent `a` here: sealed with a new key.
        let bad_header = DeadRecord {
            offset: 1,
            key: Some(b"a".to_vec()),
            reason: DeadReason::BadHeader,
            ..base.clone()
        };
        runner
            .dead_letter("t.commands", bad_header.clone())
            .await
            .unwrap();
        // The same, of an agent of another partition: stripped, no key.
        let elsewhere = (0..)
            .map(|i| format!("y{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        let misplaced = DeadRecord {
            offset: 2,
            key: Some(elsewhere.clone().into_bytes()),
            ..bad_header.clone()
        };
        runner.dead_letter("t.commands", misplaced).await.unwrap();

        let key = runner.parts[&p].keys["a"].clone();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [1, 2, 3]);
        let [no_key, sealed, other] = &log.dead_records[..] else {
            panic!("{:?}", log.dead_records);
        };
        for stripped in [no_key, other] {
            assert!(stripped.payload.is_empty(), "{stripped:?}");
            assert_eq!(stripped.truncated, Some(MARKER.len()));
            assert_eq!(header_of(stripped, headers::REASON), None);
        }
        assert_sealed_dead(sealed, "a", &key, MARKER.as_bytes());
        // The client's plaintext reason is not kept beside the sealed payload.
        assert_eq!(header_of(sealed, headers::REASON), None);
        assert!(sealed.headers.iter().all(|(_, v)| !holds(v)));
        assert_eq!(log.keys_put, [("a".to_owned(), key.id().to_owned())]);
        drop(log);
        assert!(!runner.parts[&p].keys.contains_key(&elsewhere));
    }

    /// Asserts that `dead` holds no payload, no reason header and no
    /// [`MARKER`], and says how long its payload was.
    fn assert_stripped_dead(dead: &DeadRecord, len: usize) {
        assert!(dead.payload.is_empty(), "plaintext payload kept");
        assert_eq!(dead.truncated, Some(len));
        assert_eq!(header_of(dead, headers::REASON), None, "reason kept");
        assert!(dead.headers.iter().all(|(_, v)| !holds(v)), "marker kept");
    }

    #[tokio::test]
    async fn bad_header_dead_letter_with_an_unverified_enc_header_is_stripped() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        // A `truso-enc` header no one checked: the source could not decode
        // another header of the record.
        let forged = DeadRecord {
            partition: p,
            offset: 0,
            key: Some(b"a".to_vec()),
            payload: MARKER.into(),
            headers: vec![
                (headers::REASON.into(), MARKER.into()),
                (headers::ENC.into(), b"forged".to_vec()),
            ],
            reason: DeadReason::BadHeader,
            truncated: None,
        };
        runner.dead_letter("t.commands", forged).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(0, DeadReason::BadHeader, true)]);
        assert_stripped_dead(&log.dead_records[0], MARKER.len());
        assert!(log.keys_put.is_empty(), "a key created");
    }

    #[tokio::test]
    async fn blob_missing_dead_letter_with_an_unverified_enc_header_is_stripped() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs).await;
        runner.config.encrypted = true;
        // The blob is fetched before `open_command` checks `truso-enc`.
        let missing = truso_blob::BlobRef::of(b"never stored", "application/json");
        let mut rec = grow_by_ref(p, 0, missing.to_header().as_bytes());
        rec.payload = MARKER.into();
        rec.reason = Some(MARKER.into());
        rec.headers.extend([
            (headers::REASON.into(), MARKER.into()),
            (headers::ENC.into(), b"forged".to_vec()),
        ]);
        // Alone (the single dead letter path), then in a batch.
        runner
            .process("t.commands", vec![rec.clone()])
            .await
            .unwrap();
        rec.offset = 1;
        runner
            .process("t.commands", vec![rec, grow_by(p, 2, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead,
            [
                (0, DeadReason::BlobMissing, true),
                (1, DeadReason::BlobMissing, true)
            ]
        );
        for dead in &log.dead_records {
            assert_stripped_dead(dead, MARKER.len());
        }
    }

    #[tokio::test]
    async fn erase_order_with_a_blob_header_fetches_nothing() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(truso_blob::ObjectBlobStore::memory());
        let (mut runner, p) = big_runner(writer, blobs).await;
        runner.config.encrypted = true;
        runner
            .process("t.commands", vec![grow_by(p, 0, 1)])
            .await
            .unwrap();
        // Its payload is discarded, so the blob it names is never read: a
        // missing one does not dead-letter the order.
        let missing = truso_blob::BlobRef::of(b"never stored", "application/json");
        let mut order = erase("a", p, 1);
        order
            .headers
            .push((headers::BLOB.into(), missing.to_header().into_bytes()));
        runner.process("t.commands", vec![order]).await.unwrap();
        let log = log.lock().unwrap();
        assert!(log.dead.is_empty(), "{:?}", log.dead);
        assert_eq!(log.journal.last().unwrap().kind(), truso_core::Kind::Erased);
        drop(log);
        assert!(runner.parts[&p].cells[&AgentId::from("a")].erased);
    }

    #[tokio::test]
    async fn too_large_dead_letter_of_an_encrypted_type_falls_back_to_no_payload() {
        let mut writer = FakeWriter::new([]);
        writer.max_payload = Some(200);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let mut rec = marked("a", p, 0, 1);
        rec.payload.extend([b' '; 300]);
        rec.headers
            .push((headers::REASON.into(), b"why marker".to_vec()));

        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.aborted, 2,
            "the step, then the dead record with its sealed payload"
        );
        assert_eq!(log.committed, [1]);
        assert_eq!(log.dead, [(0, DeadReason::TooLarge, true)]);
        let dead = &log.dead_records[0];
        assert!(dead.payload.is_empty(), "payload kept");
        assert!(dead.truncated.is_some_and(|n| n > 300));
        assert_eq!(
            header_of(dead, headers::DEAD_ENC),
            None,
            "truso-dead-enc kept"
        );
        assert_eq!(header_of(dead, headers::REASON), None, "reason kept");
        assert!(dead.headers.iter().all(|(_, v)| !holds_marker(v)));
        // The key the sealing attempt created is committed with the record
        // (though its payload was dropped) and held.
        let unit = log.units.last().unwrap();
        assert!(unit.contains(&"put_key a".to_owned()), "{unit:?}");
        assert!(unit.contains(&"dead 0".to_owned()), "{unit:?}");
        drop(log);
        assert!(runner.parts[&p].keys.contains_key("a"));
    }

    #[tokio::test]
    async fn unencrypted_types_dead_letters_are_unchanged() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<Brittle>(writer, false).await;
        let elsewhere = (0..)
            .map(|i| format!("y{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        let mut misplaced = command(&elsewhere, p, 0, MARKER.as_bytes());
        misplaced.reason = Some(MARKER.into());
        misplaced
            .headers
            .push((headers::REASON.into(), MARKER.into()));
        let panicking = boom("a", p, 1);
        let fine = serde_json::to_vec("fine").unwrap();
        let commands = vec![
            misplaced.clone(),
            panicking.clone(),
            command("a", p, 2, &fine),
        ];
        runner.process("t.commands", commands).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead_records,
            [
                misplaced.into_dead(DeadReason::Misplaced),
                panicking.into_dead(DeadReason::AgentPanic)
            ]
        );
        assert!(log.keys_put.is_empty());
        drop(log);
        assert!(runner.parts[&p].keys.is_empty());
    }

    /// Runs a [`Caller`] runner, encrypted if `encrypted`, whose agent `a`
    /// calls [`PROBE`] at offset 0; then processes `outcome(call_id, key)`,
    /// with the key `a` holds if any, at offset 1. Returns the log and the
    /// key.
    async fn caller_outcome(
        encrypted: bool,
        outcome: impl FnOnce(&str, Option<&AgentKey>) -> CommandRecord,
    ) -> (Arc<Mutex<WriterLog>>, Option<AgentKey>) {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<Caller>(writer, encrypted).await;
        runner
            .process("t.commands", vec![command("a", p, 0, b"null")])
            .await
            .unwrap();
        let call_id = {
            let log = log.lock().unwrap();
            let intent = log
                .journal
                .iter()
                .find(|env| env.kind() == truso_core::Kind::ToolIntent)
                .expect("a ToolIntent record");
            intent.call_id.clone().expect("a call id")
        };
        let key = runner.parts[&p].keys.get("a").cloned();
        let mut rec = outcome(&call_id, key.as_ref());
        rec.partition = p;
        runner.process("t.commands", vec![rec]).await.unwrap();
        (log, key)
    }

    /// The reason of the `ToolFailed` record journaled, opened with `key` if given.
    fn tool_failed_reason(log: &WriterLog, key: Option<&AgentKey>) -> String {
        let failed = log
            .journal
            .iter()
            .find(|env| env.kind() == truso_core::Kind::ToolFailed)
            .expect("a ToolFailed record");
        match key {
            Some(key) => open_reason(key, failed),
            None => failed.reason.clone().expect("a reason"),
        }
    }

    /// A `tool_failed` command for `call_id` of `a` at offset 1, sent in
    /// plaintext with `reason`.
    fn plain_failure(call_id: &str, reason: &str) -> CommandRecord {
        let mut rec = command("a", 0, 1, b"");
        rec.kind = headers::KIND_TOOL_FAILED.into();
        rec.call_id = Some(call_id.into());
        rec.reason = Some(reason.into());
        rec.headers
            .push((headers::REASON.into(), reason.as_bytes().to_vec()));
        rec
    }

    #[tokio::test]
    async fn enc_prefixed_reason_without_a_header_is_applied_as_is() {
        let why = "enc: unsupported";
        // An unencrypted type, and an agent that holds a key: without
        // truso-enc the reason is plaintext, whatever its prefix.
        for encrypted in [false, true] {
            let (log, key) =
                caller_outcome(encrypted, |call_id, _| plain_failure(call_id, why)).await;
            assert_eq!(key.is_some(), encrypted);
            let log = log.lock().unwrap();
            assert!(log.dead.is_empty(), "dead-lettered: {:?}", log.dead);
            assert_eq!(tool_failed_reason(&log, key.as_ref()), why);
        }
    }

    #[tokio::test]
    async fn sealed_status_reason_starting_with_enc_opens_to_the_same_text() {
        let why = "enc: unsupported";
        let (log, key) = caller_outcome(true, |call_id, key| {
            let key = key.expect("a key");
            let rec = outcome(
                0,
                1,
                headers::KIND_TOOL_FAILED,
                call_id,
                b"",
                Some(why),
                key,
            );
            assert_ne!(rec.reason.as_deref(), Some(why), "not sealed on the wire");
            rec
        })
        .await;
        let log = log.lock().unwrap();
        assert!(log.dead.is_empty(), "dead-lettered: {:?}", log.dead);
        assert_eq!(tool_failed_reason(&log, key.as_ref()), why);
    }

    #[tokio::test]
    async fn enc_header_with_a_plaintext_reason_is_dead_lettered() {
        let (log, _) = caller_outcome(true, |call_id, key| {
            let key = key.expect("a key");
            let mut rec = outcome(0, 1, headers::KIND_TOOL_FAILED, call_id, b"", None, key);
            rec.reason = Some(format!("why {MARKER}"));
            rec.headers
                .push((headers::REASON.into(), format!("why {MARKER}").into_bytes()));
            rec
        })
        .await;
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(1, DeadReason::BadEncryption, true)]);
        let dead = &log.dead_records[0];
        assert!(dead.payload.is_empty(), "{dead:?}");
        assert_eq!(header_of(dead, headers::REASON), None, "{dead:?}");
        assert!(
            !log.journal
                .iter()
                .any(|env| env.kind() == truso_core::Kind::ToolFailed)
        );
    }

    /// An LLM provider whose every call fails for good with a text holding [`MARKER`].
    struct Refusing;

    impl LlmProvider for Refusing {
        fn complete<'a>(
            &'a self,
            _req: &'a truso_core::LlmRequest,
        ) -> std::pin::Pin<
            Box<
                dyn Future<Output = Result<truso_core::LlmOutput, truso_effects::LlmError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(std::future::ready(Err(truso_effects::LlmError::Permanent(
                format!("refused {MARKER}"),
            ))))
        }
    }

    #[tokio::test]
    async fn keyless_agent_of_an_encrypted_type_logs_no_content_of_a_recovered_call() {
        let run = |encrypted: bool| async move {
            let (lines, _guard) = crate::crypt::captured::Lines::capture();
            let mut config = test_config(
                Arc::new(SystemClock::new()),
                ToolRegistry::default(),
                AllowList::All,
            );
            config.encrypted = encrypted;
            config.llm = Some(Arc::new(Refusing));
            let (mut runner, p) = runner_with::<echo_llm::EchoLlm>(
                config,
                FakeWriter::new([]),
                Box::new(MemoryStore::default()),
            );
            // Journaled before the type was encrypted: `a` has no key.
            assert!(runner.parts[&p].keys.is_empty());
            let origin = Origin::Recovered {
                opened_at: Duration::ZERO,
            };
            let llm = EffectRequest::Llm {
                call_id: CallId::from("a:2"),
                request: truso_core::LlmRequest::prompt("m", format!("hi {MARKER}"), 16),
            };
            let tool = EffectRequest::Tool {
                call_id: CallId::from("a:4"),
                request: truso_core::ToolRequest {
                    tool: format!("t-{MARKER}"),
                    args: serde_json::json!({ "q": MARKER }),
                },
                retries: 0,
            };
            runner.hand_off(&AgentId::from("a"), p, llm, origin);
            runner.hand_off(&AgentId::from("a"), p, tool, origin);
            // Both calls fail before their send: wait for their lines.
            let logged = |text: &str| lines.all().iter().any(|l| l.contains(text));
            tokio::time::timeout(Duration::from_secs(10), async {
                while !(logged("LLM call failed") && logged("fails the check")) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the calls did not fail");
            lines.all()
        };
        // Unencrypted: request, tool and error text are logged, so the
        // capture works.
        let lines = run(false).await;
        for text in [
            format!("hi {MARKER}"),
            format!("refused {MARKER}"),
            format!("t-{MARKER}"),
        ] {
            assert!(
                lines.iter().any(|l| l.contains(&text)),
                "capture saw no {text}: {lines:?}"
            );
        }
        let lines = run(true).await;
        assert!(
            lines.iter().any(|l| l.contains("permanent (")),
            "no kind logged: {lines:?}"
        );
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
    }

    #[tokio::test]
    async fn hand_off_of_an_encrypted_agent_logs_no_effect_content() {
        let run = |encrypted: bool| async move {
            let (lines, _guard) = crate::crypt::captured::Lines::capture();
            let writer = FakeWriter::new([]);
            let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, encrypted).await;
            ask(&mut runner, p).await;
            lines.all()
        };
        // Unencrypted: the request is logged, so the capture works.
        let lines = run(false).await;
        assert!(
            lines.iter().any(|l| l.contains(MARKER)),
            "capture saw no request: {lines:?}"
        );
        let lines = run(true).await;
        let dispatching: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("dispatching effect"))
            .collect();
        assert_eq!(dispatching.len(), 1, "{lines:?}");
        let line = dispatching[0];
        assert!(line.contains("kind=llm"), "{line}");
        assert!(line.contains("call_id=a:"), "{line}");
        assert!(line.contains("request_bytes="), "{line}");
        for line in &lines {
            assert!(!line.contains(MARKER), "content logged: {line}");
        }
    }

    // ---- Erase -------------------------------------------------------------

    /// An erase order for `agent` at `offset` of commands partition `p`:
    /// an empty command with `truso-control: <value>`.
    fn control(agent: &str, p: i32, offset: i64, value: &str) -> CommandRecord {
        let mut rec = command(agent, p, offset, b"");
        rec.command_id = None;
        rec.headers
            .push((headers::CONTROL.into(), value.as_bytes().to_vec()));
        rec
    }

    fn erase(agent: &str, p: i32, offset: i64) -> CommandRecord {
        control(agent, p, offset, headers::CONTROL_ERASE)
    }

    /// The kinds of the journal records of `agent` in `log`, in append order.
    fn kinds_of(log: &WriterLog, agent: &str) -> Vec<truso_core::Kind> {
        log.journal
            .iter()
            .filter(|env| env.agent_id == agent)
            .map(|env| env.kind())
            .collect()
    }

    /// Asserts that `dead` is the dead letter of a command for an erased
    /// agent: reason `erased`, no payload, no reason header, no marker.
    fn assert_erased_dead(dead: &DeadRecord) {
        assert_eq!(dead.reason, DeadReason::Erased, "{dead:?}");
        assert!(dead.payload.is_empty(), "{dead:?}");
        assert!(dead.truncated.is_some(), "{dead:?}");
        assert_eq!(header_of(dead, headers::REASON), None, "{dead:?}");
        assert!(dead.headers.iter().all(|(_, v)| !holds(v)), "{dead:?}");
    }

    /// An encrypted counter runner whose agent `a` took `Add 5` at offset 0
    /// (so it has a key) and was erased at offset 1.
    async fn erased_runner() -> (Runner<Counter, FakeWriter>, i32, Arc<Mutex<WriterLog>>) {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        assert!(runner.parts[&p].keys.contains_key("a"));
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        (runner, p, log)
    }

    #[tokio::test]
    async fn erase_appends_erased_deletes_the_key_and_erases_commands_in_one_transaction() {
        let (_runner, _p, log) = erased_runner().await;
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [1, 2]);
        let erased = log.journal.last().unwrap();
        assert_eq!(erased.kind(), truso_core::Kind::Erased);
        assert!(erased.payload.is_empty(), "{erased:?}");
        assert_eq!(erased.encryption, None, "{erased:?}");
        assert_eq!(erased.reason, None, "{erased:?}");
        // The erased marker, at the erased cell's next seq, ends the unit.
        assert_eq!(
            log.units.last().unwrap(),
            &[
                format!("journal a {}", erased.seq),
                "delete_key a".to_owned(),
                "erase_commands a".to_owned(),
                format!("snapshot a {}", erased.seq + 1),
            ]
        );
        assert_eq!(log.keys_deleted, ["a"]);
    }

    #[tokio::test]
    async fn erase_removes_the_key_and_marks_the_cell() {
        let (runner, p, log) = erased_runner().await;
        let part = &runner.parts[&p];
        assert!(!part.keys.contains_key("a"), "key kept in memory");
        let cell = &part.cells[&AgentId::from("a")];
        assert!(cell.erased);
        assert_eq!(cell.state, <Counter as Agent>::State::default());
        assert!(cell.pending_calls.is_empty());
        let erased_seq = log.lock().unwrap().journal.last().unwrap().seq;
        assert_eq!(cell.next_seq, erased_seq + 1);
        assert_store_matches(&runner, p).await;
        // The store keeps the erased marker cell and no key id.
        let end = log_end(&runner, p);
        let restored = part
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(stored_cells::<Counter>(&runner.parts[&p].store).await[&AgentId::from("a")].erased);
        assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
    }

    #[tokio::test]
    async fn commands_after_erase_in_the_same_batch_are_dead_lettered_erased() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let batch = vec![
            marked("a", p, 0, 1),
            erase("a", p, 1),
            marked("a", p, 2, 2),
            marked("a", p, 3, 3),
        ];
        runner.process("t.commands", batch).await.unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [4], "one transaction");
            use truso_core::Kind;
            let kinds = kinds_of(&log, "a");
            assert_eq!(
                kinds.last(),
                Some(&Kind::Erased),
                "a record after the erase"
            );
            assert_eq!(
                kinds.iter().filter(|k| **k == Kind::InputReceived).count(),
                1,
                "{kinds:?}"
            );
            assert_eq!(
                log.dead,
                [(2, DeadReason::Erased, true), (3, DeadReason::Erased, true)]
            );
            for dead in &log.dead_records {
                assert_erased_dead(dead);
            }
            let unit = &log.units[0];
            let erase_at = unit.iter().position(|c| c == "delete_key a").unwrap();
            assert!(unit[erase_at..].contains(&"dead 2".to_owned()), "{unit:?}");
            assert_eq!(
                unit.iter().filter(|c| *c == "erase_commands a").count(),
                3,
                "{unit:?}"
            );
        }
        // The key created for the first command is not held after the erase.
        assert!(!runner.parts[&p].keys.contains_key("a"));
        assert!(runner.parts[&p].cells[&AgentId::from("a")].erased);
        assert_store_matches(&runner, p).await;
        let end = log_end(&runner, p);
        let restored = runner.parts[&p]
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
    }

    #[tokio::test]
    async fn command_after_erase_is_dead_lettered_without_payload_and_blanked() {
        let (mut runner, p, log) = erased_runner().await;
        let journaled = log.lock().unwrap().journal.len();
        let other = agents_in(p, 2)[1].clone();
        // Alone (the single dead letter path), then in a batch.
        runner
            .process("t.commands", vec![marked("a", p, 2, 1)])
            .await
            .unwrap();
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 3, 1), add_to(&other, p, 4, 7)],
            )
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead,
            [(2, DeadReason::Erased, true), (3, DeadReason::Erased, true)]
        );
        for dead in &log.dead_records {
            assert_erased_dead(dead);
        }
        let units = &log.units[log.units.len() - 2..];
        assert_eq!(units[0], ["dead 2", "erase_commands a"]);
        assert!(
            units[1].contains(&"erase_commands a".to_owned()),
            "{units:?}"
        );
        let after: Vec<&Envelope> = log.journal[journaled..].iter().collect();
        assert!(after.iter().all(|env| env.agent_id == other), "{after:?}");
        assert_eq!(log.keys_deleted, ["a"], "deleted again");
        let puts: Vec<&str> = log.keys_put.iter().map(|(a, _)| a.as_str()).collect();
        assert_eq!(puts, ["a", other.as_str()], "a key created again");
        drop(log);
        assert_eq!(value_of(&runner, p, &other), Some(7));
        assert!(!runner.parts[&p].keys.contains_key("a"));
    }

    #[tokio::test]
    async fn late_result_after_erase_is_dead_lettered() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, true).await;
        let call_id = ask(&mut runner, p).await;
        // The call captured the key before the erase.
        let key = runner.parts[&p].keys["a"].clone();
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        let output = serde_json::to_vec(&truso_core::LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text {
                    text: format!("echo {MARKER}"),
                }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage::default(),
            model: "fake".into(),
            latency_ms: 3,
        })
        .unwrap();
        let late = outcome(
            p,
            2,
            headers::KIND_LLM_RESULT,
            &call_id,
            &output,
            None,
            &key,
        );
        let why = format!("refused {MARKER}");
        let failed = outcome(
            p,
            3,
            headers::KIND_LLM_FAILED,
            &call_id,
            b"",
            Some(&why),
            &key,
        );
        // Alone (the single dead letter path), then in a batch with
        // another agent's command.
        runner.process("t.commands", vec![late]).await.unwrap();
        let other = agents_in(p, 2)[1].clone();
        let hello = serde_json::to_vec(&echo_llm::Cmd::Ask {
            text: "hello".into(),
        })
        .unwrap();
        runner
            .process("t.commands", vec![failed, command(&other, p, 4, &hello)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead,
            [(2, DeadReason::Erased, true), (3, DeadReason::Erased, true)]
        );
        for dead in &log.dead_records {
            assert_erased_dead(dead);
        }
        let of_a: Vec<truso_core::Kind> = kinds_of(&log, "a");
        assert_eq!(
            of_a.last(),
            Some(&truso_core::Kind::Erased),
            "a record after the erase"
        );
        assert!(log.journal.iter().any(|env| env.agent_id == other));
    }

    #[tokio::test]
    async fn second_erase_is_dead_lettered() {
        let (mut runner, p, log) = erased_runner().await;
        runner
            .process("t.commands", vec![erase("a", p, 2)])
            .await
            .unwrap();
        // In a batch too.
        runner
            .process("t.commands", vec![erase("a", p, 3), erase("a", p, 4)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        let erased = log
            .journal
            .iter()
            .filter(|env| env.kind() == truso_core::Kind::Erased)
            .count();
        assert_eq!(erased, 1);
        assert_eq!(log.journal.last().unwrap().kind(), truso_core::Kind::Erased);
        assert_eq!(
            log.dead,
            [
                (2, DeadReason::Erased, true),
                (3, DeadReason::Erased, true),
                (4, DeadReason::Erased, true)
            ]
        );
        assert_eq!(log.keys_deleted, ["a"]);
    }

    #[tokio::test]
    async fn erase_of_an_agent_without_records_writes_erased_at_seq_1() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![erase("a", p, 0)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            let [erased] = &log.journal[..] else {
                panic!("{:?}", log.journal);
            };
            assert_eq!((erased.kind(), erased.seq), (truso_core::Kind::Erased, 1));
            assert_eq!(erased.encryption, None);
            assert!(log.keys_put.is_empty(), "a key created: {:?}", log.keys_put);
            assert_eq!(
                log.units[0],
                [
                    "journal a 1",
                    "delete_key a",
                    "erase_commands a",
                    "snapshot a 2"
                ]
            );
        }
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert!(cell.erased);
        assert_eq!(cell.next_seq, 2);
        assert!(runner.parts[&p].keys.is_empty());
        // The id is unusable.
        runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap();
        assert_eq!(log.lock().unwrap().dead, [(1, DeadReason::Erased, true)]);
    }

    #[tokio::test]
    async fn erase_is_refused_for_an_unencrypted_agent() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner
            .process("t.commands", vec![erase("a", p, 0), add_one(p, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        let rejected = &log.journal[0];
        assert_eq!(rejected.kind(), truso_core::Kind::InputRejected);
        assert_eq!(rejected.reason.as_deref(), Some("not_encrypted"));
        assert!(log.keys_deleted.is_empty());
        assert!(log.commands_erased.is_empty());
        assert!(log.dead.is_empty());
        drop(log);
        assert_eq!(
            value(&runner, p),
            Some(1),
            "the next command was not processed"
        );
        assert!(!runner.parts[&p].cells[&AgentId::from("a")].erased);
    }

    #[tokio::test]
    async fn erase_is_accepted_after_the_flag_was_turned_off() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 1)])
            .await
            .unwrap();
        runner.config.encrypted = false;
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.journal.last().unwrap().kind(), truso_core::Kind::Erased);
        assert_eq!(log.keys_deleted, ["a"]);
        assert_eq!(log.commands_erased, ["a"]);
        drop(log);
        assert!(runner.parts[&p].keys.is_empty());
        assert!(runner.parts[&p].cells[&AgentId::from("a")].erased);
    }

    #[tokio::test]
    async fn unknown_control_value_is_rejected_as_unknown_kind() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        // Unencrypted, so the journaled reason reads as it is.
        let (mut runner, p) = fake_runner(writer).await;
        runner
            .process("t.commands", vec![control("a", p, 0, "purge")])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        let [rejected] = &log.journal[..] else {
            panic!("{:?}", log.journal);
        };
        assert_eq!(rejected.kind(), truso_core::Kind::InputRejected);
        assert_eq!(rejected.reason.as_deref(), Some("unknown_kind"));
        assert!(log.keys_deleted.is_empty());
        drop(log);
        // The last truso-control header decides.
        let mut twice = control("a", p, 1, "purge");
        twice
            .headers
            .push((headers::CONTROL.into(), headers::CONTROL_ERASE.into()));
        assert_eq!(
            incoming("t", &twice, true).kind,
            IncomingKind::Erase { allowed: true }
        );
        let mut rec = erase("a", p, 1);
        rec.payload = MARKER.into();
        let input = incoming("t", &rec, false);
        assert_eq!(input.kind, IncomingKind::Erase { allowed: false });
        assert!(
            input.payload.is_empty(),
            "the payload of an erase is ignored"
        );
        rec.headers
            .push((headers::CONTROL.into(), b"purge".to_vec()));
        assert_eq!(
            incoming("t", &rec, true).kind,
            IncomingKind::Unknown("control:purge".into())
        );
        // A value that is not UTF-8 (no backend refuses it) is unknown too.
        rec.headers
            .push((headers::CONTROL.into(), b"\xff".to_vec()));
        assert_eq!(
            incoming("t", &rec, true).kind,
            IncomingKind::Unknown("control:\u{fffd}".into())
        );
    }

    #[test]
    fn regenerate_header_decodes() {
        let regenerate = |generators: &[&[u8]]| {
            let mut rec = control("a", 0, 1, headers::CONTROL_REGENERATE);
            rec.payload = MARKER.into();
            for value in generators {
                rec.headers
                    .push((headers::GENERATOR.into(), value.to_vec()));
            }
            incoming("t", &rec, false)
        };
        let generator = |name: Option<&str>| IncomingKind::Regenerate {
            generator: name.map(str::to_owned),
        };
        // Without the header: the policy's own summariser.
        let input = regenerate(&[]);
        assert_eq!(input.kind, generator(None));
        assert!(
            input.payload.is_empty(),
            "the payload of a regenerate is ignored"
        );
        assert_eq!(regenerate(&[b"other"]).kind, generator(Some("other")));
        // An empty value names none.
        assert_eq!(regenerate(&[b""]).kind, generator(None));
        // The last header wins.
        assert_eq!(
            regenerate(&[b"other", b"rolling"]).kind,
            generator(Some("rolling"))
        );
        assert_eq!(regenerate(&[b"other", b""]).kind, generator(None));
        // A later truso-control header still decides over the kind.
        let mut rec = control("a", 0, 1, headers::CONTROL_REGENERATE);
        rec.headers
            .push((headers::CONTROL.into(), headers::CONTROL_ERASE.into()));
        assert_eq!(
            incoming("t", &rec, true).kind,
            IncomingKind::Erase { allowed: true }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_erase_changes_nothing_and_the_retry_erases() {
        let abortable = || Err(StorageError::Abortable("busy".into()));
        // The first command commits; the erase is aborted five times (the
        // runner stops), then once more and committed.
        let writer = FakeWriter::new(std::iter::once(Ok(())).chain((0..6).map(|_| abortable())));
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        let key_id = runner.parts[&p].keys["a"].id().to_owned();
        let err = runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
        let part = &runner.parts[&p];
        assert_eq!(part.keys["a"].id(), key_id, "key dropped by an abort");
        let cell = &part.cells[&AgentId::from("a")];
        assert!(!cell.erased, "cell erased by an abort");
        assert_eq!(cell.state.value, 5);
        assert_store_matches(&runner, p).await;
        let end = log_end(&runner, p);
        let restored = runner.parts[&p]
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert_eq!(restored.key_ids[&AgentId::from("a")], key_id);

        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (1 + 5 + 2, 6));
            assert_eq!(log.committed, [1, 2]);
            assert_eq!(
                log.units[1][1..],
                ["delete_key a", "erase_commands a", "snapshot a 5"]
            );
        }
        assert!(!runner.parts[&p].keys.contains_key("a"));
        assert!(runner.parts[&p].cells[&AgentId::from("a")].erased);
    }

    /// A memory store shared with the test, as a disk outlives a runner.
    #[derive(Clone, Default)]
    struct SharedStore(Arc<Mutex<MemoryStore>>);

    impl StateStore for SharedStore {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            self.0.lock().unwrap().get(key)
        }
        fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
            self.0.lock().unwrap().write(batch)
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            self.0.lock().unwrap().scan_prefix(prefix)
        }
        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            self.0.lock().unwrap().scan_range(start, end, limit)
        }
        fn clear(&mut self) -> Result<(), StateError> {
            self.0.lock().unwrap().clear()
        }
    }

    #[tokio::test]
    async fn fenced_erase_leaves_the_key_in_memory_untouched_and_marks_the_partition_fenced() {
        let writer = FakeWriter::new([Ok(()), Err(StorageError::Fenced)]);
        let log = Arc::clone(&writer.log);
        let disk = SharedStore::default();
        let (mut runner, p) = fake_runner_with_store(writer, Box::new(disk.clone()));
        runner.config.encrypted = true;
        let store = &runner.parts[&p].store;
        store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        let key_id = runner.parts[&p].keys["a"].id().to_owned();
        let end = log_end(&runner, p);
        // The writer is the fake's: keep its log readable after the drop.
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        assert!(runner.fenced.contains_key(&p));
        assert!(!runner.parts.contains_key(&p), "fenced writer kept");
        assert_eq!(log.lock().unwrap().committed, [1]);
        // What the partition's store holds is as before the erase.
        let mut reopened = PartitionStore::new(Box::new(disk), "t", p, Counter::SCHEMA_VERSION);
        let restored = reopened.restore(0, end, &HashSet::new()).unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        let cell = &reopened.cells::<Counter>()[&AgentId::from("a")];
        assert!(!cell.erased);
        assert_eq!(cell.state.value, 5);
        assert_eq!(restored.key_ids[&AgentId::from("a")], key_id);
    }

    #[tokio::test]
    async fn misplaced_erase_command_does_not_erase() {
        for encrypted in [true, false] {
            let writer = FakeWriter::new([]);
            let log = Arc::clone(&writer.log);
            let (mut runner, p) = fake_runner(writer).await;
            runner.config.encrypted = encrypted;
            let elsewhere = (0..)
                .map(|i| format!("y{i}"))
                .find(|id| partition_for(id, PARTS) != p)
                .unwrap();
            // Alone, then in a batch.
            runner
                .process("t.commands", vec![erase(&elsewhere, p, 0)])
                .await
                .unwrap();
            runner
                .process("t.commands", vec![add_one(p, 1), erase(&elsewhere, p, 2)])
                .await
                .unwrap();
            let log = log.lock().unwrap();
            assert_eq!(
                log.dead,
                [
                    (0, DeadReason::Misplaced, encrypted),
                    (2, DeadReason::Misplaced, encrypted)
                ]
            );
            assert!(log.keys_deleted.is_empty());
            assert!(log.journal.iter().all(|env| env.agent_id == "a"));
            // An encrypted type blanks the misplaced command's row here.
            let blanked: Vec<String> = if encrypted {
                vec![elsewhere.clone(), elsewhere.clone()]
            } else {
                Vec::new()
            };
            assert_eq!(log.commands_erased, blanked, "encrypted: {encrypted}");
            drop(log);
            assert!(
                !runner.parts[&p]
                    .cells
                    .contains(&AgentId::from(elsewhere.as_str()))
            );
        }
    }

    #[tokio::test]
    async fn misplaced_command_of_an_encrypted_type_is_blanked_in_its_transaction() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        let elsewhere = (0..)
            .map(|i| format!("y{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 0, 1), marked(&elsewhere, p, 1, 2)],
            )
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.units.len(), 1);
        let unit = &log.units[0];
        let dead = unit.iter().position(|c| c == "dead 1").unwrap();
        assert_eq!(
            unit[dead + 1],
            format!("erase_commands {elsewhere}"),
            "{unit:?}"
        );
    }

    #[tokio::test]
    async fn dead_letter_of_an_erased_agent_creates_no_key() {
        let (mut runner, p, log) = erased_runner().await;
        // A record the source could not decode, of the erased agent.
        let bad_header = DeadRecord {
            partition: p,
            offset: 2,
            key: Some(b"a".to_vec()),
            payload: MARKER.into(),
            headers: vec![(headers::REASON.into(), MARKER.into())],
            reason: DeadReason::BadHeader,
            truncated: None,
        };
        runner.dead_letter("t.commands", bad_header).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.keys_put.len(), 1, "a key created: {:?}", log.keys_put);
        assert_eq!(log.dead, [(2, DeadReason::Erased, true)]);
        assert_erased_dead(&log.dead_records[0]);
        assert_eq!(log.units.last().unwrap(), &["dead 2", "erase_commands a"]);
        drop(log);
        assert!(runner.parts[&p].keys.is_empty());
    }

    #[tokio::test]
    async fn erased_agent_dispatches_nothing() {
        let dispatched = |lines: &[String]| {
            lines
                .iter()
                .filter(|l| l.contains("dispatching effect"))
                .count()
        };
        // A call pending before the erase: nothing handed off after it.
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let writer = FakeWriter::new([]);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, true).await;
        ask(&mut runner, p).await;
        assert_eq!(dispatched(&lines.all()), 1);
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        assert_eq!(dispatched(&lines.all()), 1);
        drop(_guard);

        // A call and the erase in one batch: the call is not handed off. A
        // neighbour's call in the same batch is (the capture sees dispatches).
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, true).await;
        let neighbour = agents_in(p, 2).pop().unwrap();
        let ask = serde_json::to_vec(&echo_llm::Cmd::Ask {
            text: format!("hi {MARKER}"),
        })
        .unwrap();
        runner
            .process(
                "t.commands",
                vec![
                    command("a", p, 0, &ask),
                    command(&neighbour, p, 1, &ask),
                    erase("a", p, 2),
                ],
            )
            .await
            .unwrap();
        let intents = log
            .lock()
            .unwrap()
            .journal
            .iter()
            .filter(|env| env.kind() == truso_core::Kind::LlmIntent)
            .count();
        assert_eq!(intents, 2, "an LLM intent each");
        let lines = lines.all();
        assert_eq!(dispatched(&lines), 1, "{lines:?}");
        assert!(
            lines
                .iter()
                .any(|l| l.contains("dispatching effect") && l.contains(neighbour.as_str())),
            "{lines:?}"
        );
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert!(cell.erased && cell.pending_calls.is_empty());
    }

    // ---- Key loss ----------------------------------------------------------

    /// An encrypted counter runner whose agent `a` took `Add 5` at offset 0
    /// (so it has a key and the store its key id, `k/a`), then lost its key
    /// with no erase recorded: dropped from the key map, and quarantined as
    /// an open finds it from the store. The type is encrypted from then on
    /// if `encrypted`.
    async fn quarantined_runner(
        encrypted: bool,
    ) -> (Runner<Counter, FakeWriter>, i32, Arc<Mutex<WriterLog>>) {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        assert_eq!(log.lock().unwrap().keys_put.len(), 1);
        runner.config.encrypted = encrypted;
        let end = log_end(&runner, p);
        let part = runner.parts.get_mut(&p).unwrap();
        part.keys.remove("a").expect("the key of a");
        let present: HashSet<String> = part.keys.keys().cloned().collect();
        let restored = part
            .store
            .run(move |s| s.restore(0, end, &present))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        part.quarantined = crate::partition::quarantine(
            &HashSet::new(),
            &restored.key_ids,
            &restored.hollow,
            &HashSet::new(),
            &part.keys,
        );
        assert_eq!(part.quarantined, HashSet::from([AgentId::from("a")]));
        (runner, p, log)
    }

    /// Asserts that `dead` is the dead letter of a command for a quarantined
    /// agent: reason `key_missing`, no payload, no reason header, no marker.
    fn assert_key_missing_dead(dead: &DeadRecord) {
        assert_eq!(dead.reason, DeadReason::KeyMissing, "{dead:?}");
        assert!(dead.payload.is_empty(), "{dead:?}");
        assert!(dead.truncated.is_some(), "{dead:?}");
        assert_eq!(header_of(dead, headers::REASON), None, "{dead:?}");
        assert!(dead.headers.iter().all(|(_, v)| !holds(v)), "{dead:?}");
    }

    #[tokio::test]
    async fn command_of_a_quarantined_agent_is_dead_lettered_key_missing() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        let journaled = log.lock().unwrap().journal.len();
        let mut rec = marked("a", p, 1, 1);
        rec.headers
            .push((headers::REASON.into(), format!("why {MARKER}").into_bytes()));
        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(1, DeadReason::KeyMissing, true)]);
        assert_key_missing_dead(&log.dead_records[0]);
        assert_eq!(log.units.last().unwrap(), &["dead 1"]);
        assert_eq!(log.journal.len(), journaled, "journaled for a");
        assert_eq!(log.keys_put.len(), 1, "a key created: {:?}", log.keys_put);
        assert!(log.commands_erased.is_empty());
        drop(log);
        let part = &runner.parts[&p];
        assert!(part.keys.is_empty());
        assert!(part.quarantined.contains(&AgentId::from("a")));
        assert_eq!(value(&runner, p), Some(5));
    }

    #[tokio::test]
    async fn late_result_of_a_quarantined_agent_is_dead_lettered_key_missing() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        let journaled = log.lock().unwrap().journal.len();
        // Results of calls made before the key was lost: one in plaintext,
        // one claiming to be sealed with the lost key.
        let mut plain = command("a", p, 1, format!("\"{MARKER}\"").as_bytes());
        plain.kind = headers::KIND_TOOL_RESULT.into();
        plain.call_id = Some("a:2".into());
        let mut failed = command("a", p, 2, MARKER.as_bytes());
        failed.kind = headers::KIND_LLM_FAILED.into();
        failed.call_id = Some("a:3".into());
        failed.reason = Some(format!("why {MARKER}"));
        failed.headers.extend([
            (headers::REASON.into(), format!("why {MARKER}").into_bytes()),
            (
                headers::ENC.into(),
                b"0123456789abcdef:aes-256-gcm:AAAA".to_vec(),
            ),
        ]);
        runner
            .process("t.commands", vec![plain, failed])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(
            log.dead,
            [
                (1, DeadReason::KeyMissing, true),
                (2, DeadReason::KeyMissing, true)
            ]
        );
        for dead in &log.dead_records {
            assert_key_missing_dead(dead);
        }
        assert_eq!(log.journal.len(), journaled, "journaled for a");
        assert_eq!(log.keys_put.len(), 1, "a key created: {:?}", log.keys_put);
        drop(log);
        assert!(runner.parts[&p].quarantined.contains(&AgentId::from("a")));
        assert_eq!(value(&runner, p), Some(5));
    }

    #[tokio::test]
    async fn quarantined_agent_never_gets_a_new_key() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        // Commands in one transaction, and dead letters that would seal
        // their payload with the agent's key, created if it had none.
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 1, 1), marked("a", p, 2, 2)],
            )
            .await
            .unwrap();
        for (offset, reason) in [(3, DeadReason::BadHeader), (4, DeadReason::TooLarge)] {
            let dead = marked("a", p, offset, 1).into_dead(reason);
            runner.dead_letter("t.commands", dead).await.unwrap();
        }
        let log = log.lock().unwrap();
        assert_eq!(log.keys_put.len(), 1, "a key created: {:?}", log.keys_put);
        assert_eq!(log.dead.len(), 4, "{:?}", log.dead);
        for dead in &log.dead_records {
            assert_key_missing_dead(dead);
        }
        drop(log);
        assert!(runner.parts[&p].keys.is_empty());
    }

    #[tokio::test]
    async fn other_agents_of_the_partition_run() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        let b = agents_in(p, 2).pop().unwrap();
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 1, 1), add_to(&b, p, 2, 3)],
            )
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead, [(1, DeadReason::KeyMissing, true)]);
        let unit = log.units.last().unwrap();
        assert!(unit.contains(&"dead 1".to_owned()), "{unit:?}");
        assert!(unit.contains(&format!("put_key {b}")), "{unit:?}");
        assert!(unit.iter().any(|c| c.starts_with(&format!("journal {b} "))));
        assert!(
            !unit.iter().any(|c| c.starts_with("journal a ")),
            "{unit:?}"
        );
        drop(log);
        assert_eq!(value_of(&runner, p, &b), Some(3));
        assert_eq!(value(&runner, p), Some(5));
        assert!(runner.parts[&p].keys.contains_key(&b));
    }

    #[tokio::test]
    async fn erase_of_a_quarantined_agent_makes_it_erased() {
        // Whatever the flag: the agent has a key id on record.
        for encrypted in [true, false] {
            let (mut runner, p, log) = quarantined_runner(encrypted).await;
            let a = AgentId::from("a");
            let next_seq = runner.parts[&p].cells[&a].next_seq;
            runner
                .process("t.commands", vec![erase("a", p, 1), marked("a", p, 2, 1)])
                .await
                .unwrap();
            {
                let log = log.lock().unwrap();
                let erased = log.journal.last().unwrap();
                assert_eq!(erased.kind(), truso_core::Kind::Erased, "{encrypted}");
                assert_eq!((erased.agent_id.as_str(), erased.seq), ("a", next_seq));
                let unit = log.units.last().unwrap();
                assert_eq!(
                    unit[..3],
                    [
                        format!("journal a {next_seq}"),
                        "delete_key a".to_owned(),
                        "erase_commands a".to_owned()
                    ],
                    "{encrypted}"
                );
                assert_eq!(log.keys_put.len(), 1, "a key created: {:?}", log.keys_put);
                // The command after it is dead-lettered as for an erased agent.
                assert_eq!(log.dead, [(2, DeadReason::Erased, true)]);
            }
            let part = &runner.parts[&p];
            assert!(part.quarantined.is_empty(), "{:?}", part.quarantined);
            assert!(part.cells[&a].erased);
            assert_store_matches(&runner, p).await;
            let end = log_end(&runner, p);
            let restored = runner.parts[&p]
                .store
                .run(move |s| s.restore(0, end, &HashSet::new()))
                .await
                .unwrap();
            assert!(restored.key_ids.is_empty(), "{:?}", restored.key_ids);
        }
    }

    #[tokio::test]
    async fn quarantined_agents_pending_calls_are_not_dispatched() {
        // Agents a and b of one partition each with an LLM call pending.
        let writer = FakeWriter::new([]);
        let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(writer, false).await;
        let b = agents_in(p, 2).pop().unwrap();
        let ask = serde_json::to_vec(&echo_llm::Cmd::Ask { text: "hi".into() }).unwrap();
        runner
            .process(
                "t.commands",
                vec![command("a", p, 0, &ask), command(&b, p, 1, &ask)],
            )
            .await
            .unwrap();
        // Opened again with the key of a missing.
        let key_id = WriteOp::Put {
            key: b"k/a".to_vec(),
            value: b"0123456789abcdef".to_vec(),
        };
        let store = &runner.parts[&p].store;
        store.run(|s| s.write(vec![key_id])).await.unwrap();
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let journal = committed(&runner, p);
        assert_eq!(takeover(&mut runner, p, &journal).await, 1);
        let state = &runner.parts[&p];
        assert_eq!(state.quarantined, HashSet::from([AgentId::from("a")]));
        assert!(!is_resident(&runner, p, "a"));
        let lines = lines.all();
        let dispatched: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("dispatching effect"))
            .collect();
        assert_eq!(dispatched.len(), 1, "{lines:?}");
        assert!(dispatched[0].contains(&format!("agent={b}")), "{lines:?}");
        // The quarantine is reported once, by ids only.
        let reported: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("the agent is quarantined"))
            .collect();
        assert_eq!(reported.len(), 1, "{lines:?}");
        assert!(reported[0].contains("agent=a"), "{}", reported[0]);
        assert!(
            reported[0].contains("key_id=0123456789abcdef"),
            "{}",
            reported[0]
        );
    }

    #[tokio::test]
    async fn dead_letter_of_a_quarantined_agents_erase_order_in_a_batch_creates_no_key() {
        // An erase order passes the quarantine guard; one whose
        // `truso-enc` header does not open is dead-lettered, in a batch
        // with a healthy command, so it is protected in the batch's
        // transaction, not by `dead_letter`. Whatever the flag. (Its blob
        // header is never read: an erase order fetches no blob.)
        for encrypted in [true, false] {
            let (mut runner, p, log) = quarantined_runner(encrypted).await;
            let b = agents_in(p, 2).pop().unwrap();
            let mut order = erase("a", p, 1);
            order.payload = format!("payload {MARKER}").into_bytes();
            order
                .headers
                .push((headers::ENC.to_owned(), b"forged".to_vec()));
            runner
                .process("t.commands", vec![order, add_to(&b, p, 2, 3)])
                .await
                .unwrap();
            let lost = {
                let log = log.lock().unwrap();
                let put: Vec<&str> = log.keys_put.iter().map(|(a, _)| a.as_str()).collect();
                let expected: &[&str] = if encrypted { &["a", &b] } else { &["a"] };
                assert_eq!(put, expected, "a second key for a ({encrypted})");
                assert_eq!(log.dead, [(1, DeadReason::KeyMissing, true)], "{encrypted}");
                assert_key_missing_dead(&log.dead_records[0]);
                log.keys_put[0].1.clone()
            };
            let part = &runner.parts[&p];
            assert!(!part.keys.contains_key("a"), "a key held for a");
            assert!(part.quarantined.contains(&AgentId::from("a")));
            assert_eq!(value_of(&runner, p, &b), Some(3));
            // The store records no key id for a but the lost one's.
            let end = log_end(&runner, p);
            let restored = runner.parts[&p]
                .store
                .run(move |s| s.restore(0, end, &HashSet::new()))
                .await
                .unwrap();
            assert_eq!(restored.key_ids[&AgentId::from("a")], lost);
        }
    }

    /// A policy snapshotting every `every` records, with the default
    /// `max_lag`.
    fn every(every: u32) -> Option<SnapshotPolicy> {
        Some(SnapshotPolicy {
            every,
            ..SnapshotPolicy::default()
        })
    }

    /// The calls of `unit` that put a snapshot or a watermark.
    fn snapshot_calls(unit: &[String]) -> Vec<&str> {
        unit.iter()
            .filter(|call| call.starts_with("snapshot ") || call.starts_with("watermark "))
            .map(String::as_str)
            .collect()
    }

    /// What restoring the store of partition `p` as a takeover would find.
    async fn stored(runner: &Runner<Counter, FakeWriter>, p: i32) -> Restored {
        let end = log_end(runner, p);
        let restored = runner.parts[&p]
            .store
            .run(move |s| s.restore(0, end, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        restored
    }

    #[tokio::test]
    async fn agent_is_snapshotted_in_the_unit_where_it_reaches_every() {
        // Each `Add` journals three records: the third reaches 9.
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = every(9);
        for offset in 0..3 {
            runner
                .process("t.commands", vec![add_one(p, offset)])
                .await
                .unwrap();
        }
        let a = AgentId::from("a");
        let next_seq = runner.parts[&p].cells[&a].next_seq;
        {
            let log = log.lock().unwrap();
            assert_eq!(log.units.len(), 3);
            assert!(snapshot_calls(&log.units[0]).is_empty(), "{:?}", log.units);
            assert!(snapshot_calls(&log.units[1]).is_empty(), "{:?}", log.units);
            let snapshot = format!("snapshot a {next_seq}");
            assert_eq!(snapshot_calls(&log.units[2]), [snapshot.as_str()]);
            assert_eq!(log.units[2].last(), Some(&snapshot), "after the records");
            assert_eq!(log.snapshots.len(), 1);
            let (agent, record) = &log.snapshots[0];
            assert_eq!((agent.as_str(), record.next_seq), ("a", next_seq));
        }
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
        assert!(stored(&runner, p).await.dirty.is_empty());
    }

    #[tokio::test]
    async fn snapshot_holds_the_units_own_records() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = every(9);
        // One unit of three commands: the snapshot covers all of them.
        let batch = (0..3).map(|offset| add_one(p, offset)).collect();
        runner.process("t.commands", batch).await.unwrap();
        let a = AgentId::from("a");
        let (agent, record) = log.lock().unwrap().snapshots[0].clone();
        assert_eq!(agent, "a");
        assert_eq!(value(&runner, p), Some(3));
        assert_eq!(
            open_cell::<Counter>(&a, &record, None).await,
            runner.parts[&p].cells[&a]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_unit_leaves_the_tracker_unchanged_and_retries_the_same_snapshot() {
        let abortable = || Err(StorageError::Abortable("busy".into()));
        // The first unit commits; the second is aborted five times (the
        // runner stops), then once more and committed.
        let writer = FakeWriter::new(std::iter::once(Ok(())).chain((0..6).map(|_| abortable())));
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner.config.snapshots = every(4);
        runner
            .process("t.commands", vec![marked("a", p, 0, 1)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        let before = runner.parts[&p].tracker.clone();
        let dirty = Dirty {
            offset: 0,
            count: 3,
        };
        assert_eq!(before.dirty(&a), Some(dirty));

        let err = runner
            .process("t.commands", vec![marked("a", p, 1, 1)])
            .await
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
        assert_eq!(runner.parts[&p].tracker, before);
        assert_eq!(
            stored(&runner, p).await.dirty,
            HashMap::from([(a.clone(), dirty)])
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.snapshots_put.len(), 5, "one put per attempt");
            assert!(
                log.snapshots_put.iter().all(|s| *s == log.snapshots_put[0]),
                "the attempts put different snapshots"
            );
            assert!(log.snapshots.is_empty());
            assert!(log.snapshots_put[0].1.encryption.is_some());
        }

        // Processed again: aborted once, then committed with the snapshot
        // of the aborted attempt.
        runner
            .process("t.commands", vec![marked("a", p, 1, 1)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!(log.snapshots_put.len(), 7);
            assert_eq!(log.snapshots_put[5], log.snapshots_put[6]);
            assert_eq!(log.snapshots, log.snapshots_put[6..]);
        }
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
    }

    #[tokio::test]
    async fn fenced_unit_writes_no_snapshot_to_the_store_or_tracker() {
        let writer = FakeWriter::new([Ok(()), Err(StorageError::Fenced)]);
        let log = Arc::clone(&writer.log);
        let disk = SharedStore::default();
        let (mut runner, p) = fake_runner_with_store(writer, Box::new(disk.clone()));
        runner.config.snapshots = every(4);
        runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        let end = log_end(&runner, p);
        // a reaches every; the unit is fenced.
        runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap();
        assert!(runner.fenced.contains_key(&p));
        assert!(!runner.parts.contains_key(&p), "tracker kept");
        {
            let log = log.lock().unwrap();
            assert_eq!(
                log.snapshots_put.len(),
                1,
                "one snapshot, put by the fenced attempt"
            );
            assert!(log.snapshots.is_empty());
        }
        // The store still holds a as dirty and no watermark.
        let mut reopened = PartitionStore::new(Box::new(disk), "t", p, Counter::SCHEMA_VERSION);
        let restored = reopened.restore(0, end, &HashSet::new()).unwrap();
        assert!(restored.wiped.is_none(), "{:?}", restored.wiped);
        assert_eq!(
            restored.dirty,
            HashMap::from([(
                AgentId::from("a"),
                Dirty {
                    offset: 0,
                    count: 3
                }
            )])
        );
        assert_eq!(restored.watermark, None);
    }

    #[tokio::test]
    async fn erase_writes_the_erased_marker_in_its_own_unit() {
        for policy in [None, Some(SnapshotPolicy::default())] {
            let writer = FakeWriter::new([]);
            let log = Arc::clone(&writer.log);
            let (mut runner, p) = encrypted_runner(writer).await;
            runner.config.snapshots = policy;
            runner
                .process("t.commands", vec![marked("a", p, 0, 5)])
                .await
                .unwrap();
            runner
                .process("t.commands", vec![erase("a", p, 1)])
                .await
                .unwrap();
            let a = AgentId::from("a");
            let next_seq = runner.parts[&p].cells[&a].next_seq;
            {
                let log = log.lock().unwrap();
                let erased_seq = log.journal.last().unwrap().seq;
                assert_eq!(
                    log.units[1],
                    [
                        format!("journal a {erased_seq}"),
                        "delete_key a".to_owned(),
                        "erase_commands a".to_owned(),
                        format!("snapshot a {next_seq}"),
                    ],
                    "{policy:?}"
                );
                assert_eq!(
                    log.snapshots,
                    [(
                        "a".to_owned(),
                        SnapshotRecord::erased_marker(next_seq, Counter::SCHEMA_VERSION)
                    )],
                    "{policy:?}"
                );
            }
            assert_eq!(runner.parts[&p].tracker.dirty(&a), None, "{policy:?}");
            assert!(stored(&runner, p).await.dirty.is_empty(), "{policy:?}");
        }
    }

    #[tokio::test]
    async fn agent_reaching_every_and_erased_in_one_unit_gets_only_the_marker() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner.config.snapshots = every(2);
        runner
            .process("t.commands", vec![marked("a", p, 0, 5), erase("a", p, 1)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        let next_seq = runner.parts[&p].cells[&a].next_seq;
        let log = log.lock().unwrap();
        assert_eq!(log.snapshots_put.len(), 1, "{:?}", log.snapshots_put);
        assert_eq!(
            log.snapshots,
            [(
                "a".to_owned(),
                SnapshotRecord::erased_marker(next_seq, Counter::SCHEMA_VERSION)
            )]
        );
    }

    #[tokio::test]
    async fn agent_with_a_key_is_sealed_also_when_the_type_is_not_encrypted() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = encrypted_runner(writer).await;
        runner.config.snapshots = every(4);
        runner
            .process("t.commands", vec![marked("a", p, 0, 5)])
            .await
            .unwrap();
        runner.config.encrypted = false;
        runner
            .process("t.commands", vec![marked("a", p, 1, 2)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        let key = runner.parts[&p].keys["a"].clone();
        let cell = &runner.parts[&p].cells[&a];
        let record = {
            let log = log.lock().unwrap();
            // The second command's records are plaintext; its snapshot is not.
            assert!(log.journal.iter().any(|env| holds_marker(&env.payload)));
            let (agent, record) = &log.snapshots[0];
            assert_eq!(agent, "a");
            assert_eq!(record.key_id.as_deref(), Some(key.id()));
            assert!(record.encryption.is_some());
            assert_ne!(record.payload, crate::store::encode_cell(cell).unwrap());
            record.clone()
        };
        assert_eq!(open_cell::<Counter>(&a, &record, Some(&key)).await, *cell);
    }

    #[tokio::test]
    async fn quarantined_agent_is_not_snapshotted() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        runner.config.snapshots = every(2);
        let a = AgentId::from("a");
        let b = agents_in(p, 2).pop().unwrap();
        let dirty = runner.parts[&p].tracker.dirty(&a);
        assert!(dirty.is_some_and(|d| d.count >= 2), "{dirty:?}");
        // b reaches every; a's command is dead-lettered.
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 1, 1), add_to(&b, p, 2, 3)],
            )
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            let agents: Vec<&str> = log.snapshots.iter().map(|(a, _)| a.as_str()).collect();
            assert_eq!(agents, [b.as_str()]);
        }
        assert_eq!(runner.parts[&p].tracker.dirty(&a), dirty);
        assert_eq!(
            runner.parts[&p].tracker.dirty(&AgentId::from(b.as_str())),
            None
        );

        // Its erase writes the erased marker, which holds nothing of the cell.
        runner
            .process("t.commands", vec![erase("a", p, 3)])
            .await
            .unwrap();
        let next_seq = runner.parts[&p].cells[&a].next_seq;
        let log = log.lock().unwrap();
        let of_a: Vec<&SnapshotRecord> = log
            .snapshots_put
            .iter()
            .filter(|(agent, _)| agent == "a")
            .map(|(_, record)| record)
            .collect();
        assert_eq!(
            of_a,
            [&SnapshotRecord::erased_marker(
                next_seq,
                Counter::SCHEMA_VERSION
            )]
        );
        drop(log);
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
    }

    #[tokio::test]
    async fn policy_none_writes_no_snapshot_and_no_watermark_but_keeps_the_tracker() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = None;
        for offset in 0..3 {
            runner
                .process("t.commands", vec![add_one(p, offset)])
                .await
                .unwrap();
        }
        {
            let log = log.lock().unwrap();
            assert!(log.snapshots_put.is_empty(), "{:?}", log.snapshots_put);
            assert!(log.watermarks_put.is_empty(), "{:?}", log.watermarks_put);
        }
        let a = AgentId::from("a");
        let expected = Dirty {
            offset: 0,
            count: 9,
        };
        assert_eq!(runner.parts[&p].tracker.dirty(&a), Some(expected));
        let restored = stored(&runner, p).await;
        assert_eq!(restored.dirty, HashMap::from([(a, expected)]));
        assert_eq!(restored.watermark, None);
    }

    #[tokio::test]
    async fn watermark_is_written_when_it_advances_a_quarter_of_max_lag() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        // Each unit snapshots a, so the candidate is the head before it:
        // 0, 3, 7, 11, 15 (three records and a commit marker per unit).
        // A quarter of max_lag is 6.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 3,
            max_lag: 24,
        });
        for offset in 0..5 {
            runner
                .process("t.commands", vec![add_one(p, offset)])
                .await
                .unwrap();
        }
        {
            let log = log.lock().unwrap();
            assert_eq!(log.watermarks, [7, 15]);
            let calls: Vec<Vec<&str>> = log.units.iter().map(|u| snapshot_calls(u)).collect();
            assert_eq!(
                calls,
                [
                    vec!["snapshot a 4"],
                    vec!["snapshot a 7"],
                    vec!["snapshot a 10", "watermark 7"],
                    vec!["snapshot a 13"],
                    vec!["snapshot a 16", "watermark 15"],
                ]
            );
        }
        assert_eq!(stored(&runner, p).await.watermark, Some(15));
    }

    /// A shared memory store whose writes fail while `failing` is set.
    struct Flaky {
        store: SharedStore,
        failing: Arc<std::sync::atomic::AtomicBool>,
    }

    impl StateStore for Flaky {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            self.store.get(key)
        }
        fn write(&mut self, batch: Vec<WriteOp>) -> Result<(), StateError> {
            if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(StateError::Backend("disk full".into()));
            }
            self.store.write(batch)
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Entry>, StateError> {
            self.store.scan_prefix(prefix)
        }
        fn scan_range(
            &self,
            start: &[u8],
            end: &[u8],
            limit: usize,
        ) -> Result<Vec<Entry>, StateError> {
            self.store.scan_range(start, end, limit)
        }
        fn clear(&mut self) -> Result<(), StateError> {
            self.store.clear()
        }
    }

    /// The journal a [`FakeWriter`] committed, as a reader sees it.
    #[derive(Clone)]
    struct FakeJournal {
        records: Vec<(i64, Envelope)>,
        end: i64,
    }

    impl truso_storage::JournalRead for FakeJournal {
        fn read_partition<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
            from_offset: i64,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<(i64, Envelope)>, StorageError>> {
            let records = self
                .records
                .iter()
                .filter(|(offset, _)| *offset >= from_offset)
                .cloned()
                .collect();
            Box::pin(async move { Ok(records) })
        }

        fn read_chunk<'a>(
            &'a self,
            agent_type: &'a str,
            partition: i32,
            from_offset: i64,
            max: usize,
        ) -> truso_storage::BoxFuture<'a, Result<truso_storage::JournalChunk, StorageError>>
        {
            Box::pin(async move {
                let records = self
                    .read_partition(agent_type, partition, from_offset)
                    .await?;
                crate::test_support::chunk_of(records, max)
            })
        }

        fn offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<(i64, i64), StorageError>> {
            let end = self.end;
            Box::pin(async move { Ok((0, end)) })
        }

        fn read_commands<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<
            'a,
            Result<Vec<Result<CommandRecord, DeadRecord>>, StorageError>,
        > {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_dead<'a>(
            &'a self,
            _agent_type: &'a str,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<DeadRecord>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn read_agent_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _agent_id: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
            _max_scan: usize,
        ) -> truso_storage::BoxFuture<
            'a,
            Result<truso_storage::Page<truso_storage::OutputMessage>, StorageError>,
        > {
            unimplemented!("no paged read in this test")
        }

        fn read_dead_page<'a>(
            &'a self,
            _agent_type: &'a str,
            _cursor: Option<&'a str>,
            _limit: usize,
        ) -> truso_storage::BoxFuture<'a, Result<truso_storage::Page<DeadRecord>, StorageError>>
        {
            unimplemented!("no paged read in this test")
        }

        fn read_outputs<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<truso_storage::OutputMessage>, StorageError>>
        {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn committed_offsets<'a>(
            &'a self,
            _agent_type: &'a str,
            _partitions: i32,
        ) -> truso_storage::BoxFuture<'a, Result<Vec<Option<i64>>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
    }

    /// Snapshots no test reads: a recovery that resumes its store does
    /// not load them.
    struct UnreadSnapshots;

    impl truso_storage::SnapshotRead for UnreadSnapshots {
        fn load<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<truso_storage::PartitionSnapshots, StorageError>>
        {
            panic!("a recovery that resumes its store loaded the snapshots")
        }

        fn scan<'a>(
            &'a self,
            _agent_type: &'a str,
            _partition: i32,
        ) -> truso_storage::BoxFuture<'a, Result<Box<dyn truso_storage::SnapshotScan>, StorageError>>
        {
            panic!("a recovery that resumes its store scanned the snapshots")
        }
    }

    /// The journal the writer of partition `p` of `runner` committed.
    fn committed<A: Agent>(runner: &Runner<A, FakeWriter>, p: i32) -> FakeJournal {
        let log = runner.parts[&p].writer.log.lock().unwrap();
        FakeJournal {
            records: log.records.clone(),
            end: log.next_journal_offset,
        }
    }

    /// Opens partition `p` of `runner` again from its store and `journal`,
    /// as a takeover does, and holds it: its state is what recovery finds.
    /// The writer and the keys are kept. Returns the number of effects found
    /// pending.
    async fn takeover<A: Agent>(
        runner: &mut Runner<A, FakeWriter>,
        p: i32,
        journal: &FakeJournal,
    ) -> usize {
        let held = runner.parts.len();
        let old = runner.parts.remove(&p).unwrap();
        let cfg = &runner.config;
        let policy = cache_policy(&old.store, cfg);
        let recovered = crate::recovery::recover::<A>(
            || Arc::new(journal.clone()),
            &UnreadSnapshots,
            None,
            &old.keys,
            "t",
            p,
            &old.store,
            OpenCache {
                policy,
                bytes: byte_share(policy, held),
                clock: cfg.clock.as_ref(),
            },
        )
        .await
        .unwrap();
        assert!(recovered.wiped.is_none(), "{:?}", recovered.wiped);
        let (state, pending) =
            PartitionState::from_recovered(old.writer, old.store, old.keys, recovered, cfg, p);
        let effects = pending.len();
        runner.hold(p, state, pending, runner.config.clock.monotonic());
        effects
    }

    /// Opens partition `p` of `runner` again from its store and the journal
    /// its writer committed ([`takeover`]).
    async fn reopen(runner: &mut Runner<Counter, FakeWriter>, p: i32) {
        let journal = committed(runner, p);
        takeover(runner, p, &journal).await;
    }

    #[tokio::test]
    async fn watermark_moves_backwards_after_a_store_that_lagged_the_journal() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let disk = Flaky {
            store: SharedStore::default(),
            failing: Arc::clone(&failing),
        };
        let (mut runner, p) = fake_runner_with_store(writer, Box::new(disk));
        runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        // Every 6 records (two commands); a watermark at each advance of 7
        // or more. No agent below falls max_lag behind, so the forced pass
        // snapshots none.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 6,
            max_lag: 28,
        });
        let a = AgentId::from("a");
        let c = agents_in(p, 2).pop().unwrap();
        // c's records 0 to 5 reach every: c is snapshotted.
        runner
            .process("t.commands", vec![add_to(&c, p, 0, 1), add_to(&c, p, 1, 1)])
            .await
            .unwrap();
        // a is dirty from offset 7; the candidate, 6, is not written.
        runner
            .process("t.commands", vec![add_one(p, 2)])
            .await
            .unwrap();
        // a's records 11 to 13 reach every: the unit snapshots a and writes
        // watermark 10, then the store write fails.
        failing.store(true, std::sync::atomic::Ordering::SeqCst);
        let err = runner
            .process("t.commands", vec![add_one(p, 3)])
            .await
            .unwrap_err();
        assert!(matches!(err, RuntimeError::State { .. }), "{err:?}");
        failing.store(false, std::sync::atomic::Ordering::SeqCst);
        {
            let log = log.lock().unwrap();
            assert_eq!(log.watermarks, [10]);
            let agents: Vec<&str> = log.snapshots.iter().map(|(a, _)| a.as_str()).collect();
            assert_eq!(agents, [c.as_str(), "a"]);
        }

        // Reopened from the store, which lags the journal: a is dirty there,
        // from its oldest record the store does not know is covered.
        reopen(&mut runner, p).await;
        let dirty = Dirty {
            offset: 7,
            count: 6,
        };
        assert_eq!(runner.parts[&p].tracker.dirty(&a), Some(dirty));
        assert_eq!(stored(&runner, p).await.dirty, HashMap::from([(a, dirty)]));

        // c's next unit writes the watermark a holds: lower than the last.
        runner
            .process("t.commands", vec![add_to(&c, p, 4, 1)])
            .await
            .unwrap();
        assert_eq!(log.lock().unwrap().watermarks, [10, 7]);
    }

    #[tokio::test]
    async fn dead_letter_only_unit_writes_no_snapshot() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        runner.config.snapshots = every(1);
        let a = AgentId::from("a");
        assert!(runner.parts[&p].tracker.dirty(&a).is_some());
        // Two dead letters in one unit, then one alone.
        runner
            .process(
                "t.commands",
                vec![marked("a", p, 1, 1), marked("a", p, 2, 1)],
            )
            .await
            .unwrap();
        let dead = marked("a", p, 3, 1).into_dead(DeadReason::BadHeader);
        runner.dead_letter("t.commands", dead).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.units[1..], [vec!["dead 1", "dead 2"], vec!["dead 3"]]);
        assert!(log.snapshots_put.is_empty(), "{:?}", log.snapshots_put);
    }

    /// A [`Big`] runner whose storage refuses records over 5 000 bytes, so
    /// a snapshot whose agent id and record are over 904 bytes is not
    /// written; its writer refuses payloads over 904 bytes too. No blob
    /// store. Opened as a takeover opens it.
    async fn small_records_runner<A: Agent>(writer: FakeWriter) -> (Runner<A, FakeWriter>, i32) {
        let mut writer = writer;
        writer.max_payload = Some(904);
        let mut config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        config.storage = Arc::new(KafkaStorage::new(KafkaConfig {
            bootstrap_servers: "127.0.0.1:9".into(),
            overrides: vec![("message.max.bytes".into(), "5000".into())],
        }));
        let (runner, p) = runner_with::<A>(config, writer, Box::new(MemoryStore::default()));
        runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        (runner, p)
    }

    /// Command `n` of [`Big`] for `agent` at `offset` of commands partition `p`.
    fn grow_of(agent: &str, p: i32, offset: i64, n: usize) -> CommandRecord {
        let mut rec = grow_by(p, offset, n);
        rec.agent_id = agent.into();
        rec
    }

    /// The `WARN` lines of `lines` that hold `text`.
    fn warned<'a>(lines: &'a [String], text: &str) -> Vec<&'a String> {
        lines
            .iter()
            .filter(|line| line.starts_with("WARN") && line.contains(text))
            .collect()
    }

    #[tokio::test]
    async fn oversized_snapshot_is_dropped_before_the_unit_begins_and_the_batch_commits() {
        // Records over 5 000 - 4 096 = 904 bytes are refused, by the writer
        // too: a snapshot that reached it would make the unit too large.
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = small_records_runner::<Big>(writer).await;
        // A quarter of max_lag is 1: any advance writes the watermark.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 4,
            max_lag: 4,
        });
        let b = agents_in(p, 2).pop().unwrap();
        // b: offsets 0 and 1; a: offsets 3 and 4.
        runner
            .process("t.commands", vec![grow_of(&b, p, 0, 10)])
            .await
            .unwrap();
        runner
            .process("t.commands", vec![grow_by(p, 1, 500)])
            .await
            .unwrap();
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        // Both reach every. Each record fits, a snapshot of a's 1 000 bytes
        // of state does not; b's does. The watermark is a's dirty offset,
        // not the head a snapshot of a would allow.
        runner
            .process(
                "t.commands",
                vec![grow_by(p, 2, 500), grow_of(&b, p, 3, 10)],
            )
            .await
            .unwrap();
        let a = AgentId::from("a");
        let dirty = Dirty {
            offset: 3,
            count: 4,
        };
        {
            let log = log.lock().unwrap();
            assert_eq!((log.begun, log.aborted), (3, 0));
            assert_eq!(log.committed, [1, 2, 4]);
            assert!(log.dead.is_empty(), "{:?}", log.dead);
            let put: Vec<&str> = log.snapshots_put.iter().map(|(a, _)| a.as_str()).collect();
            assert_eq!(put, [b.as_str()]);
            assert_eq!(log.watermarks, [3]);
            assert!(log.watermarks.iter().all(|w| *w <= dirty.offset));
        }
        assert_eq!(runner.parts[&p].cells[&a].state.len(), 1000);
        assert_eq!(runner.parts[&p].tracker.dirty(&a), Some(dirty));
        let lines = lines.all();
        let warned = warned(&lines, "snapshot");
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("agent=a"), "{}", warned[0]);
        assert!(warned[0].contains("size="), "{}", warned[0]);
        assert!(!warned[0].contains("xxxx"), "{}", warned[0]);
    }

    #[tokio::test]
    async fn snapshot_over_the_limit_with_its_agent_id_is_dropped_and_the_batch_commits() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = small_records_runner::<Counter>(writer).await;
        runner.config.snapshots = every(3);
        let long = (0..)
            .map(|i| format!("{}{i}", "l".repeat(880)))
            .find(|id| partition_for(id, PARTS) == p)
            .unwrap();
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        runner
            .process("t.commands", vec![add_to(&long, p, 0, 1)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [1]);
            assert!(log.snapshots_put.is_empty(), "{:?}", log.snapshots_put);
        }
        let agent = AgentId::from(long.as_str());
        assert_eq!(
            runner.parts[&p].tracker.dirty(&agent),
            Some(Dirty {
                offset: 0,
                count: 3
            })
        );
        // The record alone fits; with the agent id it does not.
        let cell = &runner.parts[&p].cells[&agent];
        let record = snapshots::build::<Counter>("t", p, &agent, cell, None).unwrap();
        let size = record.encode().len();
        assert!(size <= 904 && long.len() + size > 904, "{size}");
        let lines = lines.all();
        assert_eq!(
            warned(&lines, "over the record size limit").len(),
            1,
            "{lines:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn snapshot_that_cannot_be_offloaded_is_dropped_and_the_batch_commits() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;
        // Records of 500 bytes stay inline; the snapshot of 1 000 does not.
        runner.config.blob_options = BlobOptions { threshold: 800 };
        runner.config.snapshots = every(4);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        runner
            .process("t.commands", vec![grow_by(p, 0, 500), grow_by(p, 1, 500)])
            .await
            .unwrap();
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS,
            "the snapshot's put alone"
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [2]);
            assert!(log.snapshots_put.is_empty(), "{:?}", log.snapshots_put);
        }
        let a = AgentId::from("a");
        assert_eq!(runner.parts[&p].cells[&a].state.len(), 1000);
        assert_eq!(
            runner.parts[&p].tracker.dirty(&a),
            Some(Dirty {
                offset: 0,
                count: 4
            })
        );
        let lines = lines.all();
        let warned = warned(&lines, "could not be stored in the blob store");
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("agent=a"), "{}", warned[0]);
        assert!(warned[0].contains("failure=unavailable"), "{}", warned[0]);
        assert!(!warned[0].contains("xxxx"), "{}", warned[0]);
    }

    // ---- The forced pass ---------------------------------------------------

    /// Makes `n` agents `s0`, `s1`... stragglers of partition `p` under
    /// `max_lag` 0: agent `si` holds a cell of value `i` and is dirty from
    /// journal offset `i`; the journal's head is `n`. Returns them, oldest
    /// first.
    fn seed_stragglers(runner: &mut Runner<Counter, FakeWriter>, p: i32, n: usize) -> Vec<AgentId> {
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        let part = runner.parts.get_mut(&p).unwrap();
        let agents: Vec<AgentId> = (0..n)
            .map(|i| AgentId::from(format!("s{i}").as_str()))
            .collect();
        let mut dirty = HashMap::new();
        for (i, agent_id) in agents.iter().enumerate() {
            let cell = AgentCell {
                state: counter::State { value: i as i64 },
                next_seq: 3,
                ..AgentCell::default()
            };
            let bytes = crate::store::encode_cell(&cell).unwrap().len();
            part.cells
                .loaded(agent_id.clone(), cell, bytes, Duration::ZERO);
            dirty.insert(
                agent_id.clone(),
                Dirty {
                    offset: i as i64,
                    count: 1,
                },
            );
        }
        part.tracker = Tracker::new(dirty, n as i64, None);
        part.writer.log.lock().unwrap().next_journal_offset = n as i64;
        agents
    }

    /// The agents `unit` puts a snapshot of, in order.
    fn snapshotted(unit: &[String]) -> Vec<&str> {
        unit.iter()
            .filter_map(|call| call.strip_prefix("snapshot "))
            .map(|call| call.split(' ').next().unwrap())
            .collect()
    }

    /// Whether `unit` holds only snapshots and a watermark.
    fn extra(unit: &[String]) -> bool {
        unit.iter()
            .all(|call| call.starts_with("snapshot ") || call.starts_with("watermark "))
    }

    /// The count of `truso_snapshot_blocked_total` per `reason` label in
    /// `snapshot`, for agent type `t`.
    fn blocked_counts(snapshot: metrics_util::debugging::Snapshot) -> HashMap<String, u64> {
        let mut counts = HashMap::new();
        for (key, _, _, value) in snapshot.into_vec() {
            let key = key.key();
            if key.name() != "truso_snapshot_blocked_total" {
                continue;
            }
            let labels: HashMap<&str, &str> = key.labels().map(|l| (l.key(), l.value())).collect();
            assert_eq!(labels.get("agent_type"), Some(&"t"), "{labels:?}");
            let metrics_util::debugging::DebugValue::Counter(n) = value else {
                panic!("not a counter: {value:?}");
            };
            counts.insert(labels["reason"].to_owned(), n);
        }
        counts
    }

    #[tokio::test]
    async fn idle_agent_is_snapshotted_once_it_is_max_lag_behind() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 6,
            max_lag: 10,
        });
        let b = agents_in(p, 2).pop().unwrap();
        // a: offsets 0 to 2, then it stops. b: 4 to 6, 8 to 10 (reaching
        // every), then 12 to 14; the head (after the last record) is 11
        // before that unit.
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        for offset in 1..4 {
            runner
                .process("t.commands", vec![add_to(&b, p, offset, 1)])
                .await
                .unwrap();
        }
        let a = AgentId::from("a");
        let record = {
            let log = log.lock().unwrap();
            assert_eq!(log.units.len(), 4);
            let of_a: Vec<usize> = (0..4)
                .filter(|&i| snapshotted(&log.units[i]).contains(&"a"))
                .collect();
            assert_eq!(of_a, [3], "{:?}", log.units);
            assert!(
                !log.units[3].iter().any(|c| c.starts_with("journal a ")),
                "{:?}",
                log.units[3]
            );
            assert_eq!(snapshotted(&log.units[2]), [b.as_str()]);
            let (_, record) = log.snapshots.iter().find(|(s, _)| s == "a").unwrap();
            // a held the watermark at 0 until then.
            assert_eq!(log.watermarks, [11]);
            record.clone()
        };
        assert_eq!(
            open_cell::<Counter>(&a, &record, None).await,
            runner.parts[&p].cells[&a]
        );
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
        assert!(!stored(&runner, p).await.dirty.contains_key(&a));
    }

    #[tokio::test]
    async fn stragglers_beyond_one_unit_are_committed_in_extra_units_first() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let stragglers = seed_stragglers(&mut runner, p, 600);
        runner
            .process("t.commands", vec![add_one(p, 40), add_one(p, 41)])
            .await
            .unwrap();
        let names: Vec<&str> = stragglers.iter().map(AgentId::as_str).collect();
        {
            let log = log.lock().unwrap();
            // Two extra units, then the batch's.
            assert_eq!(log.committed, [40, 40, 42]);
            assert_eq!(snapshotted(&log.units[0]), names[..256]);
            assert_eq!(snapshotted(&log.units[1]), names[256..344]);
            assert_eq!(snapshotted(&log.units[2]), names[344..]);
            assert!(extra(&log.units[0]) && extra(&log.units[1]));
            assert!(log.units[2].iter().any(|c| c.starts_with("journal a ")));
            // Each unit's watermark: the oldest straggler it leaves dirty,
            // then the head.
            assert_eq!(log.watermarks, [256, 344, 600]);
        }
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_none()));
        assert_eq!(value(&runner, p), Some(2));
        assert_eq!(stored(&runner, p).await.watermark, Some(600));
    }

    #[tokio::test]
    async fn extra_unit_consumes_no_command() {
        // The extra unit commits; the batch's fails, and is processed again.
        let writer = FakeWriter::new([Ok(()), Err(StorageError::Fatal("down".into()))]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let stragglers = seed_stragglers(&mut runner, p, 300);
        let err = runner
            .process("t.commands", vec![add_one(p, 7), add_one(p, 8)])
            .await
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
        {
            let log = log.lock().unwrap();
            // The committed command position is the batch's first command.
            assert_eq!(log.committed, [7]);
            assert!(log.records.is_empty(), "{:?}", log.records);
            assert_eq!(snapshotted(&log.units[0]).len(), 44);
        }
        assert_eq!(value(&runner, p), None);
        let part = &runner.parts[&p];
        assert!(
            stragglers[..44]
                .iter()
                .all(|s| part.tracker.dirty(s).is_none())
        );
        assert!(
            stragglers[44..]
                .iter()
                .all(|s| part.tracker.dirty(s).is_some())
        );
        // Processed again from that position: the batch takes the rest.
        runner
            .process("t.commands", vec![add_one(p, 7), add_one(p, 8)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [7, 9]);
        assert_eq!(snapshotted(log.units.last().unwrap()).len(), 256);
        drop(log);
        assert_eq!(value(&runner, p), Some(2));
    }

    #[tokio::test]
    async fn straggler_also_in_the_batch_gets_one_snapshot_of_its_working_cell() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        assert_eq!(
            runner.parts[&p].tracker.stragglers(0),
            std::slice::from_ref(&a)
        );
        runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap();
        let cell = &runner.parts[&p].cells[&a];
        assert_eq!(cell.state.value, 2);
        let record = {
            let log = log.lock().unwrap();
            assert_eq!(log.snapshots_put.len(), 1, "{:?}", log.snapshots_put);
            let snapshot = format!("snapshot a {}", cell.next_seq);
            // The head after a's first records.
            assert_eq!(
                snapshot_calls(&log.units[1]),
                [snapshot.as_str(), "watermark 3"]
            );
            log.snapshots[0].1.clone()
        };
        assert_eq!(open_cell::<Counter>(&a, &record, None).await, *cell);
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
    }

    #[tokio::test]
    async fn quarantined_straggler_holds_the_watermark_and_is_reported() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (mut runner, p, log) = quarantined_runner(true).await;
        let clock = TestClock::default();
        runner.config.clock = Arc::new(clock.clone());
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 2,
        });
        let a = AgentId::from("a");
        let dirty = runner.parts[&p].tracker.dirty(&a).unwrap();
        assert_eq!(dirty.offset, 0);
        let b = agents_in(p, 2).pop().unwrap();
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        // Three passes find a a straggler; the third a minute after the first.
        for offset in 1..4 {
            if offset == 3 {
                clock.advance(BLOCKED_WARN_EVERY);
            }
            runner
                .process("t.commands", vec![add_to(&b, p, offset, 1)])
                .await
                .unwrap();
        }
        let part = &runner.parts[&p];
        assert_eq!(part.tracker.dirty(&a), Some(dirty));
        assert_eq!(part.tracker.candidate(&HashSet::new()), dirty.offset);
        assert_eq!(value_of(&runner, p, &b), Some(3));
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed.len(), 4);
            assert!(log.snapshots_put.iter().all(|(s, _)| s != "a"));
            // b's snapshot, as a straggler in the second pass.
            assert_eq!(log.snapshots.len(), 1, "{:?}", log.snapshots);
            assert!(log.watermarks.is_empty(), "{:?}", log.watermarks);
        }
        let lines = lines.all();
        let warned = warned(&lines, "holds the watermark back");
        assert_eq!(warned.len(), 2, "{lines:?}");
        for line in warned {
            for field in [
                "agent=a",
                &format!("partition={p}"),
                "dirty_offset=0",
                "lag=",
                "reason=key_missing",
            ] {
                assert!(line.contains(field), "{field}: {line}");
            }
        }
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("key_missing".to_owned(), 3)]));
    }

    #[tokio::test]
    async fn oversized_straggler_without_a_blob_store_stays_dirty_and_others_proceed() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = small_records_runner::<Big>(writer).await;
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        let agents = agents_in(p, 3);
        let (b, c) = (&agents[1], &agents[2]);
        // a: 1 000 bytes of state at offsets 0 to 3.
        runner
            .process("t.commands", vec![grow_by(p, 0, 500), grow_by(p, 1, 500)])
            .await
            .unwrap();
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        // a is a straggler in both units below, b in the second.
        runner
            .process("t.commands", vec![grow_of(b, p, 2, 10)])
            .await
            .unwrap();
        runner
            .process("t.commands", vec![grow_of(c, p, 3, 10)])
            .await
            .unwrap();
        let a = AgentId::from("a");
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [2, 3, 4]);
            let put: Vec<&str> = log.snapshots_put.iter().map(|(s, _)| s.as_str()).collect();
            assert_eq!(put, [b.as_str()]);
            assert!(log.watermarks.is_empty(), "{:?}", log.watermarks);
        }
        let part = &runner.parts[&p];
        assert_eq!(
            part.tracker.dirty(&a),
            Some(Dirty {
                offset: 0,
                count: 4
            })
        );
        assert_eq!(part.tracker.dirty(&AgentId::from(b.as_str())), None);
        assert_eq!(part.cells[&AgentId::from(c.as_str())].state.len(), 10);
        let lines = lines.all();
        let warned = warned(&lines, "holds the watermark back");
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("agent=a"), "{}", warned[0]);
        assert!(warned[0].contains("reason=too_large"), "{}", warned[0]);
        assert!(!warned[0].contains("xxxx"), "{}", warned[0]);
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("too_large".to_owned(), 2)]));
    }

    #[tokio::test(start_paused = true)]
    async fn straggler_that_cannot_be_offloaded_stays_dirty_and_the_batch_commits() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;
        runner.config.blob_options = BlobOptions { threshold: 800 };
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        let b = agents_in(p, 2).pop().unwrap();
        runner
            .process("t.commands", vec![grow_by(p, 0, 500), grow_by(p, 1, 500)])
            .await
            .unwrap();
        assert_eq!(blobs.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        runner
            .process("t.commands", vec![grow_of(&b, p, 2, 10)])
            .await
            .unwrap();
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [2, 3]);
            assert!(log.snapshots_put.is_empty(), "{:?}", log.snapshots_put);
        }
        let a = AgentId::from("a");
        let part = &runner.parts[&p];
        assert_eq!(part.tracker.dirty(&a).map(|d| d.offset), Some(0));
        assert_eq!(part.cells[&AgentId::from(b.as_str())].state.len(), 10);
        let lines = lines.all();
        let warned = warned(&lines, "holds the watermark back");
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("agent=a"), "{}", warned[0]);
        assert!(
            warned[0].contains("reason=blob_unavailable"),
            "{}",
            warned[0]
        );
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("blob_unavailable".to_owned(), 1)]));
    }

    /// A [`Big`] runner without a blob store, under the default record
    /// limit, whose storage refuses snapshot records over 600 bytes.
    async fn refusing_runner() -> (Runner<Big, FakeWriter>, i32, Arc<Mutex<WriterLog>>) {
        let mut writer = FakeWriter::new([]);
        writer.max_snapshot = Some(600);
        let log = Arc::clone(&writer.log);
        let config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        let (runner, p) = runner_with::<Big>(config, writer, Box::new(MemoryStore::default()));
        runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        (runner, p, log)
    }

    #[tokio::test]
    async fn snapshot_storage_refuses_is_retried_without_and_the_commands_commit() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (mut runner, p, log) = refusing_runner().await;
        // A quarter of max_lag is 1: any advance writes the watermark.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 2,
            max_lag: 4,
        });
        let b = agents_in(p, 2).pop().unwrap();
        // b reaches every with a small state: its snapshot is written.
        runner
            .process(
                "t.commands",
                vec![grow_of(&b, p, 0, 10), grow_of(&b, p, 1, 10)],
            )
            .await
            .unwrap();
        // A unit that covered a would write the watermark at the head.
        let head = runner.parts[&p].tracker.head();
        assert!(runner.parts[&p].tracker.writes(head, 4));
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        // a reaches every with 1 000 bytes, then 2 000: `fit` lets its
        // snapshot through, storage refuses it.
        for offset in [2, 4] {
            runner
                .process(
                    "t.commands",
                    vec![grow_by(p, offset, 500), grow_by(p, offset + 1, 500)],
                )
                .await
                .unwrap();
        }
        let a = AgentId::from("a");
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [2, 4, 6]);
            assert_eq!(log.aborted, 2);
            assert!(log.dead.is_empty(), "{:?}", log.dead);
            // a's puts were refused as made.
            let written: Vec<&str> = log.snapshots.iter().map(|(s, _)| s.as_str()).collect();
            assert_eq!(written, [b.as_str()]);
            assert_eq!(log.snapshots_put.len(), 1);
            assert!(log.watermarks.is_empty(), "{:?}", log.watermarks);
        }
        let part = &runner.parts[&p];
        assert_eq!(part.cells[&a].state.len(), 2000);
        let dirty = part.tracker.dirty(&a).expect("a stays dirty");
        assert!(dirty.offset >= head, "{dirty:?}");
        assert_eq!(dirty.count, 8);
        assert_eq!(part.tracker.candidate(&HashSet::new()), dirty.offset);
        let stored = part
            .store
            .run(|s| s.restore(0, i64::MAX, &HashSet::new()))
            .await
            .unwrap();
        assert_eq!(stored.dirty.get(&a), Some(&dirty));
        assert_eq!(stored.watermark, None);
        let lines = lines.all();
        let warned = warned(&lines, "holds the watermark back");
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("agent=a"), "{}", warned[0]);
        assert!(warned[0].contains("reason=too_large"), "{}", warned[0]);
        assert!(!warned[0].contains("xxxx"), "{}", warned[0]);
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("too_large".to_owned(), 2)]));
    }

    #[tokio::test]
    async fn extra_unit_storage_refuses_ends_the_pass_and_the_batch_commits() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let mut writer = FakeWriter::new([]);
        writer.max_snapshot = Some(1);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let stragglers = seed_stragglers(&mut runner, p, 300);
        runner
            .process("t.commands", vec![add_one(p, 7), add_one(p, 8)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            // The extra unit of 44 was refused; the batch's unit holds no
            // snapshot and commits.
            assert_eq!(log.committed, [9]);
            assert_eq!(log.aborted, 1);
            assert!(log.snapshots_put.is_empty(), "refused at the first put");
            assert!(log.snapshots.is_empty() && log.watermarks.is_empty());
            assert!(log.dead.is_empty(), "{:?}", log.dead);
            assert_eq!(
                snapshot_calls(log.units.last().unwrap()),
                Vec::<&str>::new()
            );
        }
        assert_eq!(value(&runner, p), Some(2));
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_some()));
        assert_eq!(part.tracker.candidate(&HashSet::new()), 0);
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("too_large".to_owned(), 44)]));
    }

    /// An in-memory blob store that refuses payloads over `limit` bytes as
    /// too large and counts the puts it stores and refuses.
    struct CountingStore {
        inner: truso_blob::ObjectBlobStore,
        limit: usize,
        stored: std::sync::atomic::AtomicUsize,
        refused: std::sync::atomic::AtomicUsize,
    }

    impl CountingStore {
        fn new(limit: usize) -> Self {
            CountingStore {
                inner: truso_blob::ObjectBlobStore::memory(),
                limit,
                stored: Default::default(),
                refused: Default::default(),
            }
        }

        /// The puts stored and refused so far.
        fn puts(&self) -> (usize, usize) {
            let load =
                |n: &std::sync::atomic::AtomicUsize| n.load(std::sync::atomic::Ordering::SeqCst);
            (load(&self.stored), load(&self.refused))
        }
    }

    impl BlobStore for CountingStore {
        fn put<'a>(
            &'a self,
            bytes: &'a [u8],
            media_type: &'a str,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<truso_blob::BlobRef, BlobError>> + Send + 'a>,
        > {
            use std::sync::atomic::Ordering::SeqCst;
            if bytes.len() > self.limit {
                self.refused.fetch_add(1, SeqCst);
                let size = bytes.len();
                return Box::pin(async move { Err(BlobError::TooLarge { size }) });
            }
            self.stored.fetch_add(1, SeqCst);
            self.inner.put(bytes, media_type)
        }

        fn get<'a>(
            &'a self,
            blob: &'a truso_blob::BlobRef,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<u8>, BlobError>> + Send + 'a>>
        {
            self.inner.get(blob)
        }
    }

    /// A runner of `A` whose blob store is `blobs`, every payload offloaded.
    async fn offloading_runner<A: Agent>(
        writer: FakeWriter,
        blobs: Arc<CountingStore>,
    ) -> (Runner<A, FakeWriter>, i32) {
        let mut config = test_config(
            Arc::new(SystemClock::new()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        config.blobs = Some(blobs);
        config.blob_options = BlobOptions { threshold: 0 };
        let (runner, p) = runner_with::<A>(config, writer, Box::new(MemoryStore::default()));
        runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        (runner, p)
    }

    #[tokio::test]
    async fn lone_dead_letter_builds_no_straggler_snapshot_and_the_next_unit_takes_them() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(CountingStore::new(usize::MAX));
        let (mut runner, p) = offloading_runner::<Counter>(writer, blobs.clone()).await;
        let stragglers = seed_stragglers(&mut runner, p, 300);
        // A command of an agent of another partition: the batch is one
        // dead letter.
        let other = (0..)
            .map(|i| format!("o{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        runner
            .process("t.commands", vec![add_to(&other, p, 7, 1)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            // The extra unit, then the dead letter's.
            assert_eq!(log.committed, [7, 8]);
            assert_eq!(log.dead, [(7, DeadReason::Misplaced, false)]);
            assert_eq!(log.snapshots.len(), 44);
            assert!(
                snapshot_calls(&log.units[1]).is_empty(),
                "{:?}",
                log.units[1]
            );
        }
        // Only the snapshots committed were offloaded: no orphan blob.
        assert_eq!(blobs.puts(), (44, 0));
        let part = &runner.parts[&p];
        assert!(
            stragglers[..44]
                .iter()
                .all(|s| part.tracker.dirty(s).is_none())
        );
        assert!(
            stragglers[44..]
                .iter()
                .all(|s| part.tracker.dirty(s).is_some())
        );
        // No journal record: the head, so the bound, did not move.
        assert_eq!(part.tracker.head(), 300);

        // The next unit that commits snapshots the rest.
        runner
            .process("t.commands", vec![add_one(p, 8)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [7, 8, 9]);
            let last = log.units.last().unwrap();
            assert_eq!(
                snapshotted(last),
                stragglers[44..]
                    .iter()
                    .map(AgentId::as_str)
                    .collect::<Vec<_>>()
            );
            assert_eq!(log.watermarks.last(), Some(&300));
        }
        // 256 snapshots and the batch's own journal records.
        let (stored, refused) = blobs.puts();
        assert!(stored >= 300 && refused == 0, "{stored} {refused}");
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_none()));
    }

    #[tokio::test]
    async fn early_too_large_builds_no_straggler_snapshot_and_the_next_unit_takes_them() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        // Payloads over 1 000 bytes are over the blob store's limit.
        let blobs = Arc::new(CountingStore::new(1000));
        let (mut runner, p) = offloading_runner::<Big>(writer, blobs.clone()).await;
        runner.config.snapshots = None;
        let agents = agents_in(p, 301);
        let stragglers: Vec<AgentId> = agents[1..]
            .iter()
            .map(|a| AgentId::from(a.as_str()))
            .collect();
        for (offset, agent) in (0..).zip(&agents[1..]) {
            runner
                .process("t.commands", vec![grow_of(agent, p, offset, 10)])
                .await
                .unwrap();
        }
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        assert_eq!(runner.parts[&p].tracker.stragglers(0).len(), 300);
        let before = blobs.puts();
        let committed = log.lock().unwrap().committed.len();
        // a's command journals 5 000 bytes: over the blob store's limit, so
        // the batch ends `TooLarge` before its unit begins, and the command
        // is dead-lettered alone.
        runner
            .process("t.commands", vec![grow_by(p, 300, 5000)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            // The extra unit, then the dead letter's.
            assert_eq!(log.committed[committed..], [300, 301]);
            assert_eq!(log.dead, [(300, DeadReason::TooLarge, false)]);
            assert!(snapshot_calls(log.units.last().unwrap()).is_empty());
        }
        let after = blobs.puts();
        // The extra unit's 44 snapshots, a's first record (its input) and
        // its refused second one (the event).
        assert_eq!((after.0 - before.0, after.1 - before.1), (45, 1));
        let part = &runner.parts[&p];
        assert!(
            stragglers[..44]
                .iter()
                .all(|s| part.tracker.dirty(s).is_none())
        );
        assert!(
            stragglers[44..]
                .iter()
                .all(|s| part.tracker.dirty(s).is_some())
        );

        runner
            .process("t.commands", vec![grow_by(p, 301, 10)])
            .await
            .unwrap();
        {
            let log = log.lock().unwrap();
            let last = log.units.last().unwrap();
            assert_eq!(
                snapshotted(last),
                stragglers[44..]
                    .iter()
                    .map(AgentId::as_str)
                    .collect::<Vec<_>>()
            );
        }
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_none()));
        assert_eq!(blobs.puts().1, 1);
    }

    #[tokio::test]
    async fn five_thousand_stragglers_are_all_covered_before_the_first_batch_commits() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        let stragglers = seed_stragglers(&mut runner, p, 5000);
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_none()));
        assert_eq!(value(&runner, p), Some(1));
        let log = log.lock().unwrap();
        // 4 744 in 19 extra units, then 256 with the batch.
        assert_eq!(log.units.len(), 20);
        assert!(log.units[..19].iter().all(|unit| extra(unit)));
        assert_eq!(log.committed[..19], [0; 19]);
        assert_eq!(log.committed[19], 1);
        assert_eq!(log.snapshots.len(), 5000);
        assert_eq!(snapshotted(&log.units[19]).len(), 256);
        assert!(log.units[19].iter().any(|c| c.starts_with("journal a ")));
    }

    #[tokio::test]
    async fn fenced_extra_unit_marks_the_partition_fenced() {
        let writer = FakeWriter::new([Err(StorageError::Fenced)]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        seed_stragglers(&mut runner, p, 300);
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        assert!(runner.fenced.contains_key(&p));
        assert!(!runner.parts.contains_key(&p));
        let log = log.lock().unwrap();
        // The extra unit was begun; the batch's never was.
        assert_eq!(log.begun, 1);
        assert!(log.committed.is_empty());
        assert_eq!(log.snapshots_put.len(), 44);
        assert!(log.snapshots.is_empty() && log.journal.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn forced_pass_stops_calling_a_failed_blob_store_and_writes_small_snapshots() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;
        runner.config.blob_options = BlobOptions { threshold: 800 };
        // Built without a policy: no pass runs while they are set up.
        runner.config.snapshots = None;
        let agents = agents_in(p, 5);
        // Three agents of 1 000 bytes (over the threshold), one of 10.
        let mut offset = 0;
        for agent in &agents[..3] {
            let batch = vec![
                grow_of(agent, p, offset, 500),
                grow_of(agent, p, offset + 1, 500),
            ];
            runner.process("t.commands", batch).await.unwrap();
            offset += 2;
        }
        runner
            .process("t.commands", vec![grow_of(&agents[3], p, offset, 10)])
            .await
            .unwrap();
        assert_eq!(blobs.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        runner
            .process("t.commands", vec![grow_of(&agents[4], p, offset + 1, 10)])
            .await
            .unwrap();
        // The first large straggler's put alone.
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed.last(), Some(&(offset + 2)));
            let put: Vec<&str> = log.snapshots.iter().map(|(s, _)| s.as_str()).collect();
            assert_eq!(put, [agents[3].as_str()]);
        }
        let part = &runner.parts[&p];
        for agent in &agents[..3] {
            assert!(part.tracker.dirty(&AgentId::from(agent.as_str())).is_some());
        }
        let lines = lines.all();
        let warned = warned(&lines, "holds the watermark back");
        assert_eq!(warned.len(), 3, "{lines:?}");
        for (line, agent) in warned.iter().zip(&agents[..3]) {
            assert!(line.contains(&format!("agent={agent}")), "{line}");
            assert!(line.contains("reason=blob_unavailable"), "{line}");
        }
        let counts = blocked_counts(snapshotter.snapshot());
        assert_eq!(counts, HashMap::from([("blob_unavailable".to_owned(), 3)]));
    }

    #[tokio::test(start_paused = true)]
    async fn unit_stops_calling_a_failed_blob_store_and_writes_small_snapshots() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let blobs = Arc::new(blobs::FailingStore::new(|| {
            BlobError::Unavailable("down".into())
        }));
        let (mut runner, p) = big_runner(writer, blobs.clone()).await;
        runner.config.blob_options = BlobOptions { threshold: 800 };
        runner.config.snapshots = every(4);
        let agents = agents_in(p, 3);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        // All three reach every; a and b with 1 000 bytes, c with 20.
        let batch = vec![
            grow_of(&agents[0], p, 0, 500),
            grow_of(&agents[0], p, 1, 500),
            grow_of(&agents[1], p, 2, 500),
            grow_of(&agents[1], p, 3, 500),
            grow_of(&agents[2], p, 4, 10),
            grow_of(&agents[2], p, 5, 10),
        ];
        runner.process("t.commands", batch).await.unwrap();
        assert_eq!(
            blobs.calls.load(std::sync::atomic::Ordering::SeqCst),
            blobs::MAX_BLOB_ATTEMPTS
        );
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [6]);
            let put: Vec<&str> = log.snapshots.iter().map(|(s, _)| s.as_str()).collect();
            assert_eq!(put, [agents[2].as_str()]);
        }
        let lines = lines.all();
        let warned = warned(&lines, "could not be stored in the blob store");
        assert_eq!(warned.len(), 2, "{lines:?}");
        for (line, agent) in warned.iter().zip(&agents[..2]) {
            assert!(line.contains(&format!("agent={agent}")), "{line}");
            assert!(line.contains("failure=unavailable"), "{line}");
        }
    }

    #[tokio::test]
    async fn straggler_whose_key_the_unit_creates_is_sealed_with_it() {
        // a has state but no key: its type was not encrypted then.
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = fake_runner(writer).await;
        runner.config.snapshots = None;
        runner
            .process("t.commands", vec![add_one(p, 0)])
            .await
            .unwrap();
        runner.config.encrypted = true;
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 0,
        });
        let a = AgentId::from("a");
        assert_eq!(
            runner.parts[&p].tracker.stragglers(0),
            std::slice::from_ref(&a)
        );
        assert!(runner.parts[&p].keys.is_empty());
        // a's command names a blob that cannot be fetched: its dead letter
        // is sealed with a key created in the unit. b's command keeps the
        // batch from being a lone dead letter.
        let b = agents_in(p, 2).pop().unwrap();
        let mut missing = add_one(p, 1);
        let blob = truso_blob::BlobRef::of(b"5", "application/json");
        missing
            .headers
            .push((headers::BLOB.to_owned(), blob.to_header().into_bytes()));
        runner
            .process("t.commands", vec![missing, add_to(&b, p, 2, 1)])
            .await
            .unwrap();
        let key = runner.parts[&p].keys["a"].clone();
        let record = {
            let log = log.lock().unwrap();
            assert_eq!(log.dead, [(1, DeadReason::BlobMissing, false)]);
            assert!(
                log.units[1].contains(&"put_key a".to_owned()),
                "{:?}",
                log.units[1]
            );
            let of_a: Vec<&SnapshotRecord> = log
                .snapshots
                .iter()
                .filter(|(agent, _)| agent == "a")
                .map(|(_, record)| record)
                .collect();
            assert_eq!(of_a.len(), 1, "{:?}", log.snapshots);
            assert_eq!(of_a[0].key_id.as_deref(), Some(key.id()));
            assert!(of_a[0].encryption.is_some());
            of_a[0].clone()
        };
        assert_eq!(
            open_cell::<Counter>(&a, &record, Some(&key)).await,
            runner.parts[&p].cells[&a]
        );
    }

    // ---- Timers and wait timeouts ------------------------------------------

    /// An agent that schedules the timer `Set` names, or opens a wait with
    /// the timeout `Ask` names, and records each firing it gets.
    struct Alarm;

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    enum AlarmCmd {
        Set { id: String, after_ms: u64 },
        Ask { timeout_ms: u64 },
        Cancel { id: String },
    }

    impl Agent for Alarm {
        const TYPE: &'static str = "alarm";
        type State = Vec<String>;
        type Command = AlarmCmd;
        type Event = String;

        fn handle(
            _state: &Vec<String>,
            input: truso_core::Input<AlarmCmd>,
            ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<String> {
            use truso_core::{Decision, Input};
            match input {
                Input::Command(AlarmCmd::Set { id, after_ms }) => {
                    ctx.schedule(&id, Duration::from_millis(after_ms));
                    Decision::Accept(vec![])
                }
                Input::Command(AlarmCmd::Ask { timeout_ms }) => {
                    ctx.await_human(&"q", Some(Duration::from_millis(timeout_ms)));
                    Decision::Accept(vec![])
                }
                Input::Command(AlarmCmd::Cancel { id }) => {
                    ctx.cancel(&id);
                    Decision::Accept(vec![])
                }
                Input::TimerFired(_) => Decision::Accept(vec!["fired".into()]),
                Input::WaitTimedOut(_) => Decision::Accept(vec!["timed out".into()]),
                _ => Decision::Reject("unexpected".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    /// A record sent to a [`SentSink`]: partition, key, payload, headers.
    type Sent = (i32, String, Vec<u8>, Vec<(String, String)>);

    /// A command sink that keeps what it is sent, in the order its sends
    /// complete. A send of a firing whose timer id has a delay in the
    /// second field completes that long (tokio time) after it starts; one
    /// whose timer id is in the third fails and stores nothing.
    #[derive(Clone, Default)]
    struct SentSink(
        Arc<Mutex<Vec<Sent>>>,
        Arc<Mutex<HashMap<String, Duration>>>,
        Arc<Mutex<HashSet<String>>>,
    );

    impl SentSink {
        fn all(&self) -> Vec<Sent> {
            self.0.lock().unwrap().clone()
        }

        /// Makes the send of a firing of timer `id` take `delay`.
        fn delay(&self, id: &str, delay: Duration) {
            self.1.lock().unwrap().insert(id.to_owned(), delay);
        }

        /// The timer ids of the firings sent, in the order stored.
        fn timer_ids(&self) -> Vec<String> {
            self.all()
                .into_iter()
                .filter_map(|(_, _, _, headers)| {
                    headers
                        .into_iter()
                        .find(|(k, _)| k == headers::TIMER_ID)
                        .map(|(_, v)| v)
                })
                .collect()
        }
    }

    impl truso_storage::CommandSink for SentSink {
        fn send<'a>(
            &'a self,
            agent_id: &'a str,
            payload: &'a [u8],
            headers: &'a [(&'a str, &'a str)],
        ) -> truso_storage::BoxFuture<'a, Result<(i32, i64), StorageError>> {
            self.send_to_partition(partition_for(agent_id, PARTS), agent_id, payload, headers)
        }

        fn send_to_partition<'a>(
            &'a self,
            partition: i32,
            agent_id: &'a str,
            payload: &'a [u8],
            headers: &'a [(&'a str, &'a str)],
        ) -> truso_storage::BoxFuture<'a, Result<(i32, i64), StorageError>> {
            let headers: Vec<(String, String)> = headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            let delay = headers
                .iter()
                .find(|(k, _)| k == headers::TIMER_ID)
                .and_then(|(_, id)| self.1.lock().unwrap().get(id).copied());
            let fails = headers
                .iter()
                .find(|(k, _)| k == headers::TIMER_ID)
                .is_some_and(|(_, id)| self.2.lock().unwrap().contains(id));
            let record = (partition, agent_id.to_owned(), payload.to_vec(), headers);
            Box::pin(async move {
                if let Some(delay) = delay {
                    tokio::time::sleep(delay).await;
                }
                if fails {
                    return Err(StorageError::Fatal("refused".into()));
                }
                let mut sent = self.0.lock().unwrap();
                sent.push(record);
                Ok((partition, sent.len() as i64))
            })
        }

        fn send_raw<'a>(
            &'a self,
            _partition: i32,
            _key: Option<&'a [u8]>,
            _payload: &'a [u8],
            _headers: &'a [(&'a str, &'a [u8])],
        ) -> truso_storage::BoxFuture<'a, Result<(i32, i64), StorageError>> {
            unreachable!("the runner sends no raw record")
        }
    }

    /// An [`Alarm`] runner owning the partition of agent `a`, on `clock`,
    /// whose dispatcher sends to the returned sink.
    fn alarm_runner(
        clock: &TestClock,
        writer: FakeWriter,
    ) -> (Runner<Alarm, FakeWriter>, i32, SentSink) {
        let store = Box::new(MemoryStore::default());
        alarm_runner_on(clock, writer, store, Passivation::off())
    }

    /// [`alarm_runner`] with `store`, passivating by `policy`.
    fn alarm_runner_on(
        clock: &TestClock,
        writer: FakeWriter,
        store: Box<dyn StateStore>,
        policy: Passivation,
    ) -> (Runner<Alarm, FakeWriter>, i32, SentSink) {
        let mut config = test_config(
            Arc::new(clock.clone()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        config.passivation = policy;
        let (mut runner, p) = runner_with::<Alarm>(config, writer, store);
        let sink = SentSink::default();
        let c = &runner.config;
        let setup = ToolSetup {
            registry: c.tools.clone(),
            allowed: c.allowed.clone(),
            clock: Arc::clone(&c.clock),
            max_result: 1 << 20,
            blobs: None,
            limit: EffectLimit::new(None),
        };
        let regen = crate::dispatch::RegenSetup {
            journal: c.storage.reader(),
            policy: None,
        };
        let shared: Arc<dyn truso_storage::CommandSink> = Arc::new(sink.clone());
        runner.dispatcher = Dispatcher::with_sink("node-1", "t", None, shared, setup, regen);
        (runner, p, sink)
    }

    /// `cmd` for agent `a` at `offset` of partition `p`, with broker
    /// timestamp `at_ms`.
    fn alarm(p: i32, offset: i64, at_ms: i64, cmd: &AlarmCmd) -> CommandRecord {
        let mut rec = command("a", p, offset, &serde_json::to_vec(cmd).unwrap());
        rec.timestamp_ms = at_ms;
        rec
    }

    fn set(p: i32, offset: i64, at_ms: i64, id: &str, after_ms: u64) -> CommandRecord {
        let cmd = AlarmCmd::Set {
            id: id.into(),
            after_ms,
        };
        alarm(p, offset, at_ms, &cmd)
    }

    /// What `sink` holds once the firing tasks spawned so far have run.
    async fn sent(sink: &SentSink) -> Vec<Sent> {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        sink.all()
    }

    fn timer_fired(p: i32, id: &str, due: &str) -> Sent {
        let headers = [
            (headers::KIND, headers::KIND_TIMER_FIRED),
            (headers::TIMER_ID, id),
            (headers::DUE, due),
        ];
        (
            p,
            "a".into(),
            Vec::new(),
            headers
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }

    #[tokio::test]
    async fn due_timer_is_sent_to_the_agents_partition() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        clock.advance(Duration::from_millis(1_000));
        runner
            .process("t.commands", vec![set(p, 0, 1_000, "remind", 5_000)])
            .await
            .unwrap();
        // Also a wait timeout, due later.
        let ask = alarm(p, 1, 1_000, &AlarmCmd::Ask { timeout_ms: 7_000 });
        runner.process("t.commands", vec![ask]).await.unwrap();
        clock.advance(Duration::from_millis(5_000));
        runner.fire_due();
        assert_eq!(sent(&sink).await, [timer_fired(p, "remind", "6000")]);

        clock.advance(Duration::from_millis(2_000));
        runner.fire_due();
        let wait_headers: Vec<(String, String)> = [
            (headers::KIND, headers::KIND_WAIT_TIMED_OUT),
            (headers::WAIT_ID, "a:w1"),
            (headers::DUE, "8000"),
        ]
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
        assert_eq!(
            sent(&sink).await,
            [
                timer_fired(p, "remind", "6000"),
                (p, "a".into(), Vec::new(), wait_headers)
            ]
        );

        // The firing, sent back as the backend delivers it, is consumed and
        // leaves the wheel.
        let mut rec = with_headers(
            headers::KIND_TIMER_FIRED,
            b"",
            &[(headers::TIMER_ID, b"remind"), (headers::DUE, b"6000")],
        );
        (rec.partition, rec.offset) = (p, 2);
        runner.process("t.commands", vec![rec]).await.unwrap();
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state, ["fired"]);
        assert!(cell.timers.is_empty());
        clock.advance(Duration::from_secs(60));
        runner.fire_due();
        let resent = sent(&sink).await;
        assert_eq!(resent.len(), 3, "only the wait timeout is resent");
        assert_eq!(resent[2].3[0].1, headers::KIND_WAIT_TIMED_OUT);
    }

    #[tokio::test]
    async fn moved_timer_leaves_one_row_in_the_store() {
        let config = test_config(
            Arc::new(TestClock::default()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        let disk = SharedStore::default();
        let writer = FakeWriter::new([]);
        let (mut runner, p) = runner_with::<Alarm>(config, writer, Box::new(disk.clone()));
        for (offset, after_ms) in [(0, 5_000), (1, 9_000)] {
            let cmd = set(p, offset, 1_000, "remind", after_ms);
            runner.process("t.commands", vec![cmd]).await.unwrap();
        }
        // The runner gave the agent's cell before each transaction, so the
        // second deleted the first one's row.
        let rows = disk.scan_prefix(b"t/").unwrap();
        let dues: Vec<serde_json::Value> = rows
            .iter()
            .map(|(_, row)| serde_json::from_slice::<serde_json::Value>(row).unwrap()["due"].take())
            .collect();
        assert_eq!(dues, [10_000]);
    }

    #[tokio::test(start_paused = true)]
    async fn timer_is_not_sent_before_its_due_time() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        runner
            .process("t.commands", vec![set(p, 0, 0, "t", 5_000)])
            .await
            .unwrap();
        assert_eq!(runner.timer_wake(), Some(Duration::from_millis(5_000)));
        clock.advance(Duration::from_millis(4_999));
        runner.fire_due();
        assert!(sent(&sink).await.is_empty());
        assert_eq!(runner.timer_wake(), Some(Duration::from_millis(5_000)));

        // `poll` waits for the due time, not longer.
        let mut src = Queued(VecDeque::new());
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        let early = tokio::time::timeout(
            Duration::from_secs(60),
            runner.poll(&mut src, &mut batches, &mut stop),
        )
        .await;
        assert!(early.is_err(), "poll returned before the due time");
        assert!(sent(&sink).await.is_empty());
        let advance = {
            let clock = clock.clone();
            async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                clock.advance(Duration::from_millis(1));
                std::future::pending::<()>().await;
            }
        };
        let next = tokio::select! {
            next = runner.poll(&mut src, &mut batches, &mut stop) => next,
            () = advance => unreachable!(),
        };
        assert_eq!(next.unwrap().unwrap(), Next::Wake);
        assert_eq!(sent(&sink).await, [timer_fired(p, "t", "5000")]);
    }

    /// Overdue timers t1, t2, t3 whose sends would complete in reverse
    /// order if they ran at once: storage gets them in due order.
    #[tokio::test(start_paused = true)]
    async fn firings_of_a_partition_are_stored_in_due_order() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        for (offset, (id, after_ms)) in [("t1", 10), ("t2", 20), ("t3", 30)].iter().enumerate() {
            let rec = set(p, offset as i64, 0, id, *after_ms);
            runner.process("t.commands", vec![rec]).await.unwrap();
        }
        sink.delay("t1", Duration::from_millis(300));
        sink.delay("t2", Duration::from_millis(200));
        sink.delay("t3", Duration::from_millis(100));
        clock.advance(Duration::from_millis(30));
        runner.fire_due();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sink.timer_ids(), ["t1", "t2", "t3"]);
    }

    /// A firing of a later pass does not overtake one of an earlier pass
    /// still being sent.
    #[tokio::test(start_paused = true)]
    async fn later_pass_does_not_overtake_an_earlier_one() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        runner
            .process("t.commands", vec![set(p, 0, 0, "slow", 10)])
            .await
            .unwrap();
        runner
            .process("t.commands", vec![set(p, 1, 0, "fast", 20)])
            .await
            .unwrap();
        sink.delay("slow", Duration::from_millis(500));
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            sink.timer_ids().is_empty(),
            "the slow send is still running"
        );
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sink.timer_ids(), ["slow", "fast"]);
    }

    /// A failed send does not hold up the firings queued after it.
    #[tokio::test(start_paused = true)]
    async fn failed_firing_send_does_not_block_the_next() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        runner
            .process("t.commands", vec![set(p, 0, 0, "bad", 10)])
            .await
            .unwrap();
        runner
            .process("t.commands", vec![set(p, 1, 0, "good", 10)])
            .await
            .unwrap();
        sink.2.lock().unwrap().insert("bad".into());
        sink.delay("bad", Duration::from_millis(100));
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sink.timer_ids(), ["good"]);
    }

    /// While one send is slow, later passes queue nothing twice, however
    /// long it takes: storage gets one copy of each firing. The resend
    /// interval of a firing starts when its send ends.
    #[tokio::test(start_paused = true)]
    async fn slow_send_queues_no_firing_twice() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        for (offset, id) in ["a-slow", "b", "c"].iter().enumerate() {
            let rec = set(p, offset as i64, 0, id, 10);
            runner.process("t.commands", vec![rec]).await.unwrap();
        }
        sink.delay("a-slow", Duration::from_secs(1));
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        assert!(sent(&sink).await.is_empty());
        for _ in 0..2 {
            clock.advance(Duration::from_secs(31));
            runner.fire_due();
            assert!(sent(&sink).await.is_empty());
            let wake = runner.timer_wake().unwrap();
            assert!(wake > clock.monotonic(), "the runner would spin");
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(sink.timer_ids(), ["a-slow", "b", "c"]);

        // The sends ended now: nothing is sent again before 30 s from here.
        runner.fire_due();
        let ended = clock.monotonic();
        assert_eq!(runner.timer_wake(), Some(ended + Duration::from_secs(30)));
        clock.advance(Duration::from_secs(30) - Duration::from_millis(1));
        runner.fire_due();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(sink.timer_ids().len(), 3);
        clock.advance(Duration::from_millis(1));
        runner.fire_due();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(sink.timer_ids(), ["a-slow", "b", "c", "a-slow", "b", "c"]);
    }

    /// Neither the send in flight nor a queued firing is stored once the
    /// partition is released or fenced.
    #[tokio::test(start_paused = true)]
    async fn queued_firings_are_dropped_with_their_partition() {
        for fence in [false, true] {
            let clock = TestClock::default();
            let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
            for (offset, id) in ["a-slow", "b-fast"].iter().enumerate() {
                let rec = set(p, offset as i64, 0, id, 10);
                runner.process("t.commands", vec![rec]).await.unwrap();
            }
            sink.delay("a-slow", Duration::from_secs(1));
            clock.advance(Duration::from_millis(10));
            runner.fire_due();
            assert!(sent(&sink).await.is_empty());
            if fence {
                runner.mark_fenced(p).await;
            } else {
                runner.release(p).await;
            }
            clock.advance(Duration::from_secs(60));
            runner.fire_due();
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert!(sink.all().is_empty(), "fence: {fence}");
        }
    }

    #[tokio::test]
    async fn unconsumed_firing_is_resent_after_30s() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        runner
            .process("t.commands", vec![set(p, 0, 0, "t", 10)])
            .await
            .unwrap();
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        assert_eq!(sent(&sink).await.len(), 1);
        // Polled again and again: not resent before 30 s.
        clock.advance(Duration::from_secs(30) - Duration::from_millis(1));
        runner.fire_due();
        assert_eq!(sent(&sink).await.len(), 1);
        assert_eq!(
            runner.timer_wake(),
            Some(Duration::from_millis(10) + Duration::from_secs(30))
        );
        clock.advance(Duration::from_millis(1));
        runner.fire_due();
        assert_eq!(
            sent(&sink).await,
            [timer_fired(p, "t", "10"), timer_fired(p, "t", "10")]
        );
    }

    #[tokio::test]
    async fn recovered_partition_fires_overdue_timers() {
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        clock.advance(Duration::from_millis(9_000));
        let cell = |timers: &[(&str, i64)]| AgentCell::<Alarm> {
            timers: timers
                .iter()
                .map(|(id, due)| ((*id).to_owned(), Timestamp::from_millis(*due)))
                .collect(),
            ..AgentCell::default()
        };
        let mut erased = cell(&[("gone", 1)]);
        erased.erased = true;
        let cells = HashMap::from([
            (
                AgentId::from("a"),
                cell(&[("late", 2_000), ("later", 50_000)]),
            ),
            (AgentId::from("hollow"), cell(&[("held", 1)])),
            (AgentId::from("erased"), erased),
        ]);
        let hollow = HashSet::from([AgentId::from("hollow")]);
        let mut store = PartitionStore::new(
            Box::new(MemoryStore::default()),
            "t",
            p,
            Alarm::SCHEMA_VERSION,
        );
        // The store holds what recovery returns.
        store.seed(&cells, &hollow, None).unwrap();
        let store = BlockingStore::new(store);
        let mut recovered = Recovered::nothing(Passivation::off());
        recovered.quarantined = hollow;
        let (mut state, pending) = PartitionState::from_recovered(
            FakeWriter::new([]),
            store,
            Default::default(),
            recovered,
            &runner.config,
            p,
        );
        state.refill_wheel(&runner.config).await.unwrap();
        runner.parts.remove(&p);
        runner.hold(p, state, pending, clock.monotonic());
        runner.fire_due();
        assert_eq!(sent(&sink).await, [timer_fired(p, "late", "2000")]);
    }

    #[tokio::test]
    async fn firing_for_an_erased_agent_is_dead_lettered() {
        let clock = TestClock::default();
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, sink) = alarm_runner(&clock, writer);
        runner.config.encrypted = true;
        runner
            .process("t.commands", vec![set(p, 0, 0, "t", 10)])
            .await
            .unwrap();
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        assert_eq!(sent(&sink).await.len(), 1);
        runner
            .process("t.commands", vec![erase("a", p, 1)])
            .await
            .unwrap();
        assert!(runner.parts[&p].cells[&AgentId::from("a")].erased);
        assert_eq!(runner.timer_wake(), None, "an erased agent's entry is gone");
        // The firing sent before the erase arrives after it.
        let mut rec = with_headers(
            headers::KIND_TIMER_FIRED,
            b"",
            &[(headers::TIMER_ID, b"t"), (headers::DUE, b"10")],
        );
        (rec.partition, rec.offset) = (p, 2);
        runner.process("t.commands", vec![rec]).await.unwrap();
        let dead = log.lock().unwrap().dead.clone();
        assert_eq!(dead.len(), 1);
        assert_eq!((dead[0].0, dead[0].1), (2, DeadReason::Erased));
        clock.advance(Duration::from_secs(60));
        runner.fire_due();
        assert_eq!(
            sent(&sink).await.len(),
            1,
            "nothing is sent for an erased agent"
        );
    }

    #[tokio::test]
    async fn no_timer_id_in_logs() {
        const ID: &str = "secret-timer-7f3a";
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let clock = TestClock::default();
        let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
        runner.config.encrypted = true;
        runner
            .process("t.commands", vec![set(p, 0, 0, ID, 10)])
            .await
            .unwrap();
        clock.advance(Duration::from_millis(10));
        runner.fire_due();
        assert_eq!(sent(&sink).await.len(), 1);
        // The resend fails.
        sink.2.lock().unwrap().insert(ID.into());
        clock.advance(Duration::from_secs(30));
        runner.fire_due();
        assert_eq!(sent(&sink).await.len(), 1);
        let mut rec = with_headers(
            headers::KIND_TIMER_FIRED,
            b"",
            &[(headers::TIMER_ID, ID.as_bytes()), (headers::DUE, b"10")],
        );
        (rec.partition, rec.offset) = (p, 1);
        runner.process("t.commands", vec![rec]).await.unwrap();
        // A stale firing, rejected.
        let mut rec = with_headers(
            headers::KIND_TIMER_FIRED,
            b"",
            &[(headers::TIMER_ID, ID.as_bytes()), (headers::DUE, b"10")],
        );
        (rec.partition, rec.offset) = (p, 2);
        runner.process("t.commands", vec![rec]).await.unwrap();
        let all = lines.all();
        assert!(
            all.iter().any(|line| line.contains("sending its firing")),
            "the firing is logged: {all:#?}"
        );
        assert!(
            all.iter()
                .any(|line| line.contains("sending a firing failed")),
            "the failed send is logged: {all:#?}"
        );
        for line in &all {
            assert!(!line.contains(ID), "{line}");
        }
    }

    // ---- The windowed wheel ------------------------------------------------

    /// An [`alarm_runner_on`] a disk, returned, that holds `cells`, with its
    /// wheel filled as an open fills it.
    async fn opened_alarms(
        clock: &TestClock,
        policy: Passivation,
        cells: HashMap<AgentId, AgentCell<Alarm>>,
    ) -> (Runner<Alarm, FakeWriter>, i32, SentSink, SharedStore) {
        let disk = SharedStore::default();
        let store = Box::new(disk.clone());
        let (mut runner, p, sink) = alarm_runner_on(clock, FakeWriter::new([]), store, policy);
        let part = runner.parts.get_mut(&p).unwrap();
        let seeded = cells.clone();
        part.store
            .run(move |store| {
                store.restore(0, 0, &HashSet::new())?;
                store.seed(&seeded, &HashSet::new(), None)?;
                store.seeded(Some(0))
            })
            .await
            .unwrap();
        part.cells = resident(cells, &part.store, &runner.config);
        part.refill_wheel(&runner.config).await.unwrap();
        (runner, p, sink, disk)
    }

    /// Advances `clock` by `by`, then polls as long as the runner has a
    /// wake time that has come.
    async fn tick(runner: &mut Runner<Alarm, FakeWriter>, clock: &TestClock, by: Duration) {
        clock.advance(by);
        let mut src = Queued(VecDeque::new());
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        for _ in 0..5 {
            let wake = runner
                .timer_wake()
                .into_iter()
                .chain(runner.idle_deadline());
            if wake.min().is_none_or(|wake| wake > clock.monotonic()) {
                return;
            }
            let next = runner.poll(&mut src, &mut batches, &mut stop).await;
            assert_eq!(next.unwrap().unwrap(), Next::Wake);
        }
        panic!("the runner spins");
    }

    /// Processes `batch` as [`Runner::serve`] does.
    async fn serve_batch(runner: &mut Runner<Alarm, FakeWriter>, batch: Vec<CommandRecord>) {
        run_batch(runner, batch).await;
        runner.refill_wheels().await.unwrap();
        runner.fire_due();
    }

    /// The firing `sent`, delivered at `offset`.
    fn firing_of(sent: &Sent, offset: i64) -> CommandRecord {
        let (p, agent, payload, headers) = sent;
        let mut rec = command(agent, *p, offset, payload);
        rec.kind = headers[0].1.clone();
        rec.command_id = None;
        rec.headers = headers
            .iter()
            .map(|(name, value)| (name.clone(), value.clone().into_bytes()))
            .collect();
        rec
    }

    fn timer_rows(disk: &SharedStore) -> usize {
        disk.scan_prefix(b"t/").unwrap().len()
    }

    const HALF_MINUTE: Duration = Duration::from_secs(30);
    const TEN_MINUTES_MS: u64 = 600_000;

    #[tokio::test]
    async fn timer_beyond_the_horizon_fires_after_refills() {
        let clock = TestClock::default();
        let (mut runner, p, sink, disk) =
            opened_alarms(&clock, Passivation::off(), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", TEN_MINUTES_MS)]).await;
        assert_eq!(runner.parts[&p].wheel.len(), 0);
        assert_eq!(timer_rows(&disk), 1);
        for _ in 0..19 {
            tick(&mut runner, &clock, HALF_MINUTE).await;
            assert!(sent(&sink).await.is_empty(), "at {}", clock.now());
        }
        tick(&mut runner, &clock, HALF_MINUTE - Duration::from_millis(1)).await;
        assert!(sent(&sink).await.is_empty());
        tick(&mut runner, &clock, Duration::from_millis(1)).await;
        assert_eq!(sent(&sink).await, [timer_fired(p, "t", "600000")]);
        let firing = firing_of(&sink.all()[0], 1);
        serve_batch(&mut runner, vec![firing]).await;
        for _ in 0..20 {
            tick(&mut runner, &clock, HALF_MINUTE).await;
        }
        assert_eq!(sent(&sink).await.len(), 1);
    }

    #[tokio::test]
    async fn cancelled_timer_outside_the_window_never_fires() {
        let clock = TestClock::default();
        let (mut runner, p, sink, disk) =
            opened_alarms(&clock, Passivation::off(), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", TEN_MINUTES_MS)]).await;
        tick(&mut runner, &clock, HALF_MINUTE).await;
        assert_eq!(runner.parts[&p].wheel.len(), 0);
        let cancel = alarm(p, 1, 30_000, &AlarmCmd::Cancel { id: "t".into() });
        serve_batch(&mut runner, vec![cancel]).await;
        assert_eq!(timer_rows(&disk), 0);
        for _ in 0..25 {
            tick(&mut runner, &clock, HALF_MINUTE).await;
        }
        assert!(sent(&sink).await.is_empty());
    }

    #[tokio::test]
    async fn timer_moved_into_the_window_fires_once() {
        let clock = TestClock::default();
        let (mut runner, p, sink, _) =
            opened_alarms(&clock, Passivation::off(), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", TEN_MINUTES_MS)]).await;
        tick(&mut runner, &clock, HALF_MINUTE).await;
        serve_batch(&mut runner, vec![set(p, 1, 30_000, "t", 10_000)]).await;
        assert_eq!(runner.parts[&p].wheel.len(), 1);
        tick(&mut runner, &clock, Duration::from_secs(10)).await;
        assert_eq!(sent(&sink).await, [timer_fired(p, "t", "40000")]);
        let firing = firing_of(&sink.all()[0], 2);
        serve_batch(&mut runner, vec![firing]).await;
        for _ in 0..25 {
            tick(&mut runner, &clock, HALF_MINUTE).await;
        }
        assert_eq!(sent(&sink).await.len(), 1);
    }

    #[tokio::test]
    async fn evicted_agents_timer_fires_and_activates_it() {
        let clock = TestClock::default();
        let (mut runner, p, sink, _) = opened_alarms(&clock, at_most(1), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", TEN_MINUTES_MS)]).await;
        let other = agents_in(p, 2).pop().unwrap();
        let mut rec = set(p, 1, 0, "other", 2 * TEN_MINUTES_MS);
        rec.agent_id = other.clone();
        serve_batch(&mut runner, vec![rec]).await;
        assert!(!is_resident(&runner, p, "a"));
        for _ in 0..20 {
            assert!(sent(&sink).await.is_empty());
            tick(&mut runner, &clock, HALF_MINUTE).await;
        }
        assert_eq!(sent(&sink).await, [timer_fired(p, "t", "600000")]);
        assert!(!is_resident(&runner, p, "a"), "firing needs no cell");
        let firing = firing_of(&sink.all()[0], 2);
        serve_batch(&mut runner, vec![firing]).await;
        let a = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(a.state, ["fired"]);
        assert!(a.timers.is_empty());
        assert!(!is_resident(&runner, p, &other));
    }

    #[tokio::test]
    async fn unconsumed_firing_keeps_its_row_and_a_consumed_one_loses_it() {
        let clock = TestClock::default();
        let (mut runner, p, sink, disk) =
            opened_alarms(&clock, Passivation::off(), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", 10)]).await;
        tick(&mut runner, &clock, Duration::from_millis(10)).await;
        assert_eq!(sent(&sink).await.len(), 1);
        assert_eq!(timer_rows(&disk), 1);
        // A refill finds the entry it holds and does not send it again; the
        // wheel of a new owner does.
        for (new_owner, firings) in [(false, 1), (true, 2)] {
            let part = runner.parts.get_mut(&p).unwrap();
            if new_owner {
                part.wheel = crate::timers::Wheel::default();
            }
            part.refill_wheel(&runner.config).await.unwrap();
            assert_eq!(part.wheel.len(), 1);
            runner.fire_due();
            assert_eq!(sent(&sink).await.len(), firings);
        }
        let firing = firing_of(&sink.all()[0], 1);
        serve_batch(&mut runner, vec![firing]).await;
        assert_eq!(timer_rows(&disk), 0);
        let part = runner.parts.get_mut(&p).unwrap();
        part.wheel = crate::timers::Wheel::default();
        part.refill_wheel(&runner.config).await.unwrap();
        assert_eq!(part.wheel.len(), 0);
    }

    #[tokio::test]
    async fn wheel_holds_at_most_the_bound_ahead_and_every_timer_fires_once() {
        use crate::timers::WHEEL_MAX_AHEAD;
        const AGENTS: usize = 3_000;
        const TIMERS: usize = 30_000;
        // Timer n is due at 2n + 1 ms, the last just before 60 s.
        let clock = TestClock::default();
        let mut cells: HashMap<AgentId, AgentCell<Alarm>> = HashMap::new();
        let agents = agents_in(partition_for("a", PARTS), AGENTS);
        for n in 0..TIMERS {
            let cell = cells.entry(agents[n % AGENTS].as_str().into()).or_default();
            let due = Timestamp::from_millis(2 * n as i64 + 1);
            cell.timers.insert(format!("t{n}"), due);
        }
        let (mut runner, p, sink, disk) = opened_alarms(&clock, Passivation::off(), cells).await;
        assert_eq!(runner.parts[&p].wheel.len(), WHEEL_MAX_AHEAD);

        let mut consumed = 0;
        for second in 1..=60 {
            tick(&mut runner, &clock, Duration::from_secs(1)).await;
            // Those due by now: 500 a second.
            let due = 500 * second;
            for _ in 0..100_000 {
                if sink.0.lock().unwrap().len() >= due {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let all = sent(&sink).await;
            assert_eq!(all.len(), due, "second {second}");
            let batch = (consumed as i64..)
                .zip(&all[consumed..])
                .map(|(offset, sent)| firing_of(sent, offset));
            serve_batch(&mut runner, batch.collect()).await;
            consumed = due;
            let held = runner.parts[&p].wheel.len();
            assert!(held <= WHEEL_MAX_AHEAD, "{held} in second {second}");
        }
        let fired: Vec<String> = sink.timer_ids();
        let expected: Vec<String> = (0..TIMERS).map(|n| format!("t{n}")).collect();
        assert_eq!(fired, expected, "each once, in due order");
        assert_eq!(timer_rows(&disk), 0);
        assert_eq!(runner.timer_wake(), None);
    }

    /// More timers due at one instant than the bound: none is in the wheel
    /// before it, all fire at it, and the refills on the way there are few.
    #[tokio::test]
    async fn more_timers_than_the_bound_at_one_instant_all_fire_on_time() {
        let clock = TestClock::default();
        let mut cell = AgentCell::<Alarm>::default();
        for n in 0..=crate::timers::WHEEL_MAX_AHEAD {
            let due = Timestamp::from_millis(50_000);
            cell.timers.insert(format!("t{n}"), due);
        }
        let all = cell.timers.len();
        let cells = HashMap::from([(AgentId::from("a"), cell)]);
        let (mut runner, p, sink, _) = opened_alarms(&clock, Passivation::off(), cells).await;
        assert_eq!(runner.parts[&p].wheel.len(), 0);
        let mut wakes = 0;
        while clock.now().as_millis() < 50_000 {
            assert!(sent(&sink).await.is_empty());
            let wake = runner.timer_wake().unwrap();
            assert!(wake <= Duration::from_secs(50), "past the due time");
            tick(&mut runner, &clock, wake - clock.monotonic()).await;
            wakes += 1;
        }
        assert!(wakes <= 20, "{wakes} refills");
        assert_eq!(runner.parts[&p].wheel.len(), all);
        for _ in 0..100_000 {
            if sink.0.lock().unwrap().len() >= all {
                break;
            }
            tokio::task::yield_now().await;
        }
        let ids: HashSet<String> = sink.timer_ids().into_iter().collect();
        assert_eq!((sink.all().len(), ids.len()), (all, all));
    }

    #[tokio::test]
    async fn undecodable_timer_row_stops_the_runner() {
        let clock = TestClock::default();
        let (mut runner, p, sink, mut disk) =
            opened_alarms(&clock, Passivation::off(), HashMap::new()).await;
        serve_batch(&mut runner, vec![set(p, 0, 0, "t", 90_000)]).await;
        disk.write(vec![WriteOp::Put {
            key: format!("t/{:020}/a/t:{MARKER}", 70_000).into_bytes(),
            value: MARKER.as_bytes().to_vec(),
        }])
        .unwrap();
        clock.advance(HALF_MINUTE);
        // The refill is due: the poll below does not wait.
        assert_eq!(runner.timer_wake(), Some(HALF_MINUTE));
        let mut src = Queued(VecDeque::new());
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        let next = runner.poll(&mut src, &mut batches, &mut stop).await;
        let err = next.unwrap().unwrap_err();
        assert!(
            matches!(&err, RuntimeError::State { partition, .. } if *partition == p),
            "another error"
        );
        assert!(!format!("{err} {err:?}").contains(MARKER));
        assert!(disk.get(b"m/untrusted").unwrap().is_some());
        assert!(sent(&sink).await.is_empty());
    }

    // ---- Messages between agents -------------------------------------------

    /// An agent that sends what it is told to and records the notes, messages
    /// and replies it gets.
    struct Post;

    /// A command or message body of [`Post`].
    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    enum Mail {
        /// Sends each message, in order.
        Do(Vec<Letter>),
        /// Recorded; the reply to an ask with the same text.
        Note(String),
        /// Rejected.
        Refuse,
    }

    /// One message [`Post`] sends, a [`Mail::Note`] unless said otherwise.
    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    struct Letter {
        to_type: String,
        to_id: String,
        text: String,
        ask: bool,
    }

    impl Agent for Post {
        const TYPE: &'static str = "post";
        type State = Vec<String>;
        type Command = Mail;
        type Event = String;

        fn handle(
            _state: &Vec<String>,
            input: truso_core::Input<Mail>,
            ctx: &mut truso_core::Ctx,
        ) -> truso_core::Decision<String> {
            use truso_core::{Decision, Input, ReplyOutcome};
            let (mail, reply_to) = match input {
                Input::Command(mail) => (mail, None),
                Input::Message(message) => (message.body, message.reply_to),
                Input::Reply(reply) => {
                    return Decision::Accept(vec![match reply.outcome {
                        ReplyOutcome::Answered(value) => format!("answered {value}"),
                        ReplyOutcome::Rejected => "rejected".to_owned(),
                    }]);
                }
                _ => return Decision::Reject("unexpected".into()),
            };
            match mail {
                Mail::Do(letters) => {
                    for l in letters {
                        let body = Mail::Note(l.text);
                        if l.ask {
                            ctx.ask(&l.to_type, &l.to_id, &body, Duration::from_secs(60));
                        } else {
                            ctx.send(&l.to_type, &l.to_id, &body);
                        }
                    }
                    Decision::Accept(vec![])
                }
                Mail::Note(text) => {
                    if let Some(to) = &reply_to {
                        ctx.reply(to, &text);
                    }
                    Decision::Accept(vec![text])
                }
                Mail::Refuse => Decision::Reject("refused".into()),
            }
        }

        fn apply(state: &mut Vec<String>, event: &String) {
            state.push(event.clone());
        }
    }

    /// Partition count of the agent type `ledger`, not that of the runner's
    /// own type `t`.
    const LEDGER_PARTS: i32 = 7;

    /// Makes `runner` find the agent types `t` and `ledger`, in the storage
    /// returned.
    fn with_types<A: Agent>(runner: &mut Runner<A, FakeWriter>) -> Arc<TypesStorage> {
        let types = Arc::new(TypesStorage::new(&[("t", PARTS), ("ledger", LEDGER_PARTS)]));
        runner.config.targets = Arc::new(Targets::new(types.clone()));
        types
    }

    /// A [`Post`] runner of agent type `t`, encrypted if `encrypted`, owning
    /// the partition of agent `a`.
    async fn post_runner(
        writer: FakeWriter,
        encrypted: bool,
    ) -> (Runner<Post, FakeWriter>, i32, Arc<TypesStorage>) {
        let (mut runner, p) = runner_of::<Post>(writer, encrypted).await;
        let types = with_types(&mut runner);
        (runner, p, types)
    }

    fn letter(to_type: &str, to_id: &str, text: &str) -> Letter {
        Letter {
            to_type: to_type.into(),
            to_id: to_id.into(),
            text: text.into(),
            ask: false,
        }
    }

    fn asking(to_type: &str, to_id: &str, text: &str) -> Letter {
        Letter {
            ask: true,
            ..letter(to_type, to_id, text)
        }
    }

    /// `mail` as a command for agent `a` at `offset` of partition `p`.
    fn mail(p: i32, offset: i64, mail: &Mail) -> CommandRecord {
        command("a", p, offset, &serde_json::to_vec(mail).unwrap())
    }

    /// `mail` as a message to agent `a` from `from` (type and id), asking
    /// with `ask` if it is set.
    fn message(
        p: i32,
        offset: i64,
        from: (&str, &str),
        ask: Option<&str>,
        mail: &Mail,
    ) -> CommandRecord {
        let mut headers = vec![
            (headers::FROM_TYPE, from.0.as_bytes()),
            (headers::FROM_ID, from.1.as_bytes()),
        ];
        headers.extend(ask.map(|ask| (headers::ASK_ID, ask.as_bytes())));
        let body = serde_json::to_vec(mail).unwrap();
        let mut rec = with_headers(headers::KIND_AGENT_MESSAGE, &body, &headers);
        (rec.partition, rec.offset) = (p, offset);
        rec
    }

    /// Command `cmd` as its target's runner reads it at `offset`.
    fn delivered(cmd: &Appended, offset: i64) -> CommandRecord {
        let (_, partition, cmd) = cmd;
        let header = |name: &str| {
            let (_, value) = cmd.headers.iter().find(|(k, _)| k == name).unwrap();
            String::from_utf8(value.clone()).unwrap()
        };
        let mut rec = record(&header(headers::KIND), &header(headers::CODEC));
        rec.agent_id = cmd.agent_id.clone();
        rec.payload = cmd.payload.clone();
        rec.call_id = None;
        rec.headers = cmd.headers.clone();
        (rec.partition, rec.offset) = (*partition, offset);
        rec
    }

    /// The headers of a sent command, as text.
    fn header_text(cmd: &NewCommand) -> Vec<(&str, &str)> {
        cmd.headers
            .iter()
            .map(|(k, v)| (k.as_str(), std::str::from_utf8(v).unwrap()))
            .collect()
    }

    /// The reasons of the rejections in `log`, in append order.
    fn rejections(log: &WriterLog) -> Vec<String> {
        log.journal
            .iter()
            .filter(|env| env.kind() == truso_core::Kind::InputRejected)
            .map(|env| env.reason.clone().unwrap())
            .collect()
    }

    fn state_of(runner: &Runner<Post, FakeWriter>, p: i32) -> Vec<String> {
        runner.parts[&p].cells[&AgentId::from("a")].state.clone()
    }

    #[tokio::test]
    async fn message_is_appended_in_the_senders_transaction() {
        for encrypted in [false, true] {
            let writer = FakeWriter::new([]);
            let log = Arc::clone(&writer.log);
            let (mut runner, p, _) = post_runner(writer, encrypted).await;
            let send = Mail::Do(vec![
                letter("ledger", "l-1", MARKER),
                asking("ledger", "l-2", "q"),
            ]);
            runner
                .process("t.commands", vec![mail(p, 0, &send)])
                .await
                .unwrap();
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [1]);
            let (to1, to2) = (
                partition_for("l-1", LEDGER_PARTS),
                partition_for("l-2", LEDGER_PARTS),
            );
            let mut unit = vec![
                "journal a 1".to_owned(),
                "journal a 2".to_owned(),
                "journal a 3".to_owned(),
                "journal a 4".to_owned(),
                format!("command ledger {to1} l-1"),
                format!("command ledger {to2} l-2"),
            ];
            if encrypted {
                unit.insert(0, "put_key a".to_owned());
            }
            assert_eq!(log.units, [unit]);
            let [(_, _, first), (_, _, second)] = &log.commands[..] else {
                panic!("two commands: {:?}", log.commands);
            };
            // Plaintext, whatever the sender's type; its journal is sealed.
            assert_eq!(first.agent_id, "l-1");
            assert_eq!(
                first.payload,
                format!(r#"{{"Note":"{MARKER}"}}"#).into_bytes()
            );
            assert_eq!(
                log.journal.iter().any(|env| holds(&env.payload)),
                !encrypted
            );
            assert_eq!(
                header_text(first),
                [
                    ("truso-kind", "agent_message"),
                    ("truso-codec", "json"),
                    ("truso-from-type", "t"),
                    ("truso-from-id", "a"),
                ]
            );
            assert_eq!(second.payload, br#"{"Note":"q"}"#);
            assert_eq!(
                header_text(second),
                [
                    ("truso-kind", "agent_message"),
                    ("truso-codec", "json"),
                    ("truso-from-type", "t"),
                    ("truso-from-id", "a"),
                    ("truso-ask-id", "a:w1"),
                ]
            );
        }
    }

    #[tokio::test]
    async fn messages_keep_call_order_in_the_transaction() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, types) = post_runner(writer, false).await;
        let first = Mail::Do(vec![
            letter("ledger", "z", "1"),
            letter("t", "b", "2"),
            letter("ledger", "z", "3"),
        ]);
        let second = Mail::Do(vec![letter("ledger", "z", "4")]);
        runner
            .process("t.commands", vec![mail(p, 0, &first), mail(p, 1, &second)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [2], "one transaction");
        let texts: Vec<_> = log
            .commands
            .iter()
            .map(|(to, _, cmd)| (to.as_str(), String::from_utf8_lossy(&cmd.payload)))
            .collect();
        let expected = [("ledger", 1), ("t", 2), ("ledger", 3), ("ledger", 4)]
            .map(|(to, n)| (to, format!(r#"{{"Note":"{n}"}}"#).into()));
        assert_eq!(texts, expected);
        assert_eq!(types.lookups(), ["ledger", "t"], "each type once");
    }

    #[tokio::test]
    async fn unknown_target_rejects_the_input_and_the_next_command_is_processed() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, false).await;
        // One target that is not set up rejects the whole decision.
        let send = Mail::Do(vec![
            asking("ledger", "l-1", "x"),
            letter("nowhere", "n", "x"),
        ]);
        let batch = vec![
            mail(p, 0, &Mail::Note("before".into())),
            mail(p, 1, &send),
            mail(p, 2, &Mail::Note("after".into())),
        ];
        runner.process("t.commands", batch).await.unwrap();
        let cell = &runner.parts[&p].cells[&AgentId::from("a")];
        assert_eq!(cell.state, ["before", "after"]);
        assert!(cell.waits.is_empty(), "the ask was not made");
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [3]);
        assert_eq!(rejections(&log), ["unknown_target"]);
        assert!(log.commands.is_empty(), "{:?}", log.commands);
        let seqs: Vec<u64> = log.journal.iter().map(|env| env.seq).collect();
        assert_eq!(seqs, [1, 2, 3, 4, 5], "contiguous");
    }

    /// Sends from agent `id` of `runner`, in partition `p`, whose own name no
    /// receiver would accept: a message, an ask it rejects and an ask it
    /// answers are each rejected alone, and the next command is processed.
    async fn assert_cannot_send(
        mut runner: Runner<Post, FakeWriter>,
        p: i32,
        types: &TypesStorage,
        id: &str,
    ) {
        let asked =
            |offset, body: &Mail| message(p, offset, ("ledger", "l-1"), Some("l-1:w1"), body);
        let mut batch = vec![
            mail(p, 0, &Mail::Do(vec![letter("ledger", "l-1", "x")])),
            asked(1, &Mail::Refuse),
            asked(2, &Mail::Note("answer".into())),
            mail(p, 3, &Mail::Note("next".into())),
        ];
        for rec in &mut batch {
            rec.agent_id = id.into();
        }
        runner.process("t.commands", batch).await.unwrap();
        let part = &runner.parts[&p];
        assert_eq!(part.cells[&AgentId::from(id)].state, ["next"]);
        let log = part.writer.log.lock().unwrap();
        assert_eq!(log.committed, [4]);
        assert_eq!(rejections(&log), ["target_invalid"; 3]);
        assert_eq!(
            kinds_of(&log, id),
            [
                truso_core::Kind::InputRejected,
                truso_core::Kind::InputRejected,
                truso_core::Kind::InputRejected,
                truso_core::Kind::InputReceived,
                truso_core::Kind::Event,
            ]
        );
        assert!(log.commands.is_empty(), "{:?}", log.commands);
        assert!(log.dead.is_empty());
        assert!(types.lookups().is_empty(), "checked before any lookup");
    }

    #[tokio::test]
    async fn sender_with_an_invalid_id_cannot_send_and_the_input_is_rejected() {
        for bad in ["a\nb".to_owned(), "x".repeat(257)] {
            let (runner, p, types) = post_runner(FakeWriter::new([]), false).await;
            // The bad id, extended until it is placed in the open partition.
            let id = (0..)
                .map(|n| format!("{bad}{n}"))
                .find(|id| partition_for(id, PARTS) == p)
                .unwrap();
            assert_cannot_send(runner, p, &types, &id).await;
        }
    }

    #[tokio::test]
    async fn sender_with_an_invalid_type_name_cannot_send_and_the_input_is_rejected() {
        for bad in ["no spaces".to_owned(), "x".repeat(201)] {
            let (mut runner, p, types) = post_runner(FakeWriter::new([]), false).await;
            runner.config.name = bad;
            assert_cannot_send(runner, p, &types, "a").await;
        }
    }

    #[tokio::test]
    async fn oversize_message_rejects_the_input() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p) = small_records_runner::<Post>(writer).await;
        with_types(&mut runner);
        // The journal record of the largest message is over the fake's own
        // limit; storage takes it, within the headroom.
        runner.parts.get_mut(&p).unwrap().writer.max_payload = None;
        // 5 000 - 4 096 bytes hold the target `ledger` `l-1`, the sender `t`
        // `a` and the body, `{"Note":"..."}`.
        let most = 904 - "ledgerl-1ta".len() - r#"{"Note":""}"#.len();
        let of = |n: usize| Mail::Do(vec![letter("ledger", "l-1", &"x".repeat(n))]);
        runner
            .process("t.commands", vec![mail(p, 0, &of(most + 1))])
            .await
            .unwrap();
        assert_eq!(rejections(&log.lock().unwrap()), ["message_too_large"]);
        assert!(log.lock().unwrap().commands.is_empty());
        runner
            .process("t.commands", vec![mail(p, 1, &of(most))])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.commands.len(), 1);
        assert_eq!(rejections(&log).len(), 1);
        assert_eq!(log.committed, [1, 2]);
        assert!(log.dead.is_empty());
    }

    #[tokio::test]
    async fn rejected_ask_reply_is_appended_with_the_rejection() {
        // The agent rejects the ask, or accepts it with a message that
        // cannot be sent: the asker is told either way.
        for (body, reason) in [
            (Mail::Refuse, "agent"),
            (
                Mail::Do(vec![letter("nowhere", "n", "x")]),
                "unknown_target",
            ),
        ] {
            let writer = FakeWriter::new([]);
            let log = Arc::clone(&writer.log);
            let (mut runner, p, _) = post_runner(writer, false).await;
            let rec = message(p, 0, ("ledger", "l-1"), Some("l-1:w4"), &body);
            runner.process("t.commands", vec![rec]).await.unwrap();
            let log = log.lock().unwrap();
            assert_eq!(rejections(&log), [reason]);
            let to = partition_for("l-1", LEDGER_PARTS);
            assert_eq!(
                log.units,
                [[
                    "journal a 1".to_owned(),
                    "journal a 2".to_owned(),
                    format!("command ledger {to} l-1"),
                ]]
            );
            let (_, _, cmd) = &log.commands[0];
            assert!(cmd.payload.is_empty());
            assert_eq!(
                header_text(cmd),
                [
                    ("truso-kind", "agent_reply"),
                    ("truso-codec", "json"),
                    ("truso-from-type", "t"),
                    ("truso-from-id", "a"),
                    ("truso-ask-id", "l-1:w4"),
                    ("truso-reply-outcome", "rejected"),
                ]
            );
        }
    }

    #[tokio::test]
    async fn rejected_reply_to_an_unknown_asker_type_is_dropped_and_the_rejection_commits() {
        for body in [
            Mail::Refuse,
            Mail::Note("answer".into()),
            Mail::Do(vec![letter("nowhere", "n", "x")]),
        ] {
            let writer = FakeWriter::new([]);
            let log = Arc::clone(&writer.log);
            let (mut runner, p, _) = post_runner(writer, false).await;
            let batch = vec![
                message(p, 0, ("ghost", "g"), Some("g:w1"), &body),
                mail(p, 1, &Mail::Note("next".into())),
            ];
            runner.process("t.commands", batch).await.unwrap();
            assert_eq!(state_of(&runner, p), ["next"]);
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [2]);
            assert_eq!(rejections(&log), ["unknown_target"]);
            assert_eq!(
                kinds_of(&log, "a"),
                [
                    truso_core::Kind::InputRejected,
                    truso_core::Kind::InputReceived,
                    truso_core::Kind::Event,
                ]
            );
            assert!(log.commands.is_empty());
        }
    }

    #[tokio::test]
    async fn lookup_failure_commits_nothing() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, types) = post_runner(writer, false).await;
        types.fail(true);
        let batch = vec![
            mail(p, 0, &Mail::Note("n".into())),
            mail(p, 1, &Mail::Do(vec![letter("ledger", "l-1", "x")])),
        ];
        let err = runner
            .process("t.commands", batch.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(err, RuntimeError::Storage(StorageError::Fatal(_))),
            "{err:?}"
        );
        assert_eq!(log.lock().unwrap().begun, 0);
        assert!(runner.parts[&p].cells.len() == 0, "nothing changed");
        // Delivered again once storage is back.
        types.fail(false);
        runner.process("t.commands", batch).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [2]);
        assert_eq!(log.commands.len(), 1);
        assert!(rejections(&log).is_empty());
    }

    #[tokio::test]
    async fn aborted_transaction_sends_nothing() {
        let writer = FakeWriter::new([
            Err(StorageError::Abortable("again".into())),
            Ok(()),
            Err(StorageError::Fenced),
        ]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, false).await;
        let send = Mail::Do(vec![letter("ledger", "l-1", "x")]);
        // Aborted once, then committed: sent once.
        runner
            .process("t.commands", vec![mail(p, 0, &send)])
            .await
            .unwrap();
        assert_eq!(log.lock().unwrap().aborted, 1);
        assert_eq!(log.lock().unwrap().commands.len(), 1);
        // Fenced: not sent.
        runner
            .process("t.commands", vec![mail(p, 1, &send)])
            .await
            .unwrap();
        let log = log.lock().unwrap();
        assert_eq!((log.begun, &log.committed[..]), (3, &[1][..]));
        assert_eq!(log.commands.len(), 1);
    }

    #[test]
    fn incoming_maps_message_and_reply_headers() {
        let from = || truso_core::AgentRef {
            agent_type: "ledger".into(),
            id: "l-1".into(),
        };
        let sender = [
            (headers::FROM_TYPE, &b"ledger"[..]),
            (headers::FROM_ID, b"l-1"),
        ];
        let mut rec = with_headers(headers::KIND_AGENT_MESSAGE, b"{}", &sender);
        rec.codec = "text".into();
        let i = incoming("t", &rec, false);
        assert_eq!(
            i.kind,
            IncomingKind::Message {
                from: from(),
                ask: None
            }
        );
        assert_eq!(i.payload, b"{}");
        assert_eq!(
            i.codec, "json",
            "a message is JSON whatever the codec header"
        );

        // The last header wins, as for the other headers.
        let mut all = vec![(headers::ASK_ID, &b"old"[..]), (headers::ASK_ID, b"l-1:w2")];
        all.extend(sender);
        let rec = with_headers(headers::KIND_AGENT_MESSAGE, b"{}", &all);
        assert_eq!(
            incoming("t", &rec, false).kind,
            IncomingKind::Message {
                from: from(),
                ask: Some(WaitId("l-1:w2".into())),
            }
        );

        for (outcome, rejected) in [
            (headers::OUTCOME_ANSWERED, false),
            (headers::OUTCOME_REJECTED, true),
        ] {
            let mut all = vec![
                (headers::ASK_ID, &b"a:w1"[..]),
                (headers::REPLY_OUTCOME, outcome.as_bytes()),
            ];
            all.extend(sender);
            let i = incoming(
                "t",
                &with_headers(headers::KIND_AGENT_REPLY, b"7", &all),
                false,
            );
            assert_eq!(
                i.kind,
                IncomingKind::Reply {
                    from: from(),
                    ask: WaitId("a:w1".into()),
                    rejected,
                }
            );
            assert_eq!(i.codec, "json");
            assert_eq!(i.payload, b"7");
        }
    }

    #[test]
    fn message_with_a_bad_sender_header_is_an_unknown_kind() {
        let long = "x".repeat(601);
        let longest = "x".repeat(600);
        let bad_type: &[&[u8]] = &[b"", b"no spaces", b"\xff", &long.as_bytes()[..201]];
        let bad_id: &[&[u8]] = &[b"", b"a\nb", b"\xff", &long.as_bytes()[..257]];
        let bad_ask: &[&[u8]] = &[b"", b"w\0", b"\xff", long.as_bytes()];
        let bad_outcome: &[&[u8]] = &[b"", b"Answered", b"\xff"];
        let good = [
            (headers::FROM_TYPE, &b"ledger"[..]),
            (headers::FROM_ID, b"l-1"),
            (headers::ASK_ID, longest.as_bytes()),
            (headers::REPLY_OUTCOME, b"answered"),
        ];
        let kinds = [headers::KIND_AGENT_MESSAGE, headers::KIND_AGENT_REPLY];
        for kind in kinds {
            let rec = with_headers(kind, b"{}", &good);
            let mapped = incoming("t", &rec, false).kind;
            assert!(!matches!(mapped, IncomingKind::Unknown(_)), "{mapped:?}");
            for (at, values) in [bad_type, bad_id, bad_ask, bad_outcome].iter().enumerate() {
                // A message carries no outcome: one is ignored.
                if at == 3 && kind == headers::KIND_AGENT_MESSAGE {
                    continue;
                }
                for value in *values {
                    let mut headers = good;
                    headers[at].1 = value;
                    let rec = with_headers(kind, b"{}", &headers);
                    assert_eq!(
                        incoming("t", &rec, false).kind,
                        IncomingKind::Unknown(kind.into()),
                        "{kind} {headers:?}"
                    );
                }
                // Missing; only a message may do without an ask.
                if at == 2 && kind == headers::KIND_AGENT_MESSAGE {
                    continue;
                }
                let mut headers = good.to_vec();
                headers.remove(at);
                let rec = with_headers(kind, b"{}", &headers);
                assert_eq!(
                    incoming("t", &rec, false).kind,
                    IncomingKind::Unknown(kind.into()),
                    "{kind} {headers:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn message_to_self_is_delivered_once() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, false).await;
        let send = Mail::Do(vec![letter("t", "a", "hi")]);
        runner
            .process("t.commands", vec![mail(p, 0, &send)])
            .await
            .unwrap();
        assert!(state_of(&runner, p).is_empty(), "not handled in the step");
        let sent = log.lock().unwrap().commands.clone();
        assert_eq!(sent.len(), 1);
        assert_eq!((sent[0].0.as_str(), sent[0].1), ("t", p));
        runner
            .process("t.commands", vec![delivered(&sent[0], 1)])
            .await
            .unwrap();
        assert_eq!(state_of(&runner, p), ["hi"]);
        let log = log.lock().unwrap();
        assert_eq!(log.commands.len(), 1, "nothing more was sent");
        assert_eq!(log.committed, [1, 2]);
    }

    #[tokio::test]
    async fn message_to_an_erased_agent_is_dead_lettered_without_payload() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, true).await;
        let batch = vec![mail(p, 0, &Mail::Note("n".into())), erase("a", p, 1)];
        runner.process("t.commands", batch).await.unwrap();
        let body = Mail::Note(MARKER.into());
        let rec = message(p, 2, ("ledger", "l-1"), Some("l-1:w1"), &body);
        runner.process("t.commands", vec![rec]).await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.dead_records.len(), 1);
        assert_erased_dead(&log.dead_records[0]);
        assert_eq!(
            log.units.last().unwrap()[..],
            ["dead 2", "erase_commands a"]
        );
        assert!(log.commands.is_empty(), "no reply is sent");
    }

    #[tokio::test]
    async fn duplicate_command_id_is_committed_and_not_handled() {
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, false).await;
        for offset in 0..2 {
            let mut rec = mail(p, offset, &Mail::Do(vec![letter("ledger", "l-1", "x")]));
            rec.command_id = Some("cmd-1".into());
            runner.process("t.commands", vec![rec]).await.unwrap();
        }
        let log = log.lock().unwrap();
        assert_eq!(log.committed, [1, 2]);
        assert_eq!(rejections(&log), ["duplicate_command"]);
        assert_eq!(log.commands.len(), 1, "sent once");
        assert!(log.dead.is_empty());
    }

    #[tokio::test]
    async fn no_message_body_or_command_id_in_logs() {
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let writer = FakeWriter::new([]);
        let log = Arc::clone(&writer.log);
        let (mut runner, p, _) = post_runner(writer, false).await;
        let id = format!("id-{MARKER}");
        let note = || Mail::Note(MARKER.into());
        // A send and an ask, then the same command again.
        let send = Mail::Do(vec![
            letter("ledger", "target-9", MARKER),
            asking("ledger", "target-9", MARKER),
        ]);
        for offset in 0..2 {
            let mut rec = mail(p, offset, &send);
            rec.command_id = Some(id.clone());
            runner.process("t.commands", vec![rec]).await.unwrap();
        }
        let reply = with_headers(
            headers::KIND_AGENT_REPLY,
            format!("\"{MARKER}\"").as_bytes(),
            &[
                (headers::FROM_TYPE, b"ledger"),
                (headers::FROM_ID, b"target-9"),
                (headers::ASK_ID, b"a:w1"),
                (headers::REPLY_OUTCOME, b"answered"),
            ],
        );
        let rest = vec![
            CommandRecord {
                partition: p,
                offset: 2,
                ..reply
            },
            // An ask that is answered, and messages that cannot be sent.
            message(p, 3, ("ledger", "target-9"), Some("x:w1"), &note()),
            message(p, 4, ("ghost", "g"), Some("g:w1"), &note()),
            mail(p, 5, &Mail::Do(vec![letter("nowhere", "n", MARKER)])),
        ];
        runner.process("t.commands", rest).await.unwrap();
        assert_eq!(state_of(&runner, p).len(), 2, "the reply and the ask");
        let log = log.lock().unwrap();
        assert_eq!(
            rejections(&log),
            ["duplicate_command", "unknown_target", "unknown_target"]
        );
        assert_eq!(log.commands.len(), 3);
        let all = lines.all();
        let sent: Vec<&String> = all
            .iter()
            .filter(|line| line.contains("message sent"))
            .collect();
        assert_eq!(sent.len(), 3, "{all:#?}");
        for (line, seq) in sent.iter().zip([2, 3]) {
            assert!(line.starts_with("DEBUG"), "{line}");
            assert!(line.contains("agent=a target_type=ledger"), "{line}");
            assert!(line.contains(&format!("seq={seq}")), "{line}");
        }
        for line in &all {
            assert!(!line.contains(MARKER), "{line}");
            assert!(!line.contains("target-9"), "{line}");
        }
    }

    // ---- Passivation -------------------------------------------------------

    /// Evicts every agent no unit is using.
    const EAGER: Passivation = Passivation {
        idle_after: Some(Duration::ZERO),
        ..Passivation::off()
    };

    /// At most `max` resident agents, and no other limit.
    fn at_most(max: usize) -> Passivation {
        Passivation {
            max_resident: Some(max),
            ..Passivation::off()
        }
    }

    /// A counter runner on a [`TestClock`] owning the partition of agent `a`
    /// with `writer` and `disk`, a store that is not in memory, opened as a
    /// takeover opens it, that passivates by `policy`.
    async fn passivating_on(
        policy: Passivation,
        writer: FakeWriter,
        disk: Box<dyn StateStore>,
    ) -> (Runner<Counter, FakeWriter>, i32, TestClock) {
        let clock = TestClock::default();
        let mut config = test_config(
            Arc::new(clock.clone()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        config.passivation = policy;
        let (runner, p) = runner_with(config, writer, disk);
        let restored = runner.parts[&p]
            .store
            .run(|s| s.restore(0, 0, &HashSet::new()))
            .await
            .unwrap();
        assert!(restored.wiped.is_none() && !restored.has_cells);
        assert_eq!(runner.parts[&p].cells.policy(), policy);
        (runner, p, clock)
    }

    async fn passivating_runner(
        policy: Passivation,
    ) -> (Runner<Counter, FakeWriter>, i32, TestClock) {
        let disk = Box::new(SharedStore::default());
        passivating_on(policy, FakeWriter::new([]), disk).await
    }

    /// Makes partition `p` of `runner` passivate by `policy` from now on,
    /// whatever its store, which must hold its resident cells.
    fn set_policy<A: Agent>(runner: &mut Runner<A, FakeWriter>, p: i32, policy: Passivation) {
        runner.config.passivation = policy;
        let now = runner.config.clock.monotonic();
        let part = runner.parts.get_mut(&p).unwrap();
        let cells = std::mem::replace(&mut part.cells, Resident::new(policy)).into_cells();
        for (agent_id, cell) in cells {
            let bytes = crate::store::encode_cell(&cell).unwrap().len();
            part.cells.loaded(agent_id, cell, bytes, now);
        }
    }

    /// Evicts every agent of partition `p`, whose policy is [`EAGER`].
    fn evict_all<A: Agent>(runner: &mut Runner<A, FakeWriter>, p: i32) {
        runner.passivate(p, &HashSet::new());
        assert_eq!(runner.parts[&p].cells.len(), 0);
    }

    fn is_resident<A: Agent>(runner: &Runner<A, FakeWriter>, p: i32, agent: &str) -> bool {
        runner.parts[&p].cells.contains(&AgentId::from(agent))
    }

    fn log_of<A: Agent>(runner: &Runner<A, FakeWriter>, p: i32) -> Arc<Mutex<WriterLog>> {
        Arc::clone(&runner.parts[&p].writer.log)
    }

    async fn run_batch<A: Agent>(runner: &mut Runner<A, FakeWriter>, batch: Vec<CommandRecord>) {
        runner.process("t.commands", batch).await.unwrap();
    }

    /// The cell the store of partition `p` holds for `agent`, and its size.
    async fn stored_cell<A: Agent>(
        runner: &Runner<A, FakeWriter>,
        p: i32,
        agent: &str,
    ) -> Option<(AgentCell<A>, usize)> {
        let agent_id = AgentId::from(agent);
        runner.parts[&p]
            .store
            .run(move |s| s.read_cell::<A>(&agent_id))
            .await
            .unwrap()
    }

    /// The counter value the store of partition `p` holds for `agent`.
    async fn stored_value(
        runner: &Runner<Counter, FakeWriter>,
        p: i32,
        agent: &str,
    ) -> Option<i64> {
        let stored = stored_cell(runner, p, agent).await;
        stored.map(|(cell, _)| cell.state.value)
    }

    /// Asserts that the store of partition `p` holds each resident cell as
    /// it is in memory, and that its size is counted as its row's length.
    async fn assert_resident_matches_store<A: Agent>(runner: &Runner<A, FakeWriter>, p: i32)
    where
        A::State: PartialEq,
    {
        let part = &runner.parts[&p];
        let mut total = 0;
        for (agent_id, cell, bytes) in part.cells.entries() {
            let stored = stored_cell(runner, p, agent_id.as_str()).await;
            let (stored, len) = stored.unwrap_or_else(|| panic!("{agent_id} is not stored"));
            assert!(stored == *cell, "{agent_id} differs from its stored cell");
            assert_eq!(bytes, len as u64, "size of {agent_id}");
            total += bytes;
        }
        assert_eq!(part.cells.bytes(), total);
    }

    /// The metrics recorded since the last call, by name and labels
    /// (`name{key=value,...}`, sorted). Taking them resets them.
    fn metrics_taken(
        snapshotter: &metrics_util::debugging::Snapshotter,
    ) -> HashMap<String, metrics_util::debugging::DebugValue> {
        let taken = snapshotter.snapshot().into_vec().into_iter();
        taken
            .map(|(key, _, _, value)| {
                let key = key.key();
                let mut labels: Vec<String> = key
                    .labels()
                    .map(|l| format!("{}={}", l.key(), l.value()))
                    .collect();
                labels.sort();
                (format!("{}{{{}}}", key.name(), labels.join(",")), value)
            })
            .collect()
    }

    fn count_in(taken: &HashMap<String, metrics_util::debugging::DebugValue>, metric: &str) -> u64 {
        match taken.get(metric) {
            None => 0,
            Some(metrics_util::debugging::DebugValue::Counter(n)) => *n,
            Some(other) => panic!("{metric} is not a counter: {other:?}"),
        }
    }

    const THRASH_TOTAL: &str = "truso_passivation_thrash_total{agent_type=t}";
    const THRASH_WARNING: &str = "the limit is too small for the workload";

    /// The offset after the last command of partition `p` committed.
    fn next_command(log: &Mutex<WriterLog>) -> i64 {
        log.lock().unwrap().committed.last().copied().unwrap_or(0)
    }

    #[tokio::test]
    async fn evicted_agent_is_activated_not_stepped_as_new() {
        let (mut runner, p, _) = passivating_runner(at_most(1)).await;
        let b = agents_in(p, 2).pop().unwrap();
        run_batch(&mut runner, vec![add_to("a", p, 0, 1)]).await;
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        assert!(!is_resident(&runner, p, "a"));
        run_batch(&mut runner, vec![add_to("a", p, 2, 1)]).await;

        assert_eq!(value(&runner, p), Some(2));
        assert_eq!(stored_value(&runner, p, "a").await, Some(2));
        let log = log_of(&runner, p);
        let seqs: Vec<u64> = (log.lock().unwrap().journal.iter())
            .filter(|env| env.agent_id == "a")
            .map(|env| env.seq)
            .collect();
        let expected: Vec<u64> = (seqs[0]..).take(seqs.len()).collect();
        assert_eq!(seqs, expected, "the second step continues the first");
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn every_agent_of_a_batch_is_activated() {
        let (mut runner, p, _) = passivating_runner(at_most(1)).await;
        let b = agents_in(p, 2).pop().unwrap();
        run_batch(&mut runner, vec![add_to("a", p, 0, 1)]).await;
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        assert!(!is_resident(&runner, p, "a"));
        run_batch(&mut runner, vec![add_to(&b, p, 2, 1), add_to("a", p, 3, 1)]).await;

        assert_eq!(log_of(&runner, p).lock().unwrap().committed, [1, 2, 4]);
        assert_eq!(stored_value(&runner, p, "a").await, Some(2));
        assert_eq!(stored_value(&runner, p, &b).await, Some(2));
        assert_eq!(runner.parts[&p].cells.len(), 1);
        assert_resident_matches_store(&runner, p).await;
    }

    /// What a step was given may not depend on whether its agent was
    /// resident: `script`, run once with every agent resident and once with
    /// each evicted between its inputs, journals the same records.
    fn assert_same_journal(resident: &Mutex<WriterLog>, evicted: &Mutex<WriterLog>) {
        let (resident, evicted) = (resident.lock().unwrap(), evicted.lock().unwrap());
        assert!(!resident.records.is_empty());
        assert_eq!(resident.records, evicted.records);
        assert_eq!(resident.units, evicted.units);
        assert!(rejections(&evicted).is_empty() && evicted.dead.is_empty());
    }

    #[tokio::test]
    async fn timer_firing_activates_an_evicted_agent() {
        let mut logs = Vec::new();
        for policy in [Passivation::off(), EAGER] {
            let clock = TestClock::default();
            let (mut runner, p, sink) = alarm_runner(&clock, FakeWriter::new([]));
            set_policy(&mut runner, p, policy);
            run_batch(&mut runner, vec![set(p, 0, 0, "remind", 10)]).await;
            runner.passivate(p, &HashSet::new());
            assert_eq!(is_resident(&runner, p, "a"), policy != EAGER);
            clock.advance(Duration::from_millis(10));
            runner.fire_due();
            assert_eq!(sent(&sink).await, [timer_fired(p, "remind", "10")]);
            let mut rec = with_headers(
                headers::KIND_TIMER_FIRED,
                b"",
                &[(headers::TIMER_ID, b"remind"), (headers::DUE, b"10")],
            );
            (rec.partition, rec.offset) = (p, 1);
            run_batch(&mut runner, vec![rec]).await;
            let cell = &runner.parts[&p].cells[&AgentId::from("a")];
            assert_eq!(cell.state, ["fired"]);
            assert!(cell.timers.is_empty());
            assert_eq!(runner.timer_wake(), None, "the firing was consumed");
            assert_resident_matches_store(&runner, p).await;
            logs.push(log_of(&runner, p));
        }
        assert_same_journal(&logs[0], &logs[1]);
    }

    #[tokio::test]
    async fn timer_cancelled_after_an_eviction_leaves_no_row_in_the_store() {
        let config = test_config(
            Arc::new(TestClock::default()),
            ToolRegistry::default(),
            AllowList::Only(Default::default()),
        );
        let disk = SharedStore::default();
        let store = Box::new(disk.clone());
        let (mut runner, p) = runner_with::<Alarm>(config, FakeWriter::new([]), store);
        set_policy(&mut runner, p, EAGER);
        run_batch(&mut runner, vec![set(p, 0, 0, "remind", 5_000)]).await;
        assert_eq!(disk.scan_prefix(b"t/").unwrap().len(), 1);
        evict_all(&mut runner, p);
        let cancel = AlarmCmd::Cancel {
            id: "remind".into(),
        };
        run_batch(&mut runner, vec![alarm(p, 1, 1, &cancel)]).await;
        assert_eq!(disk.scan_prefix(b"t/").unwrap().len(), 0);
        assert_eq!(runner.timer_wake(), None);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn call_result_activates_an_evicted_agent() {
        let output = truso_core::LlmOutput {
            message: truso_core::Message {
                role: truso_core::Role::Assistant,
                content: vec![truso_core::Block::Text {
                    text: "echo".into(),
                }],
            },
            stop: truso_core::StopReason::EndTurn,
            usage: truso_core::Usage::default(),
            model: "fake".into(),
            latency_ms: 3,
        };
        let output = serde_json::to_vec(&output).unwrap();
        let mut logs = Vec::new();
        for policy in [Passivation::off(), EAGER] {
            let (mut runner, p) = runner_of::<echo_llm::EchoLlm>(FakeWriter::new([]), false).await;
            set_policy(&mut runner, p, policy);
            let call_id = ask(&mut runner, p).await;
            runner.passivate(p, &HashSet::new());
            assert_eq!(is_resident(&runner, p, "a"), policy != EAGER);
            let mut rec = command("a", p, 1, &output);
            rec.kind = headers::KIND_LLM_RESULT.into();
            rec.call_id = Some(call_id);
            run_batch(&mut runner, vec![rec]).await;
            let cell = &runner.parts[&p].cells[&AgentId::from("a")];
            assert_eq!(cell.state.answers, ["echo"]);
            assert!(cell.pending_calls.is_empty());
            assert_resident_matches_store(&runner, p).await;
            logs.push(log_of(&runner, p));
        }
        assert_same_journal(&logs[0], &logs[1]);
    }

    #[tokio::test]
    async fn agent_reply_activates_an_evicted_asker() {
        let mut logs = Vec::new();
        for policy in [Passivation::off(), EAGER] {
            let (mut runner, p, _) = post_runner(FakeWriter::new([]), false).await;
            set_policy(&mut runner, p, policy);
            let question = Mail::Do(vec![asking("ledger", "l-1", "q")]);
            run_batch(&mut runner, vec![mail(p, 0, &question)]).await;
            assert_eq!(
                runner.parts[&p].cells[&AgentId::from("a")].waits.len(),
                1,
                "a waits for the reply"
            );
            runner.passivate(p, &HashSet::new());
            assert_eq!(is_resident(&runner, p, "a"), policy != EAGER);
            let mut reply = with_headers(
                headers::KIND_AGENT_REPLY,
                b"\"yes\"",
                &[
                    (headers::FROM_TYPE, b"ledger"),
                    (headers::FROM_ID, b"l-1"),
                    (headers::ASK_ID, b"a:w1"),
                    (headers::REPLY_OUTCOME, b"answered"),
                ],
            );
            (reply.partition, reply.offset) = (p, 1);
            run_batch(&mut runner, vec![reply]).await;
            assert_eq!(state_of(&runner, p), ["answered \"yes\""]);
            assert!(runner.parts[&p].cells[&AgentId::from("a")].waits.is_empty());
            assert_resident_matches_store(&runner, p).await;
            logs.push(log_of(&runner, p));
        }
        assert_same_journal(&logs[0], &logs[1]);
    }

    #[tokio::test]
    async fn command_for_an_evicted_erased_agent_is_dead_lettered() {
        let (mut runner, p, log) = erased_runner().await;
        set_policy(&mut runner, p, EAGER);
        evict_all(&mut runner, p);
        let of_a = kinds_of(&log.lock().unwrap(), "a").len();
        let b = agents_in(p, 2).pop().unwrap();
        // With another agent's command, so the batch is not a lone dead letter.
        run_batch(&mut runner, vec![marked("a", p, 2, 1), add_to(&b, p, 3, 1)]).await;
        evict_all(&mut runner, p);
        // A record the source refused, keyed by the agent.
        let dead = marked("a", p, 4, 1).into_dead(DeadReason::BadHeader);
        runner.dead_letter("t.commands", dead).await.unwrap();
        assert_eq!(runner.parts[&p].cells.len(), 0, "evicted after the commit");

        {
            let log = log.lock().unwrap();
            assert_eq!(log.dead_records.len(), 2);
            for dead in &log.dead_records {
                assert_erased_dead(dead);
            }
            assert_eq!(kinds_of(&log, "a").len(), of_a, "journaled for a");
            assert!(log.keys_put.iter().filter(|(id, _)| id == "a").count() == 1);
        }
        assert!(stored_cell(&runner, p, "a").await.unwrap().0.erased);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn command_for_an_evicted_quarantined_agent_is_dead_lettered() {
        let (mut runner, p, log) = quarantined_runner(true).await;
        set_policy(&mut runner, p, EAGER);
        evict_all(&mut runner, p);
        let journaled = log.lock().unwrap().journal.len();
        run_batch(&mut runner, vec![marked("a", p, 1, 1)]).await;
        {
            let log = log.lock().unwrap();
            assert_eq!(log.dead, [(1, DeadReason::KeyMissing, true)]);
            assert_key_missing_dead(&log.dead_records[0]);
            assert_eq!(log.journal.len(), journaled, "journaled for a");
            assert_eq!(log.keys_put.len(), 1, "a key created");
        }
        assert_eq!(stored_value(&runner, p, "a").await, Some(5));
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn evicted_straggler_is_activated_and_snapshotted() {
        let (mut runner, p, _) = passivating_runner(at_most(1)).await;
        let (a, b) = (AgentId::from("a"), agents_in(p, 2).pop().unwrap());
        run_batch(&mut runner, vec![add_to("a", p, 0, 7)]).await;
        let was_dirty = runner.parts[&p].tracker.dirty(&a).unwrap();
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        assert!(!is_resident(&runner, p, "a"));
        assert_eq!(runner.parts[&p].tracker.dirty(&a), Some(was_dirty));
        // From now on a, two units behind the head, is a straggler.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 2,
        });
        for offset in 2..5 {
            run_batch(&mut runner, vec![add_to(&b, p, offset, 1)]).await;
        }
        let log = log_of(&runner, p);
        let record = {
            let log = log.lock().unwrap();
            let of_a: Vec<_> = log.snapshots.iter().filter(|(s, _)| s == "a").collect();
            assert_eq!(of_a.len(), 1, "one snapshot of a");
            assert!(log.watermarks.iter().any(|w| *w > was_dirty.offset));
            of_a[0].1.clone()
        };
        let snapshotted = open_cell::<Counter>(&a, &record, None).await;
        assert_eq!(snapshotted.state.value, 7);
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn stragglers_in_extra_units_end_within_the_limit() {
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let (mut runner, p, _) = passivating_runner(at_most(10)).await;
        let stragglers = seed_stragglers(&mut runner, p, 600);
        // In the store only, as after their evictions.
        let part = runner.parts.get_mut(&p).unwrap();
        let cells = std::mem::replace(&mut part.cells, Resident::new(at_most(10))).into_cells();
        part.store
            .run(move |s| s.seed(&cells, &HashSet::new(), None))
            .await
            .unwrap();
        run_batch(&mut runner, vec![add_one(p, 40)]).await;

        let log = log_of(&runner, p);
        let snapshots = {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [40, 40, 41], "three units");
            log.snapshots.clone()
        };
        let names: Vec<&str> = snapshots.iter().map(|(agent, _)| agent.as_str()).collect();
        let expected: Vec<&str> = stragglers.iter().map(AgentId::as_str).collect();
        assert_eq!(names, expected);
        for (i, (_, record)) in snapshots.iter().enumerate() {
            let cell = open_cell::<Counter>(&stragglers[i], record, None).await;
            assert_eq!(cell.state.value, i as i64, "snapshotted as stored");
        }
        // The limit holds between the units too: each finds at most 10
        // resident agents besides its own.
        let resident: Vec<usize> = (lines.all().iter())
            .filter(|line| line.contains("agents activated"))
            .map(|line| line.split("resident=").nth(1).unwrap().parse().unwrap())
            .collect();
        assert_eq!(resident, [256, 10 + 88, 10 + 256]);
        let part = &runner.parts[&p];
        assert!(stragglers.iter().all(|s| part.tracker.dirty(s).is_none()));
        assert!(part.cells.len() <= 10, "{}", part.cells.len());
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn failed_store_write_leaves_the_resident_set_equal_to_the_store() {
        let failing = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let disk = Box::new(Flaky {
            store: SharedStore::default(),
            failing: Arc::clone(&failing),
        });
        let (mut runner, p, _) = passivating_on(at_most(1), FakeWriter::new([]), disk).await;
        let b = agents_in(p, 2).pop().unwrap();
        run_batch(&mut runner, vec![add_to("a", p, 0, 1)]).await;
        failing.store(true, std::sync::atomic::Ordering::SeqCst);
        let batch = vec![add_to(&b, p, 1, 1), add_to("a", p, 2, 1)];
        let err = runner.process("t.commands", batch).await.unwrap_err();
        assert!(matches!(err, RuntimeError::State { .. }), "{err:?}");
        assert_eq!(next_command(&log_of(&runner, p)), 3, "it committed");
        assert!(is_resident(&runner, p, "a"));
        assert_eq!(runner.parts[&p].cells.len(), 1);
        assert_eq!(value(&runner, p), Some(1), "as the store holds it");
        assert_resident_matches_store(&runner, p).await;
    }

    /// Polls `runner` with nothing queued for a while; `None` if it still
    /// waits.
    async fn poll_briefly(runner: &mut Runner<Counter, FakeWriter>) -> Option<Next> {
        let mut src = Queued(VecDeque::new());
        let mut batches = Batches::new(BatchOptions::default());
        let (_tx, mut stop) = watch::channel(false);
        let polled = runner.poll(&mut src, &mut batches, &mut stop);
        match tokio::time::timeout(Duration::from_millis(50), polled).await {
            Ok(next) => Some(next.unwrap().unwrap()),
            Err(_) => None,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn idle_agent_is_evicted_at_its_deadline() {
        let (mut runner, p, clock) = passivating_runner(Passivation::default()).await;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        clock.advance(Duration::from_secs(4 * 60 + 59));
        assert_eq!(poll_briefly(&mut runner).await, None);
        assert!(is_resident(&runner, p, "a"));
        clock.advance(Duration::from_secs(1));
        assert_eq!(poll_briefly(&mut runner).await, Some(Next::Wake));
        assert!(!is_resident(&runner, p, "a"));
        assert_eq!(poll_briefly(&mut runner).await, None, "nothing to wake for");
        run_batch(&mut runner, vec![add_one(p, 1)]).await;
        assert_eq!(value(&runner, p), Some(2));
        assert_resident_matches_store(&runner, p).await;
    }

    /// A pass keeps the agents of its unit, also those idle by then: their
    /// deadline is past, and the wake it causes must evict them, or the
    /// runner would wake forever.
    #[tokio::test(start_paused = true)]
    async fn agent_kept_past_its_deadline_does_not_spin_the_runner() {
        let (mut runner, p, _) = passivating_runner(EAGER).await;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        assert!(is_resident(&runner, p, "a"), "kept by its own unit");
        assert_eq!(poll_briefly(&mut runner).await, Some(Next::Wake));
        assert!(!is_resident(&runner, p, "a"));
        assert_eq!(poll_briefly(&mut runner).await, None);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn just_committed_agent_stays_unless_the_limit_needs_it() {
        let (mut runner, p, _) = passivating_runner(at_most(1)).await;
        let agents = agents_in(p, 3);
        let batch = |offset: i64, names: &[&String]| -> Vec<CommandRecord> {
            (offset..)
                .zip(names)
                .map(|(offset, agent)| add_to(agent, p, offset, 1))
                .collect()
        };
        run_batch(&mut runner, batch(0, &[&agents[1]])).await;
        // The agent of the unit stays, the one before it goes.
        run_batch(&mut runner, batch(1, &[&agents[0]])).await;
        assert!(is_resident(&runner, p, &agents[0]));
        assert!(!is_resident(&runner, p, &agents[1]));
        // Two agents in one unit: the limit takes one of them.
        run_batch(&mut runner, batch(2, &[&agents[1], &agents[2]])).await;
        assert!(!is_resident(&runner, p, &agents[0]));
        assert_eq!(runner.parts[&p].cells.len(), 1);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn limit_below_the_batch_size_still_processes_the_batch() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let (mut runner, p, clock) = passivating_runner(at_most(1)).await;
        let log = log_of(&runner, p);
        let agents = agents_in(p, 64);
        let warnings = || {
            let lines = lines.all();
            warned(&lines, THRASH_WARNING)
                .into_iter()
                .cloned()
                .collect::<Vec<String>>()
        };
        let batch = |n: i64| -> Vec<CommandRecord> {
            (n * 64..)
                .zip(&agents)
                .map(|(offset, agent)| add_to(agent, p, offset, 1))
                .collect()
        };
        run_batch(&mut runner, batch(0)).await;
        {
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [64], "one transaction");
            let inputs = log
                .journal
                .iter()
                .filter(|env| env.kind() == truso_core::Kind::InputReceived);
            assert_eq!(inputs.count(), 64);
        }
        assert_eq!(runner.parts[&p].cells.len(), 1);
        assert_eq!(count_in(&metrics_taken(&snapshotter), THRASH_TOTAL), 0);

        run_batch(&mut runner, batch(1)).await;
        for agent in &agents {
            assert_eq!(stored_value(&runner, p, agent).await, Some(2), "{agent}");
        }
        assert_eq!(runner.parts[&p].cells.len(), 1);
        assert_eq!(count_in(&metrics_taken(&snapshotter), THRASH_TOTAL), 63);
        let warned = warnings();
        assert_eq!(warned.len(), 1, "{warned:?}");
        for field in [
            "node_id=node-1",
            "agent_type=t",
            &format!("partition={p}"),
            "limit=max_resident",
        ] {
            assert!(warned[0].contains(field), "{field}: {}", warned[0]);
        }

        run_batch(&mut runner, batch(2)).await;
        assert_eq!(count_in(&metrics_taken(&snapshotter), THRASH_TOTAL), 63);
        assert_eq!(warnings().len(), 1, "at most one a minute");

        // Evicted a minute before: read back, but no thrash.
        clock.advance(Duration::from_secs(60));
        run_batch(&mut runner, batch(3)).await;
        assert_eq!(count_in(&metrics_taken(&snapshotter), THRASH_TOTAL), 0);
        assert_eq!(warnings().len(), 1);
        // And at once again: the minute is over, so this one warns.
        run_batch(&mut runner, batch(4)).await;
        assert_eq!(count_in(&metrics_taken(&snapshotter), THRASH_TOTAL), 63);
        assert_eq!(warnings().len(), 2);
        for agent in &agents {
            assert_eq!(stored_value(&runner, p, agent).await, Some(5), "{agent}");
        }
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn cell_larger_than_its_byte_share_still_works() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let policy = Passivation {
            max_bytes: Some(10),
            ..Passivation::off()
        };
        let (mut runner, p, _) = passivating_runner(policy).await;
        for offset in 0..4 {
            run_batch(&mut runner, vec![add_one(p, offset)]).await;
            assert_eq!(runner.parts[&p].cells.len(), 0, "over the share");
        }
        assert_eq!(stored_value(&runner, p, "a").await, Some(4));
        let taken = metrics_taken(&snapshotter);
        let by_bytes = "truso_passivated_total{agent_type=t,reason=bytes}";
        assert_eq!(count_in(&taken, by_bytes), 4);
        assert_eq!(count_in(&taken, THRASH_TOTAL), 3);
        let lines = lines.all();
        let warned = warned(&lines, THRASH_WARNING);
        assert_eq!(warned.len(), 1, "{lines:?}");
        assert!(warned[0].contains("limit=max_bytes"), "{}", warned[0]);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn byte_limit_is_split_over_the_owned_partitions() {
        let (mut probe, p, _) = passivating_runner(Passivation::off()).await;
        run_batch(&mut probe, vec![add_one(p, 0)]).await;
        let one = probe.parts[&p].cells.bytes();

        let max = 8 * one;
        let policy = Passivation {
            max_bytes: Some(max),
            ..Passivation::off()
        };
        let (mut runner, p, _) = passivating_runner(policy).await;
        let q = (p + 1) % PARTS;
        let of_q: Vec<String> = agents_in(q, 11).split_off(1);
        let batch = |p: i32, offset: i64, agents: &[String]| -> Vec<CommandRecord> {
            (offset..)
                .zip(agents)
                .map(|(offset, agent)| add_to(agent, p, offset, 1))
                .collect()
        };
        let of_p = agents_in(p, 10);
        run_batch(&mut runner, batch(p, 0, &of_p)).await;
        assert_eq!(runner.parts[&p].cells.bytes(), max, "the only partition");

        let (mut other, _, _) = passivating_runner(policy).await;
        let state = other.parts.remove(&p).unwrap();
        runner.parts.insert(q, state);
        run_batch(&mut runner, batch(q, 0, &of_q)).await;
        run_batch(&mut runner, batch(p, 10, &of_p)).await;
        for partition in [p, q] {
            let bytes = runner.parts[&partition].cells.bytes();
            assert_eq!(bytes, max / 2, "partition {partition}");
            assert_resident_matches_store(&runner, partition).await;
        }
    }

    /// The state of partition `p` of `runner` with `store` and nothing in
    /// it, as an open makes it.
    fn opened(
        runner: &Runner<Counter, FakeWriter>,
        p: i32,
        store: Box<dyn StateStore>,
    ) -> PartitionState<Counter, FakeWriter> {
        let store = PartitionStore::new(store, "t", p, Counter::SCHEMA_VERSION);
        let store = BlockingStore::new(store);
        let recovered = Recovered::nothing(cache_policy(&store, &runner.config));
        let (writer, keys) = (FakeWriter::new([]), AgentKeys::new());
        PartitionState::from_recovered(writer, store, keys, recovered, &runner.config, p).0
    }

    #[tokio::test]
    async fn in_memory_store_never_evicts_and_says_so_once() {
        const INACTIVE: &str = "passivation is inactive: the state store keeps its data in memory";
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let inactive = || {
            let lines = lines.all();
            lines
                .into_iter()
                .filter(|line| line.contains(INACTIVE))
                .collect::<Vec<String>>()
        };
        let (mut runner, p) = fake_runner(FakeWriter::new([])).await;
        // Nothing to say when no passivation was asked for.
        let state = opened(&runner, p, Box::new(MemoryStore::default()));
        runner.hold(p, state, Vec::new(), Duration::ZERO);
        // Nor for a store on disk.
        runner.config.passivation = at_most(1);
        let state = opened(&runner, p, Box::new(SharedStore::default()));
        assert_eq!(state.cells.policy(), at_most(1));
        runner.hold(p, state, Vec::new(), Duration::ZERO);
        assert_eq!(inactive(), Vec::<String>::new());

        for partition in [p, (p + 1) % PARTS] {
            let state = opened(&runner, partition, Box::new(MemoryStore::default()));
            assert_eq!(state.cells.policy(), Passivation::off());
            runner.hold(partition, state, Vec::new(), Duration::ZERO);
        }
        let agents = agents_in(p, 3);
        for (offset, agent) in (0..).zip(&agents) {
            run_batch(&mut runner, vec![add_to(agent, p, offset, 1)]).await;
        }
        assert_eq!(runner.parts[&p].cells.len(), 3);
        let inactive = inactive();
        assert_eq!(inactive.len(), 1, "{inactive:?}");
        assert!(inactive[0].starts_with("INFO"), "{}", inactive[0]);
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn restart_on_a_trusted_store_makes_only_the_needed_agents_resident() {
        use metrics_util::debugging::DebugValue;
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (mut runner, p, _) = passivating_runner(at_most(5)).await;
        // Ten agents in the store: one with a call pending, and one the
        // journal has a unit of that the store missed.
        let agents = agents_in(p, 10);
        let (asked, stepped) = (AgentId::from(agents[3].as_str()), AgentId::from("a"));
        let mut cells: HashMap<AgentId, AgentCell<Counter>> = (agents.iter())
            .map(|agent| (AgentId::from(agent.as_str()), AgentCell::default()))
            .collect();
        let request = truso_core::LlmRequest::prompt("m", "p", 8);
        let call = truso_core::CallId::derive(&asked, 2);
        let asking = cells.get_mut(&asked).unwrap();
        asking
            .pending_calls
            .insert(call, truso_core::PendingCall::Llm(request));
        runner.parts[&p]
            .store
            .run(move |s| {
                s.seed(&cells, &HashSet::new(), None)?;
                s.seeded(Some(0))
            })
            .await
            .unwrap();
        let mut other = passivating_runner(Passivation::off()).await.0;
        run_batch(&mut other, vec![add_one(p, 0)]).await;
        let journal = committed(&other, p);

        assert_eq!(takeover(&mut runner, p, &journal).await, 1);
        let part = &runner.parts[&p];
        assert_eq!(part.cells.len(), 2);
        assert!(part.cells.contains(&asked) && part.cells.contains(&stepped));
        assert_eq!(part.cells[&stepped].state.value, 1);
        assert_eq!(part.cells.policy(), at_most(5));
        assert_resident_matches_store(&runner, p).await;
        let taken = metrics_taken(&snapshotter);
        for (name, value) in [
            ("truso_resident_agents{agent_type=t}", 2.0),
            (
                "truso_resident_bytes{agent_type=t}",
                part.cells.bytes() as f64,
            ),
        ] {
            assert_eq!(taken[name], DebugValue::Gauge(value.into()), "{name}");
        }
    }

    #[tokio::test]
    async fn opened_partition_takes_its_byte_share_from_those_held() {
        let (mut probe, p, _) = passivating_runner(Passivation::off()).await;
        run_batch(&mut probe, vec![add_one(p, 0)]).await;
        let one = probe.parts[&p].cells.bytes();
        let max = 8 * one;
        let policy = Passivation {
            max_bytes: Some(max),
            ..Passivation::off()
        };
        let full = async || {
            let (mut runner, p, _) = passivating_runner(policy).await;
            let batch = (0..).zip(agents_in(p, 10));
            let batch = batch.map(|(offset, agent)| add_to(&agent, p, offset, 1));
            run_batch(&mut runner, batch.collect()).await;
            assert_eq!(runner.parts[&p].cells.bytes(), max, "the only partition");
            runner
        };
        let (mut runner, mut other) = (full().await, full().await);
        let q = (p + 1) % PARTS;
        let state = other.parts.remove(&p).unwrap();
        let fenced = Err(RuntimeError::Storage(StorageError::Fenced));
        let at = Duration::ZERO;
        let opened = [
            (q, (Ok((state, Vec::new())), at)),
            ((p + 2) % PARTS, (fenced, at)),
        ];
        // Without a batch of either: the share is halved at the open.
        assert_eq!(runner.hold_opened(opened).await.unwrap(), [q]);
        for partition in [p, q] {
            let bytes = runner.parts[&partition].cells.bytes();
            assert_eq!(bytes, max / 2, "partition {partition}");
            assert_resident_matches_store(&runner, partition).await;
        }
    }

    #[tokio::test]
    async fn stopped_runner_counts_no_resident_agent() {
        use metrics_util::debugging::DebugValue;
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (mut runner, p, _) = passivating_runner(Passivation::off()).await;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        assert_eq!(runner.parts[&p].cells.len(), 1);
        runner.drop_partitions();
        // Taken once: taking a gauge resets it.
        let taken = metrics_taken(&snapshotter);
        for name in [
            "truso_resident_agents{agent_type=t}",
            "truso_resident_bytes{agent_type=t}",
        ] {
            assert_eq!(taken[name], DebugValue::Gauge(0.0.into()), "{name}");
        }
    }

    #[tokio::test]
    async fn metrics_follow_the_resident_set() {
        use metrics_util::debugging::DebugValue;
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let (mut runner, p, _) = passivating_runner(at_most(1)).await;
        let b = agents_in(p, 2).pop().unwrap();
        // Two new agents, the first evicted for the second; then the first
        // is read back and the second evicted.
        for (offset, agent) in [(0, "a"), (1, b.as_str()), (2, "a")] {
            run_batch(&mut runner, vec![add_to(agent, p, offset, 1)]).await;
        }
        let gauges = |len: usize, bytes: u64| {
            [
                ("truso_resident_agents{agent_type=t}", len as f64),
                ("truso_resident_bytes{agent_type=t}", bytes as f64),
            ]
        };
        let taken = metrics_taken(&snapshotter);
        let bytes = runner.parts[&p].cells.bytes();
        assert!(bytes > 0);
        for (name, value) in gauges(1, bytes) {
            assert_eq!(taken[name], DebugValue::Gauge(value.into()), "{name}");
        }
        let by_count = "truso_passivated_total{agent_type=t,reason=count}";
        assert_eq!(count_in(&taken, by_count), 2);
        assert_eq!(count_in(&taken, "truso_activated_total{agent_type=t}"), 1);
        let DebugValue::Histogram(took) = &taken["truso_activation_seconds{agent_type=t}"] else {
            panic!("not a histogram");
        };
        assert_eq!(took.len(), 1, "only the activation that read a cell");
        assert!(
            !taken
                .keys()
                .any(|name| name.contains("reason=idle") || name.contains("reason=bytes")),
            "{:?}",
            taken.keys()
        );
        let lines = lines.all();
        let passivated: Vec<&String> = (lines.iter())
            .filter(|l| l.contains("agents passivated"))
            .collect();
        assert_eq!(passivated.len(), 2, "one per pass that evicted");
        let expected = format!(
            "node_id=node-1 agent_type=t partition={p} idle=0 count=1 bytes=0 resident=1 \
             resident_bytes={bytes}"
        );
        assert!(passivated[1].starts_with("DEBUG"), "{}", passivated[1]);
        assert!(passivated[1].contains(&expected), "{}", passivated[1]);
        let activated: Vec<&String> = (lines.iter())
            .filter(|l| l.contains("agents activated"))
            .collect();
        assert_eq!(activated.len(), 1, "one per activation that read a cell");
        let expected = format!("node_id=node-1 agent_type=t partition={p} activated=1 resident=2");
        assert!(activated[0].starts_with("DEBUG"), "{}", activated[0]);
        assert!(activated[0].contains(&expected), "{}", activated[0]);

        // A fence and a release leave nothing of the partition counted.
        let (mut other, _, _) = passivating_runner(at_most(1)).await;
        let q = (p + 1) % PARTS;
        runner.parts.insert(q, other.parts.remove(&p).unwrap());
        runner.mark_fenced(p).await;
        let taken = metrics_taken(&snapshotter);
        for (name, value) in gauges(0, 0) {
            assert_eq!(taken[name], DebugValue::Gauge(value.into()), "{name}");
        }
        run_batch(&mut runner, vec![add_to(&agents_in(q, 2)[1], q, 0, 1)]).await;
        let resident = runner.parts[&q].cells.bytes();
        let taken = metrics_taken(&snapshotter);
        for (name, value) in gauges(1, resident) {
            assert_eq!(taken[name], DebugValue::Gauge(value.into()), "{name}");
        }
        runner.release(q).await;
        let taken = metrics_taken(&snapshotter);
        for (name, value) in gauges(0, 0) {
            assert_eq!(taken[name], DebugValue::Gauge(value.into()), "{name}");
        }
    }

    #[tokio::test]
    async fn stored_cell_that_does_not_decode_stops_the_runner_before_the_transaction() {
        let mut disk = SharedStore::default();
        let writer = FakeWriter::new([]);
        let store = Box::new(disk.clone());
        let (mut runner, p, _) = passivating_on(EAGER, writer, store).await;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        evict_all(&mut runner, p);
        disk.write(vec![WriteOp::Put {
            key: b"c/a".to_vec(),
            value: format!("{{\"state\":\"{MARKER}\"}}").into_bytes(),
        }])
        .unwrap();
        let err = runner
            .process("t.commands", vec![add_one(p, 1)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::StoredCell { agent, partition, .. }
                if agent == "a" && *partition == p),
            "{err:?}"
        );
        assert!(!format!("{err} {err:?}").contains(MARKER));
        assert_eq!(log_of(&runner, p).lock().unwrap().begun, 1);
        assert!(disk.get(b"m/untrusted").unwrap().is_some());
        assert_resident_matches_store(&runner, p).await;
    }

    #[tokio::test]
    async fn agent_that_was_not_activated_is_never_a_new_one() {
        let (mut runner, p, _) = passivating_runner(EAGER).await;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        evict_all(&mut runner, p);
        let err = live(&runner.parts[&p], &AgentId::from("a")).err().unwrap();
        assert!(
            matches!(&err, RuntimeError::Runner(m)
                if m == "agent a was not activated before its step"),
            "{err:?}"
        );
        assert_resident_matches_store(&runner, p).await;
    }

    // ---- Snapshots of idle agents ------------------------------------------

    const IDLE: Duration = Duration::from_secs(5 * 60);

    /// The agents of partition `p` marked for a snapshot, in order.
    fn wanted(runner: &Runner<Counter, FakeWriter>, p: i32) -> Vec<&str> {
        let wanted = &runner.parts[&p].snapshot_wanted;
        wanted.iter().map(AgentId::as_str).collect()
    }

    /// A runner under the default passivation policy on `writer` and the
    /// disk returned, whose agent `a` took `Add 7` at offset 0 and is idle
    /// since: evicted by the next pass.
    async fn idle_runner(
        writer: FakeWriter,
    ) -> (Runner<Counter, FakeWriter>, i32, TestClock, SharedStore) {
        let disk = SharedStore::default();
        let store = Box::new(disk.clone());
        let (mut runner, p, clock) = passivating_on(Passivation::default(), writer, store).await;
        run_batch(&mut runner, vec![add_to("a", p, 0, 7)]).await;
        clock.advance(IDLE);
        (runner, p, clock, disk)
    }

    /// Makes `n` agents `s000`, `s001`... of partition `p` dirty and evicted
    /// as idle: agent `si` holds a stored cell of value `i`. Returns them in
    /// id order.
    async fn seed_wanted(
        runner: &mut Runner<Counter, FakeWriter>,
        p: i32,
        n: usize,
    ) -> Vec<AgentId> {
        let now = runner.config.clock.monotonic();
        let part = runner.parts.get_mut(&p).unwrap();
        let (mut cells, mut dirty) = (HashMap::new(), HashMap::new());
        for i in 0..n {
            let agent_id = AgentId::from(format!("s{i:03}").as_str());
            let cell = AgentCell::<Counter> {
                state: counter::State { value: i as i64 },
                next_seq: 3,
                ..AgentCell::default()
            };
            let bytes = crate::store::encode_cell(&cell).unwrap().len();
            part.cells
                .loaded(agent_id.clone(), cell.clone(), bytes, now);
            let (offset, count) = (i as i64, 1);
            dirty.insert(agent_id.clone(), Dirty { offset, count });
            cells.insert(agent_id, cell);
        }
        let mut agents: Vec<AgentId> = cells.keys().cloned().collect();
        agents.sort();
        part.store
            .run(move |s| {
                s.seed(&cells, &HashSet::new(), None)?;
                s.seeded(None)
            })
            .await
            .unwrap();
        part.tracker = Tracker::new(dirty, n as i64, None);
        part.writer.log.lock().unwrap().next_journal_offset = n as i64;
        agents
    }

    #[tokio::test(start_paused = true)]
    async fn idle_evicted_dirty_agent_is_snapshotted_in_the_next_batch_without_activation() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _recorder = metrics::set_default_local_recorder(&recorder);
        let disk = SharedStore::default();
        let store = Box::new(disk.clone());
        let policy = Passivation::default();
        let (mut runner, p, clock) = passivating_on(policy, FakeWriter::new([]), store).await;
        let (a, b) = (AgentId::from("a"), agents_in(p, 2).pop().unwrap());
        for offset in 0..3 {
            run_batch(&mut runner, vec![add_one(p, offset)]).await;
        }
        clock.advance(IDLE);
        assert_eq!(poll_briefly(&mut runner).await, Some(Next::Wake));
        assert!(!is_resident(&runner, p, "a"));
        assert_eq!(wanted(&runner, p), ["a"]);
        assert!(disk.get(b"d/a").unwrap().is_some());

        run_batch(&mut runner, vec![add_to(&b, p, 3, 1)]).await;
        let record = {
            let log = log_of(&runner, p);
            let log = log.lock().unwrap();
            assert_eq!(snapshotted(log.units.last().unwrap()), ["a"]);
            assert_eq!(log.snapshots.len(), 1);
            log.snapshots[0].1.clone()
        };
        let (stored, _) = stored_cell(&runner, p, "a").await.unwrap();
        assert_eq!(stored.state.value, 3);
        assert_eq!(open_cell::<Counter>(&a, &record, None).await, stored);
        assert!(!is_resident(&runner, p, "a"));
        let taken = metrics_taken(&snapshotter);
        assert_eq!(count_in(&taken, "truso_activated_total{agent_type=t}"), 0);
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
        assert!(wanted(&runner, p).is_empty());
        assert_eq!(disk.get(b"d/a").unwrap(), None);
        assert_resident_matches_store(&runner, p).await;
        // The agent goes on from its stored cell.
        run_batch(&mut runner, vec![add_one(p, 4)]).await;
        assert_eq!(value(&runner, p), Some(4));
    }

    #[tokio::test(start_paused = true)]
    async fn eviction_alone_begins_no_transaction() {
        let (mut runner, p, _, _) = idle_runner(FakeWriter::new([])).await;
        assert_eq!(poll_briefly(&mut runner).await, Some(Next::Wake));
        assert_eq!(poll_briefly(&mut runner).await, None);
        assert_eq!(wanted(&runner, p), ["a"]);
        assert_eq!(log_of(&runner, p).lock().unwrap().begun, 1);
    }

    #[tokio::test]
    async fn lone_dead_letter_writes_no_wanted_snapshot() {
        let (mut runner, p, _, _) = idle_runner(FakeWriter::new([])).await;
        runner.passivate(p, &HashSet::new());
        let other = (0..)
            .map(|i| format!("o{i}"))
            .find(|id| partition_for(id, PARTS) != p)
            .unwrap();
        run_batch(&mut runner, vec![add_to(&other, p, 1, 1)]).await;
        let log = log_of(&runner, p);
        assert_eq!(log.lock().unwrap().committed, [1, 2]);
        assert!(log.lock().unwrap().snapshots_put.is_empty());
        assert_eq!(wanted(&runner, p), ["a"]);
    }

    #[tokio::test]
    async fn activated_agent_is_unmarked() {
        let (mut runner, p, _, _) = idle_runner(FakeWriter::new([])).await;
        runner.passivate(p, &HashSet::new());
        assert_eq!(wanted(&runner, p), ["a"]);
        // A record the source refused, keyed by the agent: it is read back
        // by a unit that writes no snapshot.
        let dead = add_one(p, 1).into_dead(DeadReason::BadHeader);
        runner.dead_letter("t.commands", dead).await.unwrap();
        assert!(is_resident(&runner, p, "a"));
        assert!(wanted(&runner, p).is_empty());
        assert!(log_of(&runner, p).lock().unwrap().snapshots_put.is_empty());
    }

    #[tokio::test]
    async fn agent_evicted_under_a_limit_is_not_marked() {
        let max_bytes = Passivation {
            max_bytes: Some(10),
            ..Passivation::off()
        };
        for policy in [at_most(0), max_bytes] {
            let (mut runner, p, _) = passivating_runner(policy).await;
            run_batch(&mut runner, vec![add_one(p, 0)]).await;
            assert!(!is_resident(&runner, p, "a"));
            let a = AgentId::from("a");
            assert!(runner.parts[&p].tracker.dirty(&a).is_some());
            assert!(wanted(&runner, p).is_empty(), "{policy:?}");
        }
    }

    #[tokio::test]
    async fn clean_idle_agent_is_not_marked() {
        let (mut runner, p, _) = passivating_runner(EAGER).await;
        runner.config.snapshots = every(1);
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        let a = AgentId::from("a");
        assert_eq!(runner.parts[&p].tracker.dirty(&a), None);
        evict_all(&mut runner, p);
        assert!(wanted(&runner, p).is_empty());
    }

    #[tokio::test]
    async fn type_without_snapshots_marks_nothing() {
        let (mut runner, p, _) = passivating_runner(EAGER).await;
        runner.config.snapshots = None;
        run_batch(&mut runner, vec![add_one(p, 0)]).await;
        evict_all(&mut runner, p);
        let a = AgentId::from("a");
        assert!(runner.parts[&p].tracker.dirty(&a).is_some());
        assert!(wanted(&runner, p).is_empty());
    }

    #[tokio::test]
    async fn quarantined_idle_agent_is_not_marked() {
        let (mut runner, p, _) = quarantined_runner(true).await;
        set_policy(&mut runner, p, EAGER);
        evict_all(&mut runner, p);
        let a = AgentId::from("a");
        assert!(runner.parts[&p].tracker.dirty(&a).is_some());
        assert!(wanted(&runner, p).is_empty());
    }

    #[tokio::test]
    async fn agent_stepped_by_the_next_batch_is_snapshotted_at_most_once() {
        // 3 records of the first unit and 3 of the second: due at 6 only.
        for (at, snapshots) in [(6, 1), (100, 0)] {
            let (mut runner, p, _, _) = idle_runner(FakeWriter::new([])).await;
            runner.config.snapshots = every(at);
            runner.passivate(p, &HashSet::new());
            assert_eq!(wanted(&runner, p), ["a"]);
            run_batch(&mut runner, vec![add_one(p, 1)]).await;
            assert!(wanted(&runner, p).is_empty());
            let log = log_of(&runner, p);
            let put = log.lock().unwrap().snapshots_put.clone();
            assert_eq!(put.len(), snapshots, "every {at}");
            for (_, record) in put {
                let cell = open_cell::<Counter>(&AgentId::from("a"), &record, None).await;
                assert_eq!(cell.state.value, 8, "of the cell after the unit");
            }
        }
    }

    #[tokio::test]
    async fn at_most_256_forced_and_wanted_snapshots_per_transaction() {
        // 300 marked and no straggler; then the oldest 100 are stragglers.
        for forced in [0, 100] {
            let (mut runner, p, _) = passivating_runner(EAGER).await;
            let agents = seed_wanted(&mut runner, p, 300 + forced).await;
            runner.passivate(p, &HashSet::new());
            assert_eq!(wanted(&runner, p).len(), agents.len());
            // Dirty from offset i: those below 100 are over max_lag behind.
            let max_lag = if forced == 0 { 10_000 } else { 300 };
            runner.config.snapshots = Some(SnapshotPolicy {
                every: 100,
                max_lag,
            });
            let names: Vec<&str> = agents.iter().map(AgentId::as_str).collect();
            run_batch(&mut runner, vec![add_one(p, 0)]).await;
            let log = log_of(&runner, p);
            assert_eq!(snapshotted(&log.lock().unwrap().units[0]), names[..256]);
            assert_eq!(wanted(&runner, p), names[256..]);
            runner.config.snapshots = Some(SnapshotPolicy::default());
            run_batch(&mut runner, vec![add_one(p, 1)]).await;
            let log = log.lock().unwrap();
            assert_eq!(log.committed, [1, 2], "one unit per batch");
            assert_eq!(snapshotted(&log.units[1]), names[256..]);
            assert!(wanted(&runner, p).is_empty());
            for (i, (_, record)) in log.snapshots.iter().enumerate() {
                let cell = crate::store::decode_cell::<Counter>(&record.payload).unwrap();
                assert_eq!(cell.state.value, i as i64, "of its own agent");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_and_fenced_units_keep_the_marks() {
        let fatal = || Err(StorageError::Fatal("down".into()));
        let large = || Err(StorageError::RecordTooLarge);
        let a = AgentId::from("a");
        // A failed unit, and one refused with and without its snapshots,
        // whose command is then dead-lettered.
        for (script, dead) in [
            (vec![Ok(()), fatal()], false),
            (vec![Ok(()), large(), large()], true),
        ] {
            let (mut runner, p, _, disk) = idle_runner(FakeWriter::new(script)).await;
            let b = agents_in(p, 2).pop().unwrap();
            runner.passivate(p, &HashSet::new());
            let processed = runner
                .process("t.commands", vec![add_to(&b, p, 1, 1)])
                .await;
            assert_eq!(processed.is_ok(), dead);
            let log = log_of(&runner, p);
            assert!(!log.lock().unwrap().snapshots_put.is_empty(), "tried");
            assert!(log.lock().unwrap().snapshots.is_empty());
            assert_eq!(wanted(&runner, p), ["a"]);
            assert!(runner.parts[&p].tracker.dirty(&a).is_some());
            assert!(disk.get(b"d/a").unwrap().is_some());
            run_batch(&mut runner, vec![add_to(&b, p, 2, 1)]).await;
            assert_eq!(
                snapshotted(log.lock().unwrap().units.last().unwrap()),
                ["a"]
            );
            assert!(wanted(&runner, p).is_empty());
        }
        // A fence drops the partition, marks included: what must not have
        // changed is the store the next owner may open.
        let script = [Ok(()), Err(StorageError::Fenced)];
        let (mut runner, p, _, disk) = idle_runner(FakeWriter::new(script)).await;
        let b = agents_in(p, 2).pop().unwrap();
        runner.passivate(p, &HashSet::new());
        let log = log_of(&runner, p);
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        assert!(!runner.parts.contains_key(&p));
        assert_eq!(log.lock().unwrap().snapshots_put.len(), 1, "tried");
        assert!(disk.get(b"d/a").unwrap().is_some());
    }

    #[tokio::test]
    async fn idle_snapshot_lets_the_watermark_advance() {
        let (mut runner, p, _, _) = idle_runner(FakeWriter::new([])).await;
        // A quarter of max_lag is 1, and a is far from being a straggler.
        runner.config.snapshots = Some(SnapshotPolicy {
            every: 100,
            max_lag: 7,
        });
        let b = agents_in(p, 2).pop().unwrap();
        let head = runner.parts[&p].tracker.head();
        assert_eq!(runner.parts[&p].tracker.candidate(&HashSet::new()), 0);
        runner.passivate(p, &HashSet::new());
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        assert_eq!(log_of(&runner, p).lock().unwrap().watermarks, [head]);
        assert_eq!(stored(&runner, p).await.watermark, Some(head));
    }

    #[tokio::test]
    async fn wanted_snapshot_of_an_encrypted_agent_is_sealed() {
        let (mut runner, p) = encrypted_runner(FakeWriter::new([])).await;
        set_policy(&mut runner, p, EAGER);
        let (a, b) = (AgentId::from("a"), agents_in(p, 2).pop().unwrap());
        run_batch(&mut runner, vec![marked("a", p, 0, 7)]).await;
        evict_all(&mut runner, p);
        run_batch(&mut runner, vec![add_to(&b, p, 1, 1)]).await;
        let log = log_of(&runner, p);
        let (agent, record) = log.lock().unwrap().snapshots[0].clone();
        let key = &runner.parts[&p].keys["a"];
        assert_eq!(agent, "a");
        assert_eq!(record.key_id.as_deref(), Some(key.id()));
        assert!(record.encryption.is_some());
        let (stored, _) = stored_cell(&runner, p, "a").await.unwrap();
        assert_ne!(record.payload, crate::store::encode_cell(&stored).unwrap());
        assert_eq!(open_cell::<Counter>(&a, &record, Some(key)).await, stored);
    }

    #[tokio::test]
    async fn snapshot_that_does_not_fit_is_unmarked_and_the_agent_stays_dirty() {
        let a = AgentId::from("a");
        // Dropped before the unit begins, then refused by storage.
        let (small, p) = small_records_runner::<Big>(FakeWriter::new([])).await;
        let (refusing, _, _) = refusing_runner().await;
        for (mut runner, aborted) in [(small, 0), (refusing, 1)] {
            set_policy(&mut runner, p, EAGER);
            let b = agents_in(p, 2).pop().unwrap();
            run_batch(&mut runner, vec![grow_by(p, 0, 500), grow_by(p, 1, 500)]).await;
            evict_all(&mut runner, p);
            assert!(runner.parts[&p].snapshot_wanted.contains(&a));
            let dirty = runner.parts[&p].tracker.dirty(&a);
            for offset in [2, 3] {
                run_batch(&mut runner, vec![grow_of(&b, p, offset, 10)]).await;
            }
            let part = &runner.parts[&p];
            assert!(part.snapshot_wanted.is_empty());
            assert!(dirty.is_some());
            assert_eq!(part.tracker.dirty(&a), dirty);
            let log = part.writer.log.lock().unwrap();
            assert_eq!(log.committed, [2, 3, 4]);
            assert_eq!(log.aborted, aborted, "not tried again");
            assert!(log.snapshots.is_empty());
        }
    }

    #[tokio::test]
    async fn stored_bytes_that_do_not_decode_stop_the_runner_before_the_transaction() {
        let (mut runner, p, _, mut disk) = idle_runner(FakeWriter::new([])).await;
        runner.passivate(p, &HashSet::new());
        disk.write(vec![WriteOp::Put {
            key: b"c/a".to_vec(),
            value: format!("{{\"state\":\"{MARKER}\"}}").into_bytes(),
        }])
        .unwrap();
        let b = agents_in(p, 2).pop().unwrap();
        let err = runner
            .process("t.commands", vec![add_to(&b, p, 1, 1)])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, RuntimeError::Snapshot { agent, partition, .. }
                if agent == "a" && *partition == p),
            "another error"
        );
        assert!(!format!("{err} {err:?}").contains(MARKER));
        assert_eq!(log_of(&runner, p).lock().unwrap().begun, 1);
        let mark = disk.get(b"m/untrusted").unwrap().expect("a mark");
        assert!(!holds(&mark), "content in the mark");
    }

    /// A dirty agent without a stored cell would hold the watermark back
    /// for good: the runner stops, and the next open rebuilds the store.
    #[tokio::test]
    async fn dirty_agent_without_a_stored_cell_stops_the_runner() {
        // As a straggler of an extra unit, as one of the batch's unit, and
        // as an agent marked at its eviction.
        for (others, max_lag) in [(256, 0), (0, 0), (0, 10_000)] {
            let (mut runner, p, _) = passivating_runner(EAGER).await;
            let agents = seed_wanted(&mut runner, p, 1 + others).await;
            runner.config.snapshots = Some(SnapshotPolicy {
                every: 100,
                max_lag,
            });
            runner.passivate(p, &HashSet::new());
            let lost = agents[0].clone();
            let key = format!("c/{lost}").into_bytes();
            runner.parts[&p]
                .store
                .run(move |s| s.write(vec![WriteOp::Delete { key }]))
                .await
                .unwrap();
            let err = runner
                .process("t.commands", vec![add_one(p, 0)])
                .await
                .unwrap_err();
            assert!(
                matches!(&err, RuntimeError::Runner(m)
                    if m.contains(&format!("agent {lost} "))),
                "{err:?}"
            );
            assert_eq!(log_of(&runner, p).lock().unwrap().begun, 0);
            let restored = runner.parts[&p]
                .store
                .run(|s| s.restore(0, i64::MAX, &HashSet::new()))
                .await
                .unwrap();
            let wiped = restored.wiped.expect("the store is wiped");
            assert!(wiped.starts_with("marked untrusted: "), "{wiped}");
        }
    }

    #[tokio::test]
    async fn no_cell_content_in_passivation_logs() {
        const SECRET: &str = "SECRET-MARKER";
        let (lines, _guard) = crate::crypt::captured::Lines::capture();
        let (mut runner, p, _) = post_runner(FakeWriter::new([]), false).await;
        set_policy(&mut runner, p, at_most(1));
        let b = agents_in(p, 2).pop().unwrap();
        for (offset, agent) in [(0, "a"), (1, b.as_str()), (2, "a")] {
            let mut rec = mail(p, offset, &Mail::Note(SECRET.into()));
            rec.agent_id = agent.into();
            run_batch(&mut runner, vec![rec]).await;
        }
        assert_eq!(state_of(&runner, p), [SECRET, SECRET]);
        let all = lines.all();
        for logged in ["agents passivated", "agents activated", THRASH_WARNING] {
            assert!(all.iter().any(|l| l.contains(logged)), "{logged}");
        }
        for line in &all {
            assert!(!line.contains(SECRET), "{line}");
        }
        assert_resident_matches_store(&runner, p).await;
    }
}
