//! One group member: its Raft log, its `RawNode`, and (while leader) its
//! [`Leader`], or (while it follows a group whose followers apply,
//! `GroupTune::followers`) its own copy of the state (`leader::follow`).
//!
//! Every member, whatever its role, handles Raft's committed entries the
//! same way: configuration changes and `Trim` (keepers read only
//! the tag byte of other entries). The leader's state applies the log
//! separately, with its own cursor (see `leader.rs`).
//!
//! Persistence is asynchronous (`advance_append_async`): messages that must
//! follow persistence wait, keyed by Ready number, until the log reports the
//! write durable; then `on_persist_ready` runs.

use crate::admission::UNAPPLIED_BYTES_MAX;
use crate::env::{Env, Raw};
use crate::fds::Lane;
use crate::handover::OwnFiles;
use crate::admission::MemoryLevel;
use crate::clock::GroupTimes;
use crate::leader::{ask_for_leader, ask_if_member, Leader, APPLY_SLICE_BYTES};
use crate::{answer_reply, error_reply, NodeEngine};
use crate::leave::Past;
use crate::logging::raft_logger;
use crate::mirror::Mirror;
use crate::probes::Probes;
use crate::sink::{ClientRef, IoSink, Sink};
use crate::space::{DiskWait, Disks, SLOW_MS};
use crate::stats::{GroupStats, RamReport, Refusal};
use plinth_core::cmd::{Batch, EntryData, LogCmd};
use plinth_core::engine::{CoreAnswer, CoreError};
use plinth_core::feed::FeedMark;
use plinth_core::config::{EngineConfig, FollowerApply, Tune, Voters};
use plinth_core::control::{Admin, DiskSpace, GroupStatus, Members, Role, Uploaded};
use plinth_core::io::{Input, IoError};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::peer::{DurableMark, PeerMsg};
use crate::takeover::SnapEnd;
use crate::PeerFrame;
use plinth_core::request::{ClientRequest, CoreRequestRef};
use plinth_core::{DcId, FastMap, GroupId, LogIndex, LogTime, MapEpoch, Mono, NodeId, VShardId};
use plinth_log::{LogEvent, RaftLog, SnapshotMarker, VOTE_LOST};
use plinth_wire::{from_bytes, to_bytes, Wire};
use prost::Message as _;
use raft::eraftpb::{ConfChange, ConfChangeTransition, ConfChangeType, ConfChangeV2, ConfState, Entry, EntryType, HardState, Message as RaftMessage, MessageType};
use raft_proto::{new_conf_change_single, ConfChangeI};
use raft::{GetEntriesContext, RawNode, ReadOnlyOption, ReadState, SnapshotStatus, StateRole, Storage};
use crate::raft_id::{from_raft, members_of, to_raft, to_raft_all, valid_members};
use slog::{info, warn, Logger};
use std::collections::{BTreeMap, VecDeque};
use std::marker::PhantomData;

/// Most `ReadLog` disk reads in flight per group.
const READ_LOGS_MAX: usize = 1_024;
/// Bytes kept free in a `ReadLog` reply frame for its envelope.
const READ_LOG_SLACK: usize = 64 << 10;
/// Most Ready rounds handled per call; more continue on the next wake.
const READY_ROUNDS_MAX: usize = 16;
/// Committed entries handed out per Ready.
const COMMITTED_PER_READY: u64 = 16 << 20;
/// Raft append messages in flight per follower.
const INFLIGHT_MSGS: usize = 256;
/// A leadership transfer is refused to a member more entries behind than
/// this: raft drops proposals while it catches up (up to an election
/// timeout), so a balancer must not pick a lagging member.
const TRANSFER_LAG_MAX: u64 = 1_000;
/// A leader on a full or slow disk, or one that cannot load, asks another
/// voter to take over at most this often: raft drops proposals while a
/// hand-over runs, and one the voter does not take lasts an election timeout.
const HAND_OVER_EVERY_MS: u64 = 10_000;
/// A leader hands over once what the others committed has waited this long for
/// its own disk. Longer than `space::SLOW_MS`: by then the voters whose disks
/// are slow too have said so.
const SLOW_LEADER_MS: u64 = 2_000;

/// A follower copy dropped (lag, memory, a failure) is built again only
/// after a wait: this at first, doubled with each drop up to
/// `REBUILD_WAIT_MAX_MS`, so a node at peak load does not reload snapshots
/// over and over.
const REBUILD_WAIT_MIN_MS: u64 = 1_000;
const REBUILD_WAIT_MAX_MS: u64 = 60_000;
/// A spare copy given up as too far behind waits longer: the process had
/// no CPU for it, and a copy built while that lasts only falls behind
/// again. At first this many times `Tune::follower_give_up_ms` (a minute
/// by default), doubled with each give-up up to `GIVE_UP_WAIT_MAX` times
/// (ten minutes); and even then built only from spare time
/// (`Group::rebuild_gated`).
const GIVE_UP_WAIT_MIN: u64 = 2;
const GIVE_UP_WAIT_MAX: u64 = 20;
/// A follower copy fresh (no older than a read may wait) this long in a
/// row resets the rebuild wait.
const REBUILD_RESET_MS: u64 = 60_000;
/// A read replica that hears nothing from a leader for this long drops its
/// copy and builds none until one speaks again: it was removed while cut
/// off (a removed member never learns of it), or it lags too far anyway.
const REPLICA_SILENT_MS: u64 = 30_000;
/// A standby that hears nothing from a leader for this long asks for one
/// (`ask_for_leader`), and again after each further wait: longer than an
/// election and a WAN round trip.
const STANDBY_ASK_MS: u64 = 1_000;

/// A member that hears no leader for this long asks whether it still is a
/// member (`Group::ask_if_member`), and again after each further wait: a
/// group without a leader has one again long before.
pub(crate) const LEAVE_ASK_MS: u64 = 10_000;
/// The first wait of one that knows no members yet: the change that adds it
/// follows its join.
pub(crate) const JOIN_WAIT_MS: u64 = 60_000;

/// A time that does not come.
const NEVER: Mono = Mono(u64::MAX);

/// Interval of the Raft tick, derived from the heartbeat.
pub(crate) fn tick_ms(tune: &Tune) -> u64 {
    (tune.heartbeat_ms / 2).max(1)
}

/// Raft ticks per heartbeat.
fn heartbeat_tick(tune: &Tune) -> usize {
    usize::try_from((tune.heartbeat_ms / tick_ms(tune)).max(1)).unwrap_or(1)
}

/// Raft ticks per election timeout (more than a heartbeat, as raft needs).
fn election_tick(tune: &Tune) -> usize {
    usize::try_from(tune.election_ms / tick_ms(tune)).unwrap_or(usize::MAX).max(heartbeat_tick(tune) + 1)
}

/// Margin of the lease for timer and turn delays.
const LEASE_JITTER_MS: u64 = 10;

/// Length of a leader's read lease in ns, or `None` if leases are off
/// (`Tune::read_lease`) or the timeouts are too short for one. A follower
/// that heard the leader's heartbeat ignores non-transfer votes until
/// `election_tick` of its ticks passed (`Group::vote_fence_ticks`); its first
/// tick may come at once, so that is at least `(election_tick - 1) * tick_ms`.
/// A lease counted from before the heartbeat round was sent ends earlier: less
/// 0.2 % for the two clocks' drift, less a jitter margin, and at most half the
/// election timeout. No lease that would not outlast a heartbeat interval.
pub(crate) fn lease_ns(tune: &Tune) -> Option<u64> {
    let tick = tick_ms(tune);
    let election = election_tick(tune) as u64;
    let follower_ms = (election - 1).saturating_mul(tick);
    let lease_ms = (follower_ms.saturating_mul(998) / 1_000).saturating_sub(LEASE_JITTER_MS).min(election.saturating_mul(tick) / 2);
    let heartbeat_ms = (heartbeat_tick(tune) as u64).saturating_mul(tick);
    (tune.read_lease && lease_ms > heartbeat_ms).then(|| lease_ms.saturating_mul(1_000_000))
}

/// The tag byte of `EntryData::Trim` in an encoded entry (offset 1, after the
/// version byte). Computed from the codec so it can never drift.
fn trim_tag<C: Wire>() -> Option<u8> {
    let probe = EntryData::<C>::Trim { below: LogIndex(0), snapshot_index: LogIndex(0), snapshot_term: 0 };
    to_bytes(&probe).get(1).copied()
}

/// splitmix64, to derive per-group seeds from the node seed.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Raft configuration of one member.
pub(crate) fn raft_config(me: NodeId, group: GroupId, seed: u64, tune: &Tune, applied: u64) -> raft::Config {
    raft::Config {
        id: to_raft(group, me),
        election_tick: election_tick(tune),
        heartbeat_tick: heartbeat_tick(tune),
        applied,
        max_size_per_msg: tune.batch_close_bytes as u64,
        max_inflight_msgs: INFLIGHT_MSGS,
        // check_quorum makes followers ignore votes while they hear from a
        // leader: the leader lease (`lease_ns`) rests on it.
        check_quorum: true,
        pre_vote: true,
        // Every read the lease cannot serve confirms leadership by a round.
        read_only_option: ReadOnlyOption::Safe,
        max_uncommitted_size: UNAPPLIED_BYTES_MAX as u64,
        max_committed_size_per_ready: COMMITTED_PER_READY,
        // A commit advance rides on the next append or heartbeat instead of
        // its own empty MsgAppend (and response) to every follower: fewer
        // raft messages per entry when batches are small. Followers learn
        // the commit up to one heartbeat later: no write waits for that, and
        // a follower's read takes it from the leader's read index if its
        // entry is there (raft still broadcasts at once while a
        // configuration change is pending).
        skip_bcast_commit: true,
        // CONTRACT: vendor/raft-seeded-rng.md adds this field.
        election_seed: mix(seed ^ mix(group.0)),
        ..raft::Config::default()
    }
}

/// Whether the leader may hand leadership to `to` now (leader balancing):
/// a voter at most `TRANSFER_LAG_MAX` entries behind, and no other transfer
/// running. A transfer to the leader itself is a repeat of one already
/// done. (`recent_active` is not used: raft clears it at every quorum
/// check, so it would refuse healthy members at random.)
pub(crate) fn transfer_check(raw: &Raw, group: GroupId, to: NodeId) -> Result<(), String> {
    let prs = raw.raft.prs();
    let id = to_raft(group, to);
    let view = TransferView {
        leader: raw.raft.state == StateRole::Leader,
        me: raw.raft.id,
        voter: prs.conf().voters().contains(id),
        transferring: raw.raft.lead_transferee,
        last_index: raw.raft.raft_log.last_index(),
        matched: prs.get(id).map(|p| p.matched),
    };
    view.check(to, id)
}

/// What `transfer_check` looks at.
struct TransferView {
    leader: bool,
    me: u64,
    voter: bool,
    /// The member a running transfer goes to.
    transferring: Option<u64>,
    last_index: u64,
    /// The target's match index; `None` if it has no progress.
    matched: Option<u64>,
}

impl TransferView {
    /// `id`: `to`'s raft id.
    fn check(&self, to: NodeId, id: u64) -> Result<(), String> {
        if !self.leader {
            return Err("not leader".into());
        }
        if id == self.me {
            return Ok(());
        }
        let (true, Some(matched)) = (self.voter, self.matched) else {
            return Err(format!("node {} is not a voter of this group", to.0));
        };
        match self.transferring {
            // A repeat of the running transfer.
            Some(t) if t == id => return Ok(()),
            Some(_) => return Err("a leadership transfer is running; retry".into()),
            None => {}
        }
        let lag = self.last_index.saturating_sub(matched);
        if lag > TRANSFER_LAG_MAX {
            return Err(format!("node {} is {} entries behind; retry", to.0, lag));
        }
        Ok(())
    }
}

/// The standbys of the group, on the leader only: its learners in other DCs
/// than `home` (the leader's), each with the last entry it is known to hold,
/// lowest id first. Read replicas (learners in the leader's DC) are none.
pub(crate) fn standbys(raw: &Raw, group: GroupId, home: Option<DcId>) -> Vec<(NodeId, LogIndex)> {
    if raw.raft.state != StateRole::Leader {
        return Vec::new();
    }
    let prs = raw.raft.prs();
    let far = prs.conf().learners().iter().map(|id| (*id, from_raft(group, *id))).filter(|(_, node)| node.dc() != home);
    let mut all: Vec<(NodeId, LogIndex)> = far.filter_map(|(id, node)| Some((node, LogIndex(prs.get(id)?.matched)))).collect();
    all.sort_unstable();
    all
}

/// Lowest match index among the standbys.
fn learner_match(raw: &Raw, group: GroupId, home: Option<DcId>) -> Option<LogIndex> {
    standbys(raw, group, home).into_iter().map(|(_, matched)| matched).min()
}

/// True if `from` may ask the leader (in DC `home`) of `group` for a read
/// index: a voter or a read replica.
fn reads_here(prs: &raft::ProgressTracker, group: GroupId, home: Option<DcId>, from: NodeId) -> bool {
    let id = to_raft(group, from);
    prs.conf().voters().contains(id) || (from.dc() == home && prs.conf().learners().contains(&id))
}

/// Whether this member's log is behind what the engine held as it left the
/// group: it does not campaign, and gives its vote only to one that is not.
fn lacks(raw: &Raw, past: Past) -> bool {
    let log = &raw.raft.raft_log;
    (log.last_term(), log.last_index()) < past.last
}

/// Whether this member leads, or a leader spoke to it within the election
/// timeout. (A voter forgets its leader when it campaigns; a learner never
/// does.)
fn hears_leader(raw: &Raw) -> bool {
    let r = &raw.raft;
    r.state == StateRole::Leader || (r.leader_id != 0 && r.election_elapsed + 1 < r.election_timeout())
}

/// `group`'s log on an engine configured as `cfg`, not started yet.
pub(crate) fn new_log(group: GroupId, cfg: &EngineConfig) -> RaftLog {
    let mut log = RaftLog::new(group, &cfg.tune, cfg.sync_on_commit);
    log.set_boot(cfg.boot_id);
    if cfg.voters == Voters::ONE {
        log.set_only_copy();
    }
    log
}

/// The read replicas of `group`: its learners in the leader's DC `home`
/// (the planner places them on read-only engines), lowest id first.
pub(crate) fn replicas_of(prs: &raft::ProgressTracker, group: GroupId, home: Option<DcId>) -> Vec<NodeId> {
    let mut ids: Vec<NodeId> = prs.conf().learners().iter().map(|id| from_raft(group, *id)).filter(|n| n.dc() == home).collect();
    ids.sort_unstable();
    ids
}

/// True if no leader spoke to this member for `REPLICA_SILENT_MS` (raft
/// counts its election ticks since then, a learner's too).
fn silent(raw: &Raw, tune: &Tune) -> bool {
    raw.raft.election_elapsed as u64 >= REPLICA_SILENT_MS / tick_ms(tune)
}

/// How many times in a row a standby of a group of another DC waited
/// `STANDBY_ASK_MS` for word from a leader, at the tick such a wait ends;
/// `None` at any other tick, and for a member removed from the group.
fn standby_waits(raw: &Raw, tune: &Tune) -> Option<usize> {
    let quiet = raw.raft.election_elapsed;
    let wait = usize::try_from(STANDBY_ASK_MS / tick_ms(tune)).unwrap_or(usize::MAX).max(1);
    (quiet > 0 && quiet % wait == 0 && raw.raft.prs().get(raw.raft.id).is_some()).then_some(quiet / wait)
}

/// What to do once the log has recovered.
enum Start {
    /// An existing member restarting.
    Restart,
    /// `Admin::CreateGroup`: bootstrap with this configuration.
    /// `Admin::JoinGroup`: with none; the leader's snapshot brings one.
    Create(ConfState, Admin),
    /// `Admin::RestoreGroup`: start with this configuration from the
    /// snapshot that ends here (its state is the helper's base there).
    Restore(ConfState, SnapEnd, Admin),
}

enum Store {
    Recovering(RaftLog),
    Bootstrapping(RaftLog, Admin),
    Running(Box<Raw>),
    /// Transient while moving the log between states.
    Gone,
}

/// A Ready whose persisted messages wait for the log.
struct Waiting {
    msgs: Vec<RaftMessage>,
    /// True if something was handed to `RaftLog::persist` for it.
    real: bool,
    /// True if this Ready handed entries to `RaftLog::persist`.
    entries: bool,
    /// Snapshot index it carried, if any.
    snapshot: Option<u64>,
    /// It changed term or vote or carried a snapshot (`meta_change`).
    meta: bool,
}

/// A snapshot replaced the log and is not on disk yet. Raft still counts the
/// old log as the one applied, so an election now would read entries that
/// are gone.
fn snapshot_waits(waiting: &VecDeque<(u64, Waiting)>) -> bool {
    waiting.iter().any(|(_, w)| w.snapshot.is_some())
}

/// Entries or a snapshot are still unstable or waiting for `RaftLog::persist`
/// to complete. Campaigning now would panic in `Raft::become_leader` /
/// `RawNode::ready` for a singleton voter (`last_index != persisted` or
/// `record.last_entry` still pending).
fn persist_waits(raw: &Raw, waiting: &VecDeque<(u64, Waiting)>) -> bool {
    let log = &raw.raft.raft_log;
    log.persisted < log.last_index()
        || log.unstable_snapshot().is_some()
        || waiting.iter().any(|(_, w)| w.entries || w.snapshot.is_some())
}

/// One member of one group.
/// `E`: the engine whose requests the group serves.
pub(crate) struct Group<E: NodeEngine> {
    id: GroupId,
    me: NodeId,
    seed: u64,
    tune: Tune,
    log: Logger,
    store: Store,
    start: Option<Start>,
    /// The last entry the old group's last copy knew as committed
    /// (`TakeOver::committed`), until a restart.
    old_commit: LogIndex,
    /// A member whose log holds nothing at its restart: its create, join or
    /// restore crashed before its first write landed. It waits, raft not
    /// started, for that step again (`start_again`).
    awaits_start: bool,
    trim_tag: Option<u8>,
    /// Readies whose messages wait for their persist, by Ready number
    /// (raft numbers Readies in increasing order: oldest first).
    waiting: VecDeque<(u64, Waiting)>,
    /// Entries of `waiting` with `meta` set.
    meta_waiting: usize,
    /// Term and vote of the last hard state raft handed out.
    hard: (u64, u64),
    /// Highest index Raft handed out as committed (and locally persisted).
    raft_applied: u64,
    /// Configuration changes at or below this index are already in the
    /// recovered `ConfState`.
    conf_floor: u64,
    leader_id: u64,
    role: StateRole,
    leader: Option<Leader<E>>,
    /// The newest whole snapshot of the leaderships that ended here
    /// (`whole_snapshot`).
    led_whole: Option<LogIndex>,
    /// This member's own copy of the state while it follows a group whose
    /// followers apply (`leader::follow`); never at once with `leader`.
    follower: Option<Box<Leader<E>>>,
    /// The group's follower setting as the leader last sent it
    /// (`PeerMsg::Follow`), or as this member's state held it when it led.
    follow_mode: FollowerApply,
    /// No follower copy is built before this (after one was dropped), and
    /// the wait the next drop doubles.
    rebuild_at: Mono,
    rebuild_wait_ms: u64,
    /// A spare copy was given up: the next one is built only from spare
    /// time, when no other copy of the process is behind
    /// (`Node::idle`, `spare_rebuild`), never from a tick or a role change.
    rebuild_gated: bool,
    /// Since when the follower copy has been fresh without a break.
    fresh_since: Option<Mono>,
    /// When the follower copy was built.
    follower_since: Mono,
    /// In the node's queue of groups with spare-time work.
    pub(crate) spare_queued: bool,
    /// In the node's queue of groups whose copy waits for a rebuild.
    pub(crate) rebuild_queued: bool,
    /// Check the follower copy against the setting and this member's role
    /// at the next step (a configuration change applied).
    follower_wanted: bool,
    /// The snapshots the helper put on this node's disk.
    mirror: Mirror,
    /// Proposed configuration changes by log index (at most one pending
    /// in raft; ordered so a lost leadership answers them in index order).
    conf_waiters: BTreeMap<u64, Admin>,
    read_logs: FastMap<u64, (ClientRef, FeedMark)>,
    /// Read states that arrived inside a Ready, handled after `advance`.
    read_states: Vec<ReadState>,
    /// Soft-state change seen inside a Ready, handled after `advance`.
    soft: Option<(u64, StateRole)>,
    /// This member forgot: its log was cut at damage, or it joined empty and
    /// may have been a member before. It may have voted for a leader newer
    /// than the one that speaks to it, and what it answers would let the
    /// older one commit other entries than the newer one did, or serve old
    /// reads (sim seed 99707493). So it takes nothing from a leader before
    /// that one answered that it leads (`Leader::on_member_ask`). Then this
    /// member's term is the leader's, and raft's own rules hold again. The
    /// `ctx` of the question (`PeerMsg::MemberAsk`), and the raft id of a
    /// leader that spoke since the last tick, which asks it.
    unsure: Option<(u64, Option<u64>)>,
    /// What this engine knew of the group as it left it: earlier, or now
    /// that it is `leaving`.
    past: Past,
    /// The last question of each engine that asked this member as it led:
    /// (engine, `ctx`, this member's term as it came).
    member_asks: Vec<(NodeId, u64, u64)>,
    /// The open question to the leader whether this member still is one, and
    /// when the next is asked (`ask_if_member`).
    leave_ask: Option<u64>,
    leave_ask_at: Mono,
    /// A leader said that this engine is no member (`PeerMsg::NotMember`):
    /// it takes no part any more, and the node removes its files.
    leaving: bool,
    /// The log's events of one completion (reused).
    log_events: Vec<LogEvent>,
    /// Counters since the last `take_stats`.
    stats: GroupStats,
    /// Raft ticks left during which vote and pre-vote requests that are not
    /// part of a leadership transfer are dropped: this member's promise to
    /// the leader whose heartbeat it answered, which may count its lease
    /// from that answer. raft makes the same promise, but forgets it when a
    /// message of a later term (a late refusal, say) clears its leader. Set
    /// at every heartbeat, and at a restart, which forgets when the last
    /// one came.
    vote_fence_ticks: usize,
    answered: Answered,
    probes: Probes,
    /// When a leader that should not lead (its disk is full or slow, or it
    /// cannot load) may next try to hand over (`HAND_OVER_EVERY_MS`).
    next_hand_over: Mono,
    /// How long the log here has waited for this engine's disk.
    disk_wait: DiskWait,
    /// What it can load without the stores, for a leader that cannot.
    own_files: OwnFiles,
    /// Periodic-sync mode: a member
    /// restarted after a power loss may have lost writes it acknowledged,
    /// so its votes are weak (`raft.lost_tail`) until it caught up with a
    /// leader, or until this time once another member that lost its tail
    /// answered it, or until `tail_alone_until`. None: not waiting.
    tail_guard_until: Option<Mono>,
    /// A follower copy that applied entries the leader lacks
    /// (`lower_lost_commit`), ended at the next tick.
    copy_to_end: Option<Box<Leader<E>>>,
    tail_alone_until: Mono,
    /// Times the guard ran out before the member caught up (an alarm:
    /// `GroupStatus::tail_unguarded`).
    tail_unguarded: u32,
    /// Periodic sync: the log wrote since the last syncfs was issued, and
    /// the group is listed for it (`SyncFsMarks::wrote`).
    sync_noted: bool,
    /// Periodic sync: the last log index a landed syncfs covered, and its
    /// entry's term (`durable_landed`).
    durable: (u64, u64),
    /// The last `(leader, term)` told how far this member's log is on disk
    /// (`tell_durable`). Resetting on leader or term change ensures a
    /// `sync_on_commit` follower (which never runs periodic `syncfs`) still
    /// reports `u64::MAX` to a new leader even on an already-open peer link.
    told_durable: Option<(NodeId, u64)>,
    engine: PhantomData<fn() -> E>,
}

impl<E: NodeEngine> Group<E> {
    /// Nothing is read before `recover_log`.
    fn new(id: GroupId, env: &Env<'_, E>, seed: u64, log: Logger, start: Start, sink: &Sink<E>) -> Self {
        Self {
            id,
            me: env.cfg.node,
            seed,
            tune: env.cfg.tune.clone(),
            log,
            store: Store::Recovering(new_log(id, env.cfg)),
            start: Some(start),
            old_commit: LogIndex(0),
            awaits_start: false,
            trim_tag: trim_tag::<E::Cmd>(),
            waiting: VecDeque::new(),
            meta_waiting: 0,
            hard: (0, 0),
            raft_applied: 0,
            conf_floor: 0,
            leader_id: 0,
            role: StateRole::Follower,
            leader: None,
            led_whole: None,
            follower: None,
            follow_mode: FollowerApply::Off,
            rebuild_at: Mono(0),
            rebuild_wait_ms: 0,
            rebuild_gated: false,
            fresh_since: None,
            follower_since: Mono(0),
            spare_queued: false,
            rebuild_queued: false,
            follower_wanted: false,
            mirror: Mirror::default(),
            conf_waiters: BTreeMap::new(),
            read_logs: FastMap::default(),
            read_states: Vec::new(),
            soft: None,
            unsure: None,
            past: env.leaves.past(id),
            member_asks: Vec::new(),
            leave_ask: None,
            leave_ask_at: sink.now.plus_ms(JOIN_WAIT_MS),
            leaving: false,
            log_events: Vec::new(),
            stats: GroupStats::default(),
            vote_fence_ticks: 0,
            answered: Answered::default(),
            probes: Probes::default(),
            next_hand_over: Mono(0),
            disk_wait: DiskWait::default(),
            own_files: OwnFiles::default(),
            tail_guard_until: None,
            copy_to_end: None,
            tail_alone_until: Mono(0),
            tail_unguarded: 0,
            sync_noted: false,
            durable: (0, 0),
            told_durable: None,
            engine: PhantomData,
        }
    }

    /// An existing member found on disk at start, its log still to be read
    /// (`recover_log`).
    pub fn restart(id: GroupId, env: &Env<'_, E>, seed: u64, log: Logger, sink: &Sink<E>) -> Self {
        Self::new(id, env, seed, log, Start::Restart, sink)
    }

    /// Read the log back, and start with what it holds.
    pub fn recover_log(&mut self, sink: &mut Sink<E>) {
        if self.leaving {
            return;
        }
        let now = sink.now;
        if let Some(log) = self.raft_log_mut() {
            log.start(now, &mut sink.out);
        }
    }

    /// The log is being read back.
    pub fn recovers_log(&self) -> bool {
        self.raft_log().is_some_and(RaftLog::is_reading)
    }

    fn recovering(mut self, sink: &mut Sink<E>) -> Self {
        self.recover_log(sink);
        self
    }

    /// A group that took over the log of the group it was restored from,
    /// which had entries up to `committed` committed (`TakeOver`).
    pub fn rescued(id: GroupId, committed: LogIndex, env: &Env<'_, E>, seed: u64, log: Logger, sink: &mut Sink<E>) -> Self {
        Self { old_commit: committed, ..Self::restart(id, env, seed, log, sink) }.recovering(sink)
    }

    /// `Admin::CreateGroup` on an empty member; `conf` from [`conf_state`],
    /// empty for `Admin::JoinGroup`.
    pub fn create(id: GroupId, conf: ConfState, admin: Admin, env: &Env<'_, E>, seed: u64, log: Logger, sink: &mut Sink<E>) -> Self {
        Self::new(id, env, seed, log, Start::Create(conf, admin), sink).recovering(sink)
    }

    /// `Admin::RestoreGroup` on an empty member: this engine is the lone
    /// voter, and the log starts after a snapshot marker at `end`.
    pub fn restore(id: GroupId, end: SnapEnd, admin: Admin, env: &Env<'_, E>, seed: u64, log: Logger, sink: &mut Sink<E>) -> Self {
        let conf = conf_state(id, &[env.cfg.node], &[]);
        Self::new(id, env, seed, log, Start::Restore(conf, end, admin), sink).recovering(sink)
    }

    /// True while this member waits for its create or restore step again
    /// (see `awaits_start`).
    pub fn awaits_start(&self) -> bool {
        self.awaits_start
    }

    /// `Admin::CreateGroup` or `Admin::JoinGroup` (with no `end`), or
    /// `Admin::RestoreGroup`, again on a member that [`Self::awaits_start`].
    pub fn start_again(&mut self, conf: ConfState, end: Option<SnapEnd>, admin: Admin, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.awaits_start = false;
        self.start = Some(match end {
            Some(end) => Start::Restore(conf, end, admin),
            None => Start::Create(conf, admin),
        });
        self.recovered(env, sink);
    }

    fn raft_log(&self) -> Option<&RaftLog> {
        match &self.store {
            Store::Recovering(l) | Store::Bootstrapping(l, _) => Some(l),
            Store::Running(raw) => Some(raw.store()),
            Store::Gone => None,
        }
    }

    fn raft_log_mut(&mut self) -> Option<&mut RaftLog> {
        match &mut self.store {
            Store::Recovering(l) | Store::Bootstrapping(l, _) => Some(l),
            Store::Running(raw) => Some(raw.mut_store()),
            Store::Gone => None,
        }
    }

    /// True if the log owns this token.
    pub fn owns_log_token(&self, token: &plinth_core::io::Token) -> bool {
        self.raft_log().is_some_and(|l| l.owns(token))
    }

    /// True once Raft runs.
    pub fn is_running(&self) -> bool {
        matches!(self.store, Store::Running(_))
    }

    /// True while Raft counts this member in the group's configuration.
    pub fn is_member(&self) -> bool {
        matches!(&self.store, Store::Running(raw) if raw.raft.prs().get(raw.raft.id).is_some())
    }

    /// Whether this member leads now, as Raft itself says (`role` is
    /// only updated when a Ready's soft state is handled, later in the
    /// turn or on the next wake); else the leader Raft knows of.
    pub fn leads(&self) -> Result<(), Option<NodeId>> {
        match &self.store {
            Store::Running(raw) if raw.raft.state == StateRole::Leader => Ok(()),
            Store::Running(raw) => Err((raw.raft.leader_id != 0).then(|| from_raft(self.id, raw.raft.leader_id))),
            _ => Err(self.leader_hint()),
        }
    }

    /// Whether this member leads and serves (pushes what it applies).
    pub fn serves(&self) -> bool {
        self.leader.as_ref().is_some_and(|l| !l.loading())
    }

    /// The leader we know of.
    pub fn leader_hint(&self) -> Option<NodeId> {
        (self.leader_id != 0).then(|| from_raft(self.id, self.leader_id))
    }

    /// True if this member leads with learners (a copy in another DC is
    /// needed for trims) and its trims still wait for `object`'s copy
    /// there.
    pub fn wants_copy_elsewhere(&self, object: &Uploaded, home: DcId) -> bool {
        let Store::Running(raw) = &self.store else { return false };
        learner_match(raw, self.id, self.me.dc()).is_some() && self.leader.as_ref().is_some_and(|l| l.awaits_copy_elsewhere(object, home))
    }

    /// True if nobody needs `object`, a file made here, in the stores:
    /// - a snapshot, or its side part, below the one this member's log is
    ///   trimmed past (the stores hold that one), or below a whole one it
    ///   wrote as leader (no chain needs it, and its file goes);
    /// - an export of a move that ended, or of a leadership that did (the
    ///   mover asks the next leader for its own).
    pub fn unwanted(&self, object: &Uploaded, now: Mono) -> bool {
        match object {
            Uploaded::Snapshot { index } | Uploaded::Side { index, .. } => {
                self.whole_snapshot().is_some_and(|w| *index < w) || self.raft_log().and_then(|l| l.first_index().ok()).is_some_and(|first| index.0 + 1 < first)
            }
            Uploaded::Export { unit } => !self.leader.as_ref().is_some_and(|l| l.export_wanted(*unit, now)),
            Uploaded::Warm { .. } => false,
        }
    }

    /// The newest whole snapshot this member wrote, now or in an earlier
    /// leadership.
    fn whole_snapshot(&self) -> Option<LogIndex> {
        self.leader.as_ref().and_then(|l| l.whole_snapshot()).max(self.led_whole)
    }

    /// The leader role, if this member is leader.
    pub fn leader_mut(&mut self) -> Option<&mut Leader<E>> {
        self.leader.as_mut()
    }

    /// A new map of this DC: tell the leader or follower copy its vshards
    /// and the new epoch.
    pub fn set_map(&mut self, epoch: MapEpoch, owned: Vec<VShardId>) {
        if let Some(l) = self.leader.as_mut().or(self.follower.as_deref_mut()) {
            l.set_map(epoch, owned);
        }
    }

    /// Bytes of RAM held in state, the log tail and the message buffer.
    pub fn ram_bytes(&self) -> usize {
        let copy = self.leader.as_ref().or(self.follower.as_deref()).map_or(0, |l| l.ram_bytes());
        let messages = match &self.store {
            Store::Running(raw) => raw.raft.msgs.capacity() * std::mem::size_of::<RaftMessage>(),
            _ => 0,
        };
        copy.saturating_add(self.raft_log().map_or(0, |l| l.ram_bytes())).saturating_add(messages)
    }

    /// RAM by part, for the periodic report.
    pub fn ram_parts(&self, r: &mut RamReport) {
        if let Some(l) = self.leader.as_ref().or(self.follower.as_deref()) {
            l.ram_parts(r);
        }
        r.add("raft log in RAM (tail + read cache)", self.raft_log().map_or(0, |l| l.ram_bytes()));
        if let Store::Running(raw) = &self.store {
            let u = &raw.raft.raft_log.unstable;
            let entries = u.entries_size.saturating_add(u.entries.capacity() * std::mem::size_of::<raft::eraftpb::Entry>());
            r.add("raft unstable entries", entries);
            r.add("raft messages queued", raw.raft.msgs.capacity() * std::mem::size_of::<raft::eraftpb::Message>());
        }
    }

    /// This member's raft id, the voters' raft ids (sorted) and the
    /// leader's raft id, for tests; `None` before raft runs.
    #[cfg(any(test, feature = "testkit"))]
    pub fn raft_ids(&self) -> Option<(u64, Vec<u64>, u64)> {
        match &self.store {
            Store::Running(raw) => {
                let mut voters = raw.raft.prs().conf().to_conf_state().voters;
                voters.sort_unstable();
                Some((raw.raft.id, voters, raw.raft.leader_id))
            }
            _ => None,
        }
    }

    /// Current voters and learners (empty before Raft runs).
    pub fn members(&self) -> Vec<NodeId> {
        match &self.store {
            Store::Running(raw) => {
                members_of(self.id, &raw.raft.prs().conf().to_conf_state())
            }
            _ => Vec::new(),
        }
    }

    /// Applied non-joint voters of this group (empty before Raft runs or while
    /// in a joint configuration).
    pub fn debug_voters(&self) -> Vec<NodeId> {
        let Store::Running(raw) = &self.store else { return Vec::new() };
        let conf = raw.raft.prs().conf().to_conf_state();
        if !conf.voters_outgoing.is_empty() {
            return Vec::new();
        }
        conf.voters.iter().map(|id| from_raft(self.id, *id)).collect()
    }

    // ----- log events ---------------------------------------------------

    /// A completion for the log.
    pub fn on_log_input(&mut self, input: Input, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let now = sink.now;
        let mut events = std::mem::take(&mut self.log_events);
        if let Some(log) = self.raft_log_mut() {
            log.on_input_into(now, input, &mut sink.out, &mut events);
        }
        for ev in events.drain(..) {
            self.on_log_event(ev, env, sink);
        }
        self.log_events = events;
    }

    fn on_log_event(&mut self, ev: LogEvent, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        match ev {
            LogEvent::Recovered => self.recovered(env, sink),
            LogEvent::Persisted(n) => self.persisted(n, env, sink),
            LogEvent::Fetched(ctx) => {
                if let Store::Running(raw) = &mut self.store {
                    raw.on_entries_fetched(ctx);
                }
            }
            LogEvent::ReadDone { request, entries } => self.log_read_done(request, entries, env, sink),
            // The log's segment open found no descriptor: close idle
            // read handles; the log tries again at its next tick.
            LogEvent::FdShortage => env.disk.fds.shed(&mut sink.out),
            LogEvent::SyncWanted => self.note_sync(env),
            LogEvent::Fatal(why) => sink.fail(format!("group {}: {}", self.id.0, why)),
        }
    }

    fn recovered(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            if let Some(Start::Create(_, admin) | Start::Restore(_, _, admin)) = self.start.take() {
                sink.admin_done(admin, Err("group dropped".into()));
            }
            return;
        }
        let Some(start) = self.start.take() else { return };
        let conf = self.raft_log().and_then(|l| l.initial_state().ok()).map(|s| s.conf_state).unwrap_or_default();
        // A damaged log may have been cut before its first configuration.
        let cut = self.raft_log().is_some_and(RaftLog::is_cut);
        if let Some(why) = self.raft_log().and_then(RaftLog::damage) {
            warn!(self.log, "ALARM: a file of the log is damaged: this member goes on from in front of it and takes the rest from the leader";
                "group" => self.id.0, "why" => why);
        }
        let has_members = !conf.voters.is_empty() || !conf.learners.is_empty();
        let (voters, learners) = (conf.voters.len(), conf.learners.len());
        if env.cfg.voters == Voters::ONE && has_members && (voters, learners) != (1, 0) {
            sink.fail(format!("group {}: {}", self.id.0, more_than_one(voters, learners)));
            return;
        }
        if env.cfg.voters != Voters::ONE && conf.voters == [to_raft(self.id, self.me)] {
            warn!(self.log, "ALARM: the group has one copy only, the one here, until the planner made the others"; "group" => self.id.0);
        }
        let initialized = has_members || cut;
        if initialized {
            // A member before this start: it may have answered a leader's
            // heartbeats a moment ago.
            self.vote_fence_ticks = election_tick(&self.tune);
            let alone = |l: &RaftLog| l.is_alone() && !adds_voter(l);
            if cut || self.raft_log().is_some_and(|l| l.may_lack_writes() && !alone(l)) {
                // The machine restarted since the log was last whole: a
                // power loss may have taken writes it acknowledged but
                // never synced (a process crash keeps them, and a lone
                // voter syncs each one, the change that ends this too).
                // What a cut took it had synced, too.
                (self.tail_guard_until, self.tail_alone_until) = guard_times(&self.tune, cut, sink.now);
            }
        }
        if self.tail_guard_until.is_none() {
            if let Some(l) = self.raft_log_mut().filter(|l| !l.is_joining()) {
                l.boot_whole(&mut sink.out);
            }
        }
        match start {
            Start::Restart if !cut && self.raft_log().is_some_and(RaftLog::is_blank) => self.awaits_start = true,
            Start::Restart => self.start_raft(env, sink),
            Start::Create(_, admin) | Start::Restore(_, _, admin) if initialized => {
                // Idempotent: the group already exists here.
                self.start_raft(env, sink);
                sink.admin_done(admin, Ok(()));
            }
            Start::Restore(conf, (index, term), admin) => {
                // What a learner's log holds after the leader sent it a
                // snapshot: a marker at `index` and everything up to it
                // committed. The leader loads the state there from S3.
                let Store::Recovering(mut log) = std::mem::replace(&mut self.store, Store::Gone) else { return };
                let mut marker = raft::eraftpb::Snapshot::default();
                let meta = marker.mut_metadata();
                meta.index = index.0;
                meta.term = term;
                meta.set_conf_state(conf);
                let hard = HardState { term, vote: 0, commit: index.0 };
                log.persist(0, Some(marker), Vec::new(), Some(hard), &mut sink.out);
                self.store = Store::Bootstrapping(log, admin);
            }
            Start::Create(conf, admin) => {
                let Store::Recovering(mut log) = std::mem::replace(&mut self.store, Store::Gone) else { return };
                log.bootstrap(0, conf, &mut sink.out);
                self.store = Store::Bootstrapping(log, admin);
            }
        }
    }

    /// Build the `RawNode` over the recovered log.
    fn start_raft(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let log = match std::mem::replace(&mut self.store, Store::Gone) {
            Store::Recovering(l) | Store::Bootstrapping(l, _) => l,
            other => {
                self.store = other;
                return;
            }
        };
        let hs_commit = log.initial_state().map(|s| s.hard_state.commit).unwrap_or(0);
        let first = log.first_index().unwrap_or(1);
        // The applied floor the log recorded; raft
        // redelivers every committed entry above it. Never above the durable
        // commit (raft panics on that).
        let applied = first.saturating_sub(1).max(log.applied().0.min(hs_commit));
        // A joined member has a log only from a leader it knew to lead.
        let empty = log.last_index().is_ok_and(|i| i == 0);
        self.unsure = (log.is_cut() || (log.is_joining() && empty)).then(|| (sink.next_id(), None));
        if log.is_joining() {
            // It may have been a member before, and forgot what it
            // acknowledged: its vote is weak until it caught up, however long
            // that takes. (It is made a voter after that; `tick` if not.)
            (self.tail_guard_until, self.tail_alone_until) = (Some(NEVER), NEVER);
        }
        let cfg = raft_config(self.me, self.id, self.seed, &env.cfg.tune, applied);
        match RawNode::new(&cfg, log, &raft_logger()) {
            Ok(mut raw) => {
                // CONTRACT: vendor/raft-lost-tail.md adds this field.
                raw.raft.lost_tail = self.tail_guard_until.is_some();
                raw.raft.lost_tail_removed = removed_by_newest_change(raw.store());
                self.hard = (raw.raft.term, raw.raft.vote);
                if raw.raft.term < self.past.term {
                    raw.raft.become_follower(self.past.term, raft::INVALID_ID);
                    raw.raft.vote = VOTE_LOST;
                }
                // Recovery synced what it read.
                let last = raw.raft.raft_log.last_index();
                self.durable = (last, raw.raft.raft_log.term(last).unwrap_or(0));
                self.store = Store::Running(Box::new(raw));
                self.raft_applied = applied;
                self.conf_floor = applied;
                sink.wake = true;
            }
            Err(e) => sink.fail(format!("group {}: raft start failed: {}", self.id.0, e)),
        }
    }

    fn persisted(&mut self, n: u64, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            if let Store::Bootstrapping(..) = self.store {
                if let Store::Bootstrapping(log, admin) = std::mem::replace(&mut self.store, Store::Gone) {
                    self.store = Store::Recovering(log);
                    sink.admin_done(admin, Err("group dropped".into()));
                }
            }
            self.waiting.clear();
            self.meta_waiting = 0;
            return;
        }
        if let Store::Bootstrapping(..) = self.store {
            let Store::Bootstrapping(log, admin) = std::mem::replace(&mut self.store, Store::Gone) else { return };
            self.store = Store::Recovering(log);
            self.start_raft(env, sink);
            sink.admin_done(admin, Ok(()));
            return;
        }
        // Ready numbers start at 1; 0 is the bootstrap's, handled above.
        self.release(Some(n), sink);
        if !env.cfg.sync_on_commit {
            let needs_sync = match &self.store {
                Store::Running(raw) => {
                    let index = raw.raft.raft_log.persisted;
                    raw.raft.raft_log.term(index).is_ok_and(|term| (index, term) != self.durable)
                }
                _ => false,
            };
            if needs_sync {
                self.note_sync(env);
            }
        }
        sink.wake = true;
    }

    /// Periodic mode: note that this group has persisted writes for the next
    /// `syncfs` to cover (`Group::written_mark`).
    fn note_sync(&mut self, env: &mut Env<'_, E>) {
        *env.sync_wanted = true;
        if !std::mem::replace(&mut self.sync_noted, true) {
            env.syncfs.wrote.push(self.id);
        }
    }

    /// Send held messages of every Ready up to `upto` (a durable number),
    /// plus following Readies that had nothing to persist.
    fn release(&mut self, upto: Option<u64>, sink: &mut Sink<E>) {
        let Store::Running(raw) = &mut self.store else { return };
        let mut last = None;
        let mut snap = None;
        while let Some((number, w)) = self.waiting.front() {
            let number = *number;
            let durable = upto.is_some_and(|u| number <= u);
            if !durable && w.real {
                break;
            }
            let Some((_, w)) = self.waiting.pop_front() else { break };
            if w.meta {
                self.meta_waiting -= 1;
            }
            let mut msgs = w.msgs;
            for m in msgs.drain(..) {
                sink.raft.push((self.id, m));
            }
            reuse_messages(&mut raw.raft.msgs, msgs);
            if w.snapshot.is_some() {
                snap = w.snapshot;
            }
            last = Some(number);
        }
        if let Some(number) = last {
            raw.on_persist_ready(number);
        }
        if let Some(index) = snap {
            // The snapshot marker replaced the log below it: everything up to
            // it counts as applied for Raft (the state lives in S3 files).
            if index > self.raft_applied {
                raw.advance_apply_to(index);
                raw.mut_store().set_applied(LogIndex(index));
                self.raft_applied = index;
                self.conf_floor = self.conf_floor.max(index);
            }
        }
    }

    // ----- the Ready loop -----------------------------------------------

    /// Drive Raft and the leader until nothing is ready (or the slice ends).
    pub fn step(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            return;
        }
        // Reads queued since the last step share one ReadIndex round, sent
        // in this step's Ready, as does a batch closed since.
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &mut self.store) {
            if env.fenced {
                // It answers nothing, nor what came before the fence.
                leader.refuse_reads(&CoreError::NotReady, None, sink);
                leader.refuse_open_batch(sink);
            }
            leader.before_step(raw, env, sink);
            leader.start_round(raw, sink);
        }
        let leader = self.leader_hint();
        if let (Some(f), Some(to)) = (self.follower.as_mut(), leader) {
            f.send_ask(to, sink);
        }
        for _ in 0..READY_ROUNDS_MAX {
            self.gate_leader(env);
            let Store::Running(raw) = &mut self.store else { return };
            if !raw.has_ready() {
                break;
            }
            self.one_ready(sink);
            self.after_ready(env, sink);
        }
        if let Store::Running(raw) = &self.store {
            if raw.has_ready() {
                sink.wake = true;
            }
        }
        if !env.fenced {
            self.drive_leader(env, sink);
        }
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &mut self.store) {
            leader.writer_syncfs(raw, self.durable, env, sink);
            leader.release_answers(raw, self.durable, env, sink);
            leader.open_durable(raw, self.durable, env, sink);
            leader.send_follow(raw, self.durable, env, sink);
        }
        if let (Some(f), Store::Running(raw)) = (self.follower.as_mut(), &mut self.store) {
            f.writer_syncfs(raw, self.durable, env, sink);
        }
        // Async fetches raft started inside `&self` storage calls are only
        // issued by the next `&mut` log call with an output vector.
        let now = sink.now;
        if let Store::Running(raw) = &mut self.store {
            raw.mut_store().tick(now, &mut sink.out);
        }
    }

    /// Once a voter syncs its log now and then, the leader here holds back
    /// what relies on entries that may be on too few disks (`Leader::gate`):
    /// before it handles any entry that such a voter helped to commit.
    fn gate_leader(&mut self, env: &Env<'_, E>) {
        let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &self.store) else { return };
        if !leader.is_gated() && env.periodic.votes_in(self.id, raw.raft.prs()) {
            leader.gate();
        }
    }

    fn one_ready(&mut self, sink: &mut Sink<E>) {
        let Store::Running(raw) = &mut self.store else { return };
        let mut rd = raw.ready();
        let number = rd.number();
        let mut immediate = rd.take_messages();
        for mut m in immediate.drain(..) {
            if m.index == 0 && m.get_msg_type() == MessageType::MsgAppend {
                // See `learn_first_members`.
                m.context = raw.store().first_conf().map_or(Vec::new(), |c| c.encode_to_vec());
            }
            sink.raft.push((self.id, m));
        }
        reuse_messages(&mut raw.raft.msgs, immediate);
        if let Some(ss) = rd.ss() {
            self.soft = Some((ss.leader_id, ss.raft_state));
        }
        self.read_states.extend(rd.take_read_states());
        let committed = rd.take_committed_entries();
        let snapshot = if rd.snapshot().is_empty() { None } else { Some(rd.snapshot().clone()) };
        let snap_index = snapshot.as_ref().map(|s| s.get_metadata().index);
        // Raft replaced the log with a snapshot (including a conflicting
        // snapshot at `base == committed`, which `lost_commit_at` cannot
        // lower): drop any follower copy so it rebuilds from the restored
        // snapshot instead of applying later entries onto divergent state.
        if let Some(f) = snapshot.as_ref().and_then(|_| self.follower.take()) {
            self.copy_to_end = Some(f);
        }
        let entries = rd.take_entries();
        let hs = rd.hs().cloned();
        let mut msgs = rd.take_persisted_messages();
        let meta = meta_change(hs.as_ref(), snapshot.is_some(), self.hard);
        if let Some(h) = &hs {
            self.hard = (h.term, h.vote);
        }
        // A follower's heartbeat responses go out now instead of
        // behind the log write, unless a term, vote or snapshot change is
        // not durable yet (this Ready's or an earlier one's).
        if !meta && self.meta_waiting == 0 {
            send_heartbeat_responses(self.id, &mut msgs, sink);
        }
        let must_sync = rd.must_sync();
        let has_entries = !entries.is_empty();
        let real = snapshot.is_some() || has_entries || must_sync;
        self.stats.readies += 1;
        self.stats.committed += committed.len() as u64;
        if has_entries {
            self.stats.appends += 1;
            self.stats.entries += entries.len() as u64;
        }
        if real {
            raw.mut_store().persist(number, snapshot, entries, hs, &mut sink.out);
        } else if let Some(hs) = hs {
            // Only the commit index moved: no sync needed (raft's must_sync).
            raw.mut_store().set_commit(hs.commit, &mut sink.out);
        }
        raw.advance_append_async(rd);
        if meta {
            self.meta_waiting += 1;
        }
        self.waiting.push_back((number, Waiting { msgs, real, entries: has_entries, snapshot: snap_index, meta }));
        let mut last = None;
        for e in &committed {
            self.raft_path_entry(e, sink);
            last = Some(e.index);
        }
        // The leader applies them from here (raft already cloned them out
        // of the log; a second clone was wasted).
        if let Some(l) = self.leader.as_mut().or(self.follower.as_deref_mut()) {
            l.hand_committed(committed, sink.now);
        }
        if let (Some(index), Store::Running(raw)) = (last, &mut self.store) {
            if index > self.raft_applied {
                raw.advance_apply_to(index);
                raw.mut_store().set_applied(LogIndex(index));
                self.raft_applied = index;
            }
        }
        // A Ready with nothing to persist is released at once if no earlier
        // write is still in flight (`on_persist_ready` covers all lower
        // numbers, so it must never run ahead of a real write).
        self.release(None, sink);
    }

    /// Committed entries as every member sees them: configuration changes
    /// and trims. Batches are left to the leader's state.
    fn raft_path_entry(&mut self, e: &Entry, sink: &mut Sink<E>) {
        match e.get_entry_type() {
            EntryType::EntryConfChange => match ConfChange::decode(&e.data[..]) {
                Ok(cc) => self.apply_conf(e.index, &cc.into_v2(), sink),
                Err(err) => sink.fail(format!("group {}: conf change {} does not decode: {}", self.id.0, e.index, err)),
            },
            // An empty V2 change is valid: it is how a joint configuration is left.
            EntryType::EntryConfChangeV2 => match ConfChangeV2::decode(&e.data[..]) {
                Ok(cc) => self.apply_conf(e.index, &cc, sink),
                Err(err) => sink.fail(format!("group {}: conf change {} does not decode: {}", self.id.0, e.index, err)),
            },
            EntryType::EntryNormal => {
                if let Some(admin) = self.conf_waiters.remove(&e.index) {
                    self.answer_if_in_effect(admin, e.index, sink);
                }
                if self.trim_tag.is_some() && e.data.get(1).copied() == self.trim_tag {
                    if let Ok(EntryData::Trim { below, snapshot_index, snapshot_term }) = from_bytes::<EntryData<E::Cmd>>(&e.data) {
                        if let Store::Running(raw) = &mut self.store {
                            raw.mut_store().owe_trim(below, SnapshotMarker { index: snapshot_index, term: snapshot_term });
                        }
                    }
                }
            }
        }
    }

    /// The empty entry `index` applied: it was proposed for `admin`, which
    /// changed nothing, or raft made it of its change (another one was
    /// still pending). Done if the members it asks for are in effect now.
    fn answer_if_in_effect(&mut self, admin: Admin, index: u64, sink: &mut Sink<E>) {
        let (Admin::ChangeMembers { voters, learners, .. }, Store::Running(raw)) = (&admin, &self.store) else { return };
        let current = raw.raft.prs().conf().to_conf_state();
        if !member_change(self.id, &current, voters, learners).changes.is_empty() {
            sink.admin_done(admin, Err("another configuration change came first; retry".into()));
            return;
        }
        match self.leader.as_mut() {
            Some(leader) => leader.answer_admin(admin, index, sink),
            None => sink.admin_done(admin, Ok(())),
        }
    }

    fn apply_conf(&mut self, index: u64, cc: &ConfChangeV2, sink: &mut Sink<E>) {
        if index <= self.conf_floor {
            return;
        }
        let Store::Running(raw) = &mut self.store else { return };
        match raw.apply_conf_change(cc) {
            Ok(cs) => {
                if let Some(leader) = self.leader.as_mut() {
                    leader.on_conf_change(!cs.voters_outgoing.is_empty());
                }
                raw.mut_store().set_conf_state(LogIndex(index), cs, &mut sink.out);
                raw.raft.lost_tail_removed = removed_by_newest_change(raw.store());
                if !raw.raft.lost_tail_removed.is_empty() {
                    if let Some(leader) = self.leader.as_mut() {
                        leader.snapshot_soon(index);
                    }
                }
                // Record it applied at once, right after the configuration,
                // so a restart does not hand this change to raft again.
                if index > self.raft_applied {
                    raw.advance_apply_to(index);
                    raw.mut_store().set_applied(LogIndex(index));
                    self.raft_applied = index;
                }
                if let Some(admin) = self.conf_waiters.remove(&index) {
                    match self.leader.as_mut() {
                        Some(leader) => leader.answer_admin(admin, index, sink),
                        None => sink.admin_done(admin, Ok(())),
                    }
                }
                // A member made a learner or removed keeps the log only.
                self.follower_wanted = true;
            }
            Err(e) => {
                // Also the case of a change replayed after a crash between
                // its CONF and APPLIED records (raft refuses to enter or
                // leave a joint configuration twice): the recovered
                // configuration already contains it.
                warn!(self.log, "configuration change rejected"; "group" => self.id.0, "index" => index, "error" => e.to_string());
                if let Some(admin) = self.conf_waiters.remove(&index) {
                    sink.admin_done(admin, Err(e.to_string()));
                }
            }
        }
    }

    /// Work deferred until after `advance` (raft forbids stepping while a
    /// Ready is out): role changes and read states.
    fn after_ready(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some((leader_id, role)) = self.soft.take() {
            self.on_soft_state(leader_id, role, env, sink);
        }
        let states = std::mem::take(&mut self.read_states);
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &mut self.store) {
            for rs in states {
                leader.on_read_state(rs, raw, env, sink);
            }
        }
    }

    fn on_soft_state(&mut self, leader_id: u64, role: StateRole, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if leader_id != self.leader_id {
            // Answers to asks sent to the old leader no longer count.
            let hint = (leader_id != 0).then(|| from_raft(self.id, leader_id));
            if let Some(f) = self.follower.as_mut() {
                f.asks_lost(hint, sink);
            }
        }
        self.leader_id = leader_id;
        self.role = role;
        if role == StateRole::Leader {
            // Now, not at the next tick: what it writes until then is what
            // members that lag read.
            if let Some(log) = self.raft_log_mut() {
                log.short_tail(false);
            }
        }
        if leader_id != 0 {
            env.routing.set_leader(self.id, from_raft(self.id, leader_id));
        }
        // Computed before borrowing the store mutably.
        let hint = self.leader_hint();
        let is_leader = role == StateRole::Leader;
        if !is_leader {
            // Subscriptions are taken as soon as Raft leads (`leads`), so
            // they end here even if no leader side was built.
            env.subs.ended(self.id, hint);
        }
        if !matches!(self.store, Store::Running(_)) {
            return;
        }
        self.abandon_copy_to_end(hint, env, sink);
        // The leader below may end.
        self.led_whole = self.whole_snapshot();
        if !is_leader {
            if let Some(old) = self.leader.take() {
                // The setting this member's state held, until the next
                // leader says otherwise.
                self.follow_mode = old.followers_setting();
                // The read cache followed the leader's state only.
                E::cache_drop_group(env.cache, self.id);
                old.abandon(hint, env, sink);
            }
            // Proposed conf changes: they may still apply.
            for (_, admin) in std::mem::take(&mut self.conf_waiters) {
                sink.admin_unknown(admin);
            }
            self.update_follower(env, sink);
            return;
        }
        // The leader loads its own state; reads waiting at the copy come
        // here again.
        self.drop_follower("leads", false, Some(self.me), env, sink);
        let Store::Running(raw) = &mut self.store else { return };
        if self.leader.as_ref().is_some_and(|l| l.term() == raw.raft.term) {
            return;
        }
        if let Some(old) = self.leader.take() {
            old.abandon(hint, env, sink);
        }
        // Entries of an earlier term here may have missed changes.
        E::cache_drop_group(env.cache, self.id);
        let ready_at = raw.raft.raft_log.last_index();
        let mut leader = Leader::new(self.id, raw.raft.term, ready_at, env, self.log.clone(), sink);
        leader.old_commit = self.old_commit.0;
        if env.periodic.votes_in(self.id, raw.raft.prs()) {
            leader.start_gated();
        } else {
            leader.start_source_epoch();
        }
        if env.routing.known() {
            leader.set_map(env.routing.epoch(), env.routing.owned_by(self.id));
        }
        if !raw.raft.lost_tail_removed.is_empty() {
            // A change this leader did not apply itself still keeps the
            // guard waiting for the members it removed.
            leader.snapshot_soon(ready_at);
        }
        self.leader = Some(leader);
        // raft-rs leaves a joint configuration automatically only on the
        // leader that entered it; a new leader must propose the leave.
        let cs = raw.raft.prs().conf().to_conf_state();
        if !cs.voters_outgoing.is_empty() {
            if let Some(leader) = self.leader.as_mut() {
                leader.on_conf_change(true);
            }
            if cs.auto_leave {
                let _ = raw.propose_conf_change(Vec::new(), ConfChangeV2::default());
            }
        }
    }

    fn drive_leader(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let hint = self.leader_hint();
        self.abandon_copy_to_end(hint, env, sink);
        if std::mem::take(&mut self.follower_wanted) {
            self.update_follower(env, sink);
        }
        let Store::Running(raw) = &mut self.store else { return };
        if let Some(l) = self.leader.as_mut().or(self.follower.as_deref_mut()) {
            l.go_on_loading(env, sink);
        }
        if let Some(leader) = self.leader.as_mut() {
            leader.apply(raw, self.raft_applied, APPLY_SLICE_BYTES, env, sink);
        }
        // A spare-time copy applies only from `spare_apply`.
        if let Some(f) = self.follower.as_mut().filter(|f| !f.wants_spare_time()) {
            f.apply(raw, self.raft_applied, APPLY_SLICE_BYTES, env, sink);
        }
        self.follow_applied_mode(env, sink);
        self.trim_if_safe(env, sink);
    }

    /// The follower copy applied a change of the group's setting: this
    /// member follows it (and drops the copy for `Off`).
    fn follow_applied_mode(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.is_replica(env) {
            return;
        }
        let Store::Running(raw) = &self.store else { return };
        let term = raw.raft.term;
        if let Some(mode) = self.follower.as_mut().and_then(|f| f.applied_mode_change(term, sink.now)) {
            self.follow_mode = mode;
            self.update_follower(env, sink);
        }
    }

    /// Spare time: apply at most about `budget` bytes of the follower copy's
    /// backlog (`FollowerApply::Spare`).
    pub fn spare_apply(&mut self, budget: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let (Some(f), Store::Running(raw)) = (self.follower.as_mut(), &mut self.store) {
            f.apply(raw, self.raft_applied, budget, env, sink);
        }
        self.follow_applied_mode(env, sink);
        self.trim_if_safe(env, sink);
    }

    /// The follower copy has a backlog it applies only with spare time.
    pub fn wants_spare(&self) -> bool {
        self.follower.as_ref().is_some_and(|f| f.wants_spare())
    }

    /// The follower copy serves reads no older than `budget_ns`
    /// (`Leader::fresh`).
    pub fn copy_fresh(&self, now: Mono, budget_ns: u64) -> bool {
        self.follower.as_ref().is_some_and(|f| f.fresh(now, budget_ns))
    }

    /// True if this member keeps a follower copy now.
    pub fn has_copy(&self) -> bool {
        self.follower.is_some()
    }

    /// This member keeps a spare-time copy that is not fresh
    /// (`copy_fresh`): no given-up copy is built while one is.
    pub fn spare_copy_behind(&self, now: Mono, budget_ns: u64) -> bool {
        self.follower.as_ref().is_some_and(|f| f.wants_spare_time() && !f.fresh(now, budget_ns))
    }

    /// A given-up spare copy's wait is over and it may be built again,
    /// from spare time (`spare_rebuild`).
    pub fn wants_rebuild(&self, env: &Env<'_, E>, now: Mono) -> bool {
        self.gated(env) && self.follower.is_none() && now >= self.rebuild_at && self.may_follow(env)
    }

    /// A given-up spare copy is built again only from spare time; a copy in
    /// step (the setting changed meanwhile) as any other.
    fn gated(&self, env: &Env<'_, E>) -> bool {
        self.rebuild_gated && self.copy_mode(env) == FollowerApply::Spare
    }

    /// Spare time with no other copy behind: build the given-up copy again.
    pub fn spare_rebuild(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if !self.wants_rebuild(env, sink.now) {
            return;
        }
        self.rebuild_gated = false;
        self.update_follower(env, sink);
        if self.follower.is_some() {
            self.stats.follower_rebuilds += 1;
        }
    }

    /// The helper put a file of this group on the disk, or removed one.
    pub fn file_changed(&mut self, path: &str) {
        self.mirror.file_changed(path);
    }

    /// Whether a snapshot covers the log below `below`, which a `Trim` says is
    /// to go. The one that has to load the group's state next does not take the
    /// entry's word for it, neither as the leader nor while there is none: it
    /// may come from a converted log, whose snapshots are nowhere, and what is
    /// trimmed then is lost. A follower does so in the end, after it waited a
    /// while for its helper's copy (`Mirror::trim_waits`): its leader keeps the
    /// log until a snapshot covers it.
    fn trim_covered(&mut self, below: LogIndex, env: &Env<'_, E>, now: Mono) -> bool {
        if let Some(l) = &self.leader {
            return l.covers(below) || self.mirror.covers(below);
        }
        let led = self.leader_hint().is_some_and(|leader| leader != self.me);
        let waits = self.mirror.trim_waits(below, now) && env.disks.level(self.me) == DiskSpace::Ok;
        self.mirror.covers(below) || (led && !waits)
    }

    /// Act on a committed `Trim` once the leader's state, or the follower
    /// copy, is past it (a loading copy still needs the entries above its
    /// snapshot), and a snapshot covers it (`trim_covered`). A copy too far
    /// behind is dropped instead: the log is not kept for it.
    fn trim_if_safe(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let Some(below) = self.raft_log().and_then(RaftLog::owed_trim) else { return };
        if !self.trim_covered(below, env, sink.now) {
            return;
        }
        if let Some(l) = &self.leader {
            if l.next_apply() < below.0 {
                return;
            }
        }
        if let Some(f) = &self.follower {
            if f.next_apply() < below.0 {
                if f.behind_bytes() as u64 <= self.tune.follower_lag_bytes {
                    return;
                }
                self.drop_follower("too far behind to hold up a trim", true, self.leader_hint(), env, sink);
            }
        }
        let Store::Running(raw) = &mut self.store else { return };
        raw.mut_store().trim_owed(&mut sink.out);
        // Past the newest change, the configuration before it is gone.
        raw.raft.lost_tail_removed = removed_by_newest_change(raw.store());
    }

    // ----- inputs from the node -----------------------------------------

    /// A Raft message from a peer.
    pub fn on_raft_message(&mut self, msg: RaftMessage, named: &[NodeId], sink: &mut Sink<E>) {
        let votes = vote_request(&msg);
        if self.leaving || (votes && (msg.log_term, msg.index) < self.past.last) {
            return;
        }
        if votes && matches!(&self.store, Store::Running(raw) if may_not_vote_for(raw, self.id, self.me, from_raft(self.id, msg.from), named)) {
            return;
        }
        if self.vote_fence_ticks > 0 && plain_vote(&msg) {
            // Dropped unanswered, as raft drops one inside its own lease.
            return;
        }
        if msg.get_msg_type() == MessageType::MsgPropose {
            // raft passes a follower's proposal on to the leader. Only a
            // leader proposes here, so its sender stepped down in the turn
            // it proposed: it told the clients to try again, and prepared
            // the commands on a state that may be behind this one.
            return;
        }
        if self.asks_first(&msg) {
            return;
        }
        let behind = |raw: &Raw| raw.raft.lost_tail || lacks(raw, self.past);
        if msg.get_msg_type() == MessageType::MsgTimeoutNow && matches!(&self.store, Store::Running(raw) if behind(raw) || persist_waits(raw, &self.waiting)) {
            // The leader does not know yet that this member lost a part of
            // its log, which may even say that it is the only voter
            // (`may_lack_voters`), or an entry/snapshot persist is still in
            // flight. The leader gives the hand-over up.
            return;
        }
        if msg.get_msg_type() == MessageType::MsgAppend && msg.index == 0 && self.members().is_empty() && !self.learn_first_members(&msg, sink) {
            return;
        }
        let lost = match &self.store {
            Store::Running(raw) => lost_commit_at(&raw.raft, &msg),
            _ => None,
        };
        if let Some(at) = lost {
            self.lower_lost_commit(at, sink);
        }
        if let Store::Running(raw) = &mut self.store {
            let hand_on = removed_and_ahead(&raw.raft, &msg)
                && !lacks(raw, self.past)
                && !may_lack_voters(raw, self.id, named)
                && !persist_waits(raw, &self.waiting);
            let heartbeat = (msg.get_msg_type() == MessageType::MsgHeartbeat).then_some((msg.from, msg.term));
            if msg.get_msg_type() == MessageType::MsgHeartbeatResponse {
                self.probes.step_answer(raw, msg, sink.now, self.tune.election_ms);
                return;
            }
            // Errors are messages for removed peers or local types sent by a
            // confused peer; dropping them is what raft expects.
            let _ = raw.step(msg);
            if heartbeat == Some((raw.raft.leader_id, raw.raft.term)) {
                self.vote_fence_ticks = raw.raft.election_timeout();
            }
            if hand_on {
                let _ = raw.campaign();
            }
        }
    }

    /// Whether an `unsure` member drops `msg`, a leader's: it asks that one
    /// first.
    fn asks_first(&mut self, msg: &RaftMessage) -> bool {
        let (Some((_, leader)), Store::Running(raw)) = (&mut self.unsure, &self.store) else { return false };
        let leads = matches!(msg.get_msg_type(), MessageType::MsgHeartbeat | MessageType::MsgAppend | MessageType::MsgSnapshot);
        if leads && msg.term >= raw.raft.term {
            *leader = Some(msg.from);
            return true;
        }
        false
    }

    /// The leader answered an `unsure` member: it led in `term` after the
    /// ask. This member may have voted in that term.
    fn on_member(&mut self, ctx: u64, term: u64, sink: &mut Sink<E>) {
        let Store::Running(raw) = &mut self.store else { return };
        if self.unsure.is_none_or(|u| u.0 != ctx) || term < raw.raft.term {
            return;
        }
        if term > raw.raft.term {
            raw.raft.become_follower(term, raft::INVALID_ID);
        }
        if raw.raft.vote == raft::INVALID_ID {
            raw.raft.vote = VOTE_LOST;
        }
        self.unsure = None;
        sink.wake = true;
    }

    /// This member holds nothing (it joined empty, or its log was damaged
    /// from the start), and `append` is the leader's log from its first
    /// entry. That log only has the changes of the group's first
    /// configuration, so the leader puts that one beside it. False if this
    /// member still does not know it: a voter knowing no members never
    /// campaigns, one knowing only itself would lead alone.
    fn learn_first_members(&mut self, append: &RaftMessage, sink: &mut Sink<E>) -> bool {
        let Store::Running(raw) = &mut self.store else { return false };
        let Some(first) = ConfState::decode(&append.context[..]).ok().filter(|c| !c.voters.is_empty()) else { return false };
        raw.mut_store().set_conf_state(LogIndex(0), first.clone(), &mut sink.out);
        if let Err(e) = raw.raft.lower_conf(&first) {
            sink.fail(format!("group {}: taking the first configuration: {e}", self.id.0));
            return false;
        }
        self.follower_wanted = true;
        true
    }

    /// The leader lacks the entry at `at` this member committed (an
    /// allowed loss, `lost_commit_at`): lower the commit, the applied
    /// floors and the durable index below it, so the leader's entries
    /// replace the old ones. A copy that applied them is ended first
    /// (`copy_to_end`). Configuration changes among them are taken back too
    /// (sim seed 83704342: the member stopped its process over one, and
    /// again after every restart).
    fn lower_lost_commit(&mut self, at: u64, sink: &mut Sink<E>) {
        let Store::Running(raw) = &mut self.store else { return };
        let below = at - 1;
        warn!(self.log, "the leader lacks entries this member committed (a lost write): taking the leader's";
            "group" => self.id.0, "from" => at, "commit" => raw.raft.raft_log.committed);
        if let Some(f) = self.follower.take() {
            self.copy_to_end = Some(f);
        }
        let conf_back = raw.store().conf_change_above(LogIndex(below));
        raw.lower_commit(below);
        raw.mut_store().lower_floors(LogIndex(below), &mut sink.out);
        if conf_back {
            let conf = raw.store().initial_state().map(|s| s.conf_state);
            if let Err(e) = conf.and_then(|cs| raw.raft.lower_conf(&cs)) {
                sink.fail(format!("group {}: going back to the configuration at {below}: {e}", self.id.0));
                return;
            }
            raw.raft.lost_tail_removed = removed_by_newest_change(raw.store());
            self.follower_wanted = true;
        }
        self.raft_applied = self.raft_applied.min(below);
        self.conf_floor = self.conf_floor.min(below);
        if self.durable.0 > below {
            self.durable = (below, raw.raft.raft_log.term(below).unwrap_or(0));
        }
    }

    /// The peer link to `node` failed: raft probes it again later.
    pub fn report_unreachable(&mut self, node: NodeId) {
        if let Store::Running(raw) = &mut self.store {
            raw.report_unreachable(to_raft(self.id, node));
        }
    }

    /// A snapshot message was handed to (or dropped by) the peer link.
    pub fn report_snapshot(&mut self, node: NodeId, sent: bool) {
        if let Store::Running(raw) = &mut self.store {
            let status = if sent { SnapshotStatus::Finish } else { SnapshotStatus::Failure };
            raw.report_snapshot(to_raft(self.id, node), status);
        }
    }

    /// One Raft tick, plus leader timers.
    pub fn tick(&mut self, trim_due: bool, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            return;
        }
        self.ask_if_member(env, sink);
        if let Some((ctx, leader)) = &mut self.unsure {
            if let Some(leader) = leader.take() {
                sink.peer.push((from_raft(self.id, leader), PeerMsg::MemberAsk { group: self.id, ctx: *ctx }));
            }
        }
        // Counted in ticks, like a follower's own lease: a paused process
        // only makes the fence last longer.
        self.vote_fence_ticks = self.vote_fence_ticks.saturating_sub(1);
        // Members that lag read a leader's tail; a copy that applies in spare
        // time goes on from its own.
        let short_tail = self.role != StateRole::Leader && !self.follower.as_ref().is_some_and(|f| f.wants_spare_time());
        if let Some(log) = self.raft_log_mut() {
            log.short_tail(short_tail);
            log.tick(sink.now, &mut sink.out);
        }
        // Any other leader heard a voter, and with it another clock.
        let waits_for_clock = !env.clock_checked && self.needs_nobody(env.cfg.voters);
        let Store::Running(raw) = &mut self.store else { return };
        let campaigns = campaigns_now(&raw.raft);
        if !snapshot_waits(&self.waiting) {
            if campaigns
                && (lacks(raw, self.past)
                    || may_lack_voters(raw, self.id, env.routing.members(self.id))
                    || waits_for_clock
                    || persist_waits(raw, &self.waiting))
            {
                // It does not campaign, but time goes on: past raft's lease
                // it votes for another, and no longer counts as led.
                raw.raft.election_elapsed += 1;
            } else {
                if campaigns {
                    raw.raft.lost_tail_removed = asked_besides_voters(&raw.raft);
                }
                self.answered.note(&raw.raft);
                raw.tick();
            }
            if let Some(dc) = self.id.dc().filter(|dc| *dc != env.cfg.dc) {
                if let Some(tries) = standby_waits(raw, &self.tune) {
                    ask_for_leader(self.id, dc, tries, env, sink);
                }
            }
        }
        if !raw.raft.lost_tail {
            // Caught up with a leader (or never guarded): it holds every
            // write it acknowledged. A flag check once it is recorded.
            self.tail_guard_until = None;
            self.unsure = None;
            // Behind the entries that made it whole: a crash that takes some
            // of them then takes the record too, or leaves damage.
            let unwritten = &raw.raft.raft_log.unstable;
            if unwritten.entries.is_empty() && unwritten.snapshot.is_none() {
                raw.mut_store().boot_whole(&mut sink.out);
            }
        } else {
            if self.tail_guard_until == Some(NEVER) && raw.raft.promotable() {
                // Its log has the change that made it a voter, and the
                // leader was gone before it told it the last commit.
                (self.tail_guard_until, self.tail_alone_until) = guard_times(&self.tune, true, sink.now);
            }
            if self.tail_guard_until.is_none() && !raw.raft.lost_tail_may_vote {
                // raft found out by itself: the leader knew of more than
                // this member's log holds.
                warn!(self.log, "ALARM: the disk lost writes it had synced; taking them from the leader"; "group" => self.id.0);
                (self.tail_guard_until, self.tail_alone_until) = guard_times(&self.tune, true, sink.now);
            }
            if let Some(until) = self.tail_guard_until {
                if guard_gives_up(sink.now, until, self.tail_alone_until, raw.raft.lost_tail_peer_seen) {
                    // Its vote counts in full; the rest of the guard (commits only
                    // what a leader verified) holds until it catches up.
                    raw.raft.lost_tail_may_vote = true;
                    self.unsure = None;
                    self.tail_guard_until = None;
                    self.tail_unguarded = self.tail_unguarded.saturating_add(1);
                    warn!(self.log, "member restarted after a power loss votes in full without catching up: writes acked just before a power loss of two members may be lost";
                        "group" => self.id.0, "term" => raw.raft.term, "grace_ms" => self.tune.lost_tail_grace_ms);
                }
            }
            if stops_deferring(sink.now, self.tail_alone_until, self.tune.lost_tail_grace_ms, raw.raft.lost_tail_longer) {
                // It heard of a longer log, yet nothing caught it up for the
                // long timeout, nor since its vote for that log would have
                // counted: that member may be gone for good
                // (vendor/raft-lost-tail-longer-log.md). One that is not is
                // heard of again, and has as long again to win.
                raw.raft.lost_tail_longer = (0, 0);
                self.tail_alone_until = sink.now;
                self.tail_unguarded = self.tail_unguarded.saturating_add(1);
                warn!(self.log, "member restarted after a power loss no longer defers to a longer log that refused it: writes only that member holds may be lost";
                    "group" => self.id.0, "term" => raw.raft.term, "alone_ms" => self.tune.lost_tail_alone_ms);
            }
        }
        hand_over_if_removed(raw);
        self.tell_durable(env, sink);
        self.hand_over_if_unfit(env, sink.now);
        let Store::Running(raw) = &mut self.store else { return };
        if let Some(leader) = self.leader.as_mut() {
            leader.expire_downloads(raw, env, sink);
            if !env.fenced {
                leader.set_disk_full(env.disks.too_full(self.id, raw.raft.prs()));
                leader.tick(raw, trim_due, env, sink);
            }
        }
        self.follower_tick(env, sink);
        if !env.fenced && env.routing.known() {
            self.trim_if_safe(env, sink);
            self.ask_who_loads_alone(sink);
        }
    }

    /// This member's disk is full, or so slow that what the others committed
    /// waits for it (a leader applies only what its own log holds), or its
    /// helper is out of touch: if it leads, it hands over. But for a full disk
    /// not to one that is no better: were all slow, or etcd or S3 away for all,
    /// the group would go round between them.
    fn hand_over_if_unfit(&mut self, env: &Env<'_, E>, now: Mono) {
        let Store::Running(raw) = &mut self.store else { return };
        let log = &raw.raft.raft_log;
        self.disk_wait.tick(log.last_index(), log.persisted);
        let full = env.disks.stops(self.me);
        let slow = log.committed > log.persisted && self.disk_wait.ms(tick_ms(&self.tune)) >= SLOW_LEADER_MS;
        let unfit = env.disks.leaves;
        if now < self.next_hand_over || !(full || slow || unfit) {
            return;
        }
        let Some(to) = env.disks.successor(self.id, &raw.raft, TRANSFER_LAG_MAX) else { return };
        if full || !env.disks.no_better(to) {
            self.next_hand_over = now.plus_ms(HAND_OVER_EVERY_MS);
            info!(self.log, "leadership handed over: this engine's disk is full or slow, or its helper out of touch"; "group" => self.id.0, "to" => to.0, "full" => full, "slow" => slow, "unfit" => unfit);
            raw.transfer_leader(to_raft(self.id, to));
        }
    }

    /// Whether a log write here has waited so long that this engine's disk
    /// is slow.
    pub fn disk_is_slow(&self) -> bool {
        self.disk_wait.ms(tick_ms(&self.tune)) >= SLOW_MS
    }

    /// The leader here cannot load, and the stores do not help it: ask the
    /// voters which one can without them (`crate::handover`).
    fn ask_who_loads_alone(&mut self, sink: &mut Sink<E>) {
        let (Some(leader), Store::Running(raw)) = (&self.leader, &self.store) else { return };
        if !leader.stores_fail(sink.now) || sink.now < self.next_hand_over {
            return;
        }
        self.next_hand_over = sink.now.plus_ms(HAND_OVER_EVERY_MS);
        self.own_files.refused(leader.refused_chain());
        let voters = raw.raft.prs().conf().voters().ids();
        let others = voters.iter().filter(|id| *id != raw.raft.id).map(|id| from_raft(self.id, id));
        sink.peer.extend(others.map(|n| (n, PeerMsg::LoadAsk { group: self.id })));
    }

    /// Nobody tells a member that it was removed: one that hears no leader
    /// for long asks. So does one that joined and was never added, and one
    /// whose create or join step never came again (`awaits_start`).
    fn ask_if_member(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let hears = match &self.store {
            Store::Running(raw) => hears_leader(raw),
            _ => !self.awaits_start,
        };
        // The lone voter of a group leaves only by `Admin::DropGroup`.
        if hears || env.cfg.voters == Voters::ONE {
            self.leave_ask = None;
            self.leave_ask_at = sink.now.plus_ms(LEAVE_ASK_MS);
        } else if sink.now >= self.leave_ask_at {
            let ctx = sink.next_id();
            if let (Some(_), Store::Running(raw)) = (self.leave_ask, &mut self.store) {
                if alone_ahead(&raw.raft)
                    && !lacks(raw, self.past)
                    && !may_lack_voters(raw, self.id, env.routing.members(self.id))
                    && !persist_waits(raw, &self.waiting)
                {
                    let _ = raw.campaign();
                }
            }
            self.leave_ask = Some(ctx);
            self.leave_ask_at = sink.now.plus_ms(LEAVE_ASK_MS);
            ask_if_member(self.id, ctx, env, sink);
        }
    }

    /// The answer to `ask_if_member`: this engine is no member. A leader that
    /// spoke since it asked has added it again.
    fn on_not_member(&mut self, ctx: u64) {
        let heard = matches!(&self.store, Store::Running(raw) if hears_leader(raw));
        if self.leave_ask == Some(ctx) && !heard {
            info!(self.log, "no member of this group any more: removing its files here"; "group" => self.id.0);
            self.leaving = true;
            if let Store::Running(raw) = &self.store {
                let log = &raw.raft.raft_log;
                self.past = self.past.and(Past { last: (log.last_term(), log.last_index()), term: raw.raft.term });
            }
        }
    }

    /// Take the next leader's word for it that it leads (tests).
    #[cfg(test)]
    pub fn trust_leaders(&mut self) {
        self.unsure = None;
    }

    /// A leader's answer that this is no member comes to a question asked
    /// earlier (tests); whether it leaves now.
    #[cfg(test)]
    pub fn answered_no_member(&mut self) -> bool {
        self.leave_ask = Some(1);
        self.on_not_member(1);
        self.leaving
    }

    /// What this engine is to remember as it leaves.
    pub fn past(&self) -> Past {
        self.past
    }

    /// Whether the node is to `close` this member and remove its files.
    pub fn leaving(&self) -> bool {
        self.leaving
    }

    /// The group was restored on another engine, or is about to be on this
    /// one (`Admin::DropGroup`): this member stops at once, whatever it is,
    /// and waits for its `close`. Its files stay.
    pub fn retire(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.leaving = true;
        if let Some(Start::Create(_, admin) | Start::Restore(_, _, admin)) = self.start.take() {
            sink.admin_done(admin, Err("group dropped".into()));
        }
        if let Store::Bootstrapping(..) = self.store {
            if let Store::Bootstrapping(log, admin) = std::mem::replace(&mut self.store, Store::Gone) {
                self.store = Store::Recovering(log);
                sink.admin_done(admin, Err("group dropped".into()));
            }
        }
        self.waiting.clear();
        self.meta_waiting = 0;
        self.soft = None;
        if let Store::Running(raw) = &mut self.store {
            let term = raw.raft.term;
            raw.raft.become_follower(term, raft::INVALID_ID);
        }
        self.on_soft_state(raft::INVALID_ID, StateRole::Follower, env, sink);
        self.fail_read_logs(env.routing.epoch(), sink);
    }

    fn fail_read_logs(&mut self, epoch: plinth_core::MapEpoch, sink: &mut Sink<E>) {
        if self.read_logs.is_empty() {
            return;
        }
        let mut pending: Vec<(u64, ClientRef)> = self.read_logs.drain().map(|(req, (c, _))| (req, c)).collect();
        pending.sort_unstable_by_key(|(req, _)| *req);
        for (_, c) in pending {
            sink.replies.push((c, error_reply::<E>(CoreError::Moved { epoch })));
        }
    }

    /// Add to `times` what this group tells of the time, on an engine of
    /// one-voter groups: it leads each of them.
    pub fn tell_times(&self, times: &mut GroupTimes) {
        if self.leaving || self.awaits_start {
            return;
        }
        match self.leader.as_ref().filter(|l| !l.loading()) {
            Some(leader) => leader.tell_times(times),
            None => times.loading = true,
        }
    }

    /// Whether this member is the only voter of a rescued group.
    pub fn needs_nobody(&self, voters: Voters) -> bool {
        voters != Voters::ONE && self.raft_log().is_some_and(RaftLog::is_alone)
    }

    /// Close a member that is `leaving`. False while its log still has a file
    /// operation under way: call again at the next tick.
    pub fn close(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        self.fail_read_logs(env.routing.epoch(), sink);
        self.drop_follower("this engine left the group", false, None, env, sink);
        if let Some(f) = self.copy_to_end.take() {
            f.abandon(None, env, sink);
        }
        self.raft_log_mut().is_none_or(|log| log.close(&mut sink.out))
    }

    /// Abandon a follower copy deferred by `lower_lost_commit` before any new
    /// follower or leader copy can be built for this group.
    fn abandon_copy_to_end(&mut self, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some(f) = self.copy_to_end.take() {
            warn!(self.log, "follower copy dropped"; "group" => self.id.0, "why" => "it applied entries the leader lacks");
            f.abandon(hint, env, sink);
            E::cache_drop_group(env.cache, self.id);
        }
    }

    // ----- the follower copy --------------------------------------------

    /// The follower copy's tick: its timeouts, and whether it may stay.
    /// A copy that failed, or whose process is short of memory, is dropped;
    /// one dropped earlier is built again once its wait is over.
    fn follower_tick(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let hint = self.leader_hint();
        self.abandon_copy_to_end(hint, env, sink);
        self.follow_applied_mode(env, sink);
        if let (Some(f), Store::Running(raw)) = (self.follower.as_mut(), &mut self.store) {
            f.follower_tick(hint, raw, env, sink);
            let broken = f.take_broken();
            let give_up_ns = self.tune.follower_give_up_ms.saturating_mul(1_000_000);
            let fresh = f.fresh(sink.now, env.cfg.tune.admission_budget_ms.saturating_mul(1_000_000));
            if let Some(why) = broken {
                self.drop_follower(&why, true, hint, env, sink);
            } else if env.memory != MemoryLevel::Normal {
                self.drop_follower("process memory above its normal level", true, hint, env, sink);
            } else if env.cfg.read_only && silent(raw, &self.tune) {
                self.drop_follower("no word from a leader", true, hint, env, sink);
            } else if f.gives_up(sink.now, give_up_ns) {
                self.give_up_follower(hint, env, sink);
            } else if !self.may_follow(env) {
                // The copy's place moved (`spare_holder`).
                self.update_follower(env, sink);
            } else {
                self.note_fresh(fresh, sink.now);
            }
            return;
        }
        if sink.now >= self.rebuild_at && self.may_follow(env) {
            self.update_follower(env, sink);
        }
    }

    /// The copy is fresh (or not) at `now`: fresh for `REBUILD_RESET_MS`
    /// in a row resets the rebuild wait.
    fn note_fresh(&mut self, fresh: bool, now: Mono) {
        self.fresh_since = fresh_run(self.fresh_since, fresh, now);
        if resets_rebuild_wait(self.fresh_since, now) {
            self.rebuild_wait_ms = 0;
        }
    }

    /// Drop a spare copy too far behind: a longer wait, then built again
    /// only from spare time.
    fn give_up_follower(&mut self, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        self.drop_follower("too far behind for spare time", false, hint, env, sink);
        self.rebuild_wait_ms = give_up_wait_ms(self.rebuild_wait_ms, self.tune.follower_give_up_ms);
        self.rebuild_at = sink.now.plus_ms(self.rebuild_wait_ms);
        self.rebuild_gated = true;
        self.stats.follower_give_ups += 1;
    }

    /// Whether this member keeps a follower copy: it is a read replica,
    /// or the group's followers apply and it is a voter that does not lead
    /// (other learners keep the log only); the engine's units never leave
    /// RAM, and its process has memory to spare.
    fn may_follow(&self, env: &Env<'_, E>) -> bool {
        if self.leaving {
            return false;
        }
        let Store::Running(raw) = &self.store else { return false };
        let voter = raw.raft.prs().conf().voters().contains(to_raft(self.id, self.me));
        let replica = self.is_replica(env) && !silent(raw, &self.tune);
        let copies = replica || (self.follow_mode != FollowerApply::Off && voter && !env.cfg.read_only && self.holds_copy(raw));
        copies
            && !Leader::<E>::evicting()
            && self.leader.is_none()
            && self.copy_to_end.is_none()
            && raw.raft.state != StateRole::Leader
            && !env.fenced
            && env.memory == MemoryLevel::Normal
    }

    /// Whether this voter is where the group keeps follower copies: any
    /// voter in step (`Full`); with spare time only the one
    /// `spare_holder` names. With no leader known, a copy stays as it is.
    fn holds_copy(&self, raw: &Raw) -> bool {
        if self.follow_mode != FollowerApply::Spare {
            return true;
        }
        match self.spare_copy_at(raw) {
            Some((_, copy)) => copy == self.me,
            None => self.follower.is_some(),
        }
    }

    /// The leader and the voter that keeps the spare copy, if a leader is
    /// known.
    fn spare_copy_at(&self, raw: &Raw) -> Option<(NodeId, NodeId)> {
        let leader = self.leader_hint()?;
        let voters = raw.raft.prs().conf().voters().ids();
        let copy = plinth_core::config::spare_holder(self.id, voters.iter().map(|id| from_raft(self.id, id)), leader)?;
        Some((leader, copy))
    }

    /// A read this follower cannot serve because another voter keeps the
    /// group's one spare copy: `NoCopy`, naming it, so the client sends
    /// the group's reads there and to the leader.
    fn no_copy(&self, raw: &Raw) -> Option<CoreError> {
        if self.follow_mode != FollowerApply::Spare || self.follower.is_some() || raw.raft.state == StateRole::Leader {
            return None;
        }
        let (leader, copy) = self.spare_copy_at(raw)?;
        (copy != self.me).then_some(CoreError::NoCopy { leader, copy })
    }

    /// True if this member is one of the group's read replicas: a learner
    /// on a read-only engine (which holds nothing else).
    fn is_replica(&self, env: &Env<'_, E>) -> bool {
        env.cfg.read_only && self.is_learner()
    }

    /// True if this member is a learner of the group.
    fn is_learner(&self) -> bool {
        let Store::Running(raw) = &self.store else { return false };
        raw.raft.prs().conf().learners().contains(&to_raft(self.id, self.me))
    }

    /// True if `to` is one of the group's read replicas: a learner in this
    /// member's DC (`replicas_of`).
    pub fn replica_peer(&self, to: NodeId) -> bool {
        let Store::Running(raw) = &self.store else { return false };
        to.dc() == self.me.dc() && raw.raft.prs().conf().learners().contains(&to_raft(self.id, to))
    }

    /// True if a Raft message of `kind` to `to` waits for the next replica
    /// flush (`Peers::hold_raft`): the appends to a read replica. Its
    /// answers go at once: with `skip_bcast_commit` the commit rides on the
    /// leader's next append, which an answer brings, and a replica removed
    /// from the group learns its removal only so (the leader drops its
    /// progress once it applies the change).
    pub fn holds(&self, to: NodeId, kind: MessageType) -> bool {
        kind == MessageType::MsgAppend && self.replica_peer(to)
    }

    /// How the copy applies: a read replica in step (it has its own
    /// engine), a follower as the group's setting says.
    fn copy_mode(&self, env: &Env<'_, E>) -> FollowerApply {
        if self.is_replica(env) {
            FollowerApply::Full
        } else {
            self.follow_mode
        }
    }

    /// Build, keep, retune or drop the follower copy to match the setting
    /// and this member's role.
    fn update_follower(&mut self, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let hint = self.leader_hint();
        self.abandon_copy_to_end(hint, env, sink);
        if !self.may_follow(env) {
            self.drop_follower("followers keep the log only here", false, hint, env, sink);
            return;
        }
        let mode = self.copy_mode(env);
        if let Some(f) = self.follower.as_mut() {
            f.set_mode(mode);
            return;
        }
        if sink.now < self.rebuild_at || self.gated(env) {
            return;
        }
        let Store::Running(raw) = &self.store else { return };
        // The read cache follows the copy's apply from its first entry.
        E::cache_drop_group(env.cache, self.id);
        let committed = raw.raft.raft_log.committed;
        let mut f = Leader::follower(self.id, committed, self.copy_mode(env), env, self.log.clone(), sink);
        if env.routing.known() {
            f.set_map(env.routing.epoch(), env.routing.owned_by(self.id));
        }
        self.follower = Some(Box::new(f));
        self.follower_since = sink.now;
        self.rebuild_gated = false;
    }

    /// Drop the follower copy: its reads go to `hint`. `backoff`: it could
    /// not keep up or failed, so the next one waits (`REBUILD_WAIT_MIN_MS`).
    fn drop_follower(&mut self, why: &str, backoff: bool, hint: Option<NodeId>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        let Some(f) = self.follower.take() else { return };
        warn!(self.log, "follower copy dropped"; "group" => self.id.0, "why" => why);
        f.abandon(hint, env, sink);
        E::cache_drop_group(env.cache, self.id);
        self.fresh_since = None;
        if backoff {
            self.rebuild_wait_ms = (self.rebuild_wait_ms * 2).clamp(REBUILD_WAIT_MIN_MS, REBUILD_WAIT_MAX_MS);
            self.rebuild_at = sink.now.plus_ms(self.rebuild_wait_ms);
        }
    }

    /// A follower-read message (`PeerMsg::ReadAsk`, `ReadAnswer`,
    /// `ReadRefused`, `Follow`, and the question of membership with its
    /// answers) from `from`, whatever this member's role.
    pub fn on_follower_msg(&mut self, from: NodeId, msg: PeerFrame<E>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            return;
        }
        match msg {
            PeerMsg::Member { ctx, term, .. } => return self.on_member(ctx, term, sink),
            PeerMsg::NotMember { ctx, .. } => return self.on_not_member(ctx),
            PeerMsg::LoadAsk { group } => return self.own_files.asked(group, from, sink),
            PeerMsg::LoadsAlone { .. } => return self.on_loads_alone(from, env.disks, sink.now),
            _ => {}
        }
        let hint = self.leader_hint();
        let Store::Running(raw) = &mut self.store else { return };
        let from_leader = |term: u64, raw: &Raw| to_raft(self.id, from) == self.leader_id && term == raw.raft.term;
        match msg {
            PeerMsg::ReadAsk { group, ctx } => match self.leader.as_mut() {
                Some(l) if !env.fenced && env.routing.known() && reads_here(raw.raft.prs(), self.id, self.me.dc(), from) => l.on_ask(from, ctx, raw, sink),
                _ => sink.peer.push((from, PeerMsg::ReadRefused { group, ctx, hint })),
            },
            PeerMsg::MemberAsk { ctx, .. } => {
                let term = raw.raft.term;
                let Some(l) = self.leader.as_mut().filter(|l| !env.fenced && raw.raft.state == StateRole::Leader && l.term() == term) else { return };
                let known = self.member_asks.iter().position(|a| (a.0, a.1) == (from, ctx)).unwrap_or_else(|| {
                    self.member_asks.retain(|a| a.0 != from);
                    self.member_asks.push((from, ctx, term));
                    self.member_asks.len() - 1
                });
                let elected_since = self.member_asks.get(known).is_some_and(|a| a.2 < term);
                l.on_member_ask(from, ctx, elected_since, raw, sink);
            }
            PeerMsg::ReadAnswer { ctx, term, index, time, .. } => {
                // Only a fresh index from this term's leader counts.
                if !from_leader(term, raw) {
                    return;
                }
                let Some(f) = self.follower.as_mut() else { return };
                // The leader committed `index` in its term: learn it now
                // rather than with the next append (as raft's own
                // `MsgReadIndexResp` does). Not while the log may lack a
                // tail it acknowledged (lost-tail rule 2).
                if !raw.raft.lost_tail {
                    raw.raft.raft_log.maybe_commit(index, term);
                }
                // The leader's entry at `index` is of its term. Another one
                // committed here is a write it lacks (periodic sync, a
                // window the others lost), which this copy may hold: it
                // answers nothing before the leader's log is here.
                let log = &raw.raft.raft_log;
                if index <= log.committed && log.term(index).ok() != Some(term) {
                    f.on_refused(ctx, hint, sink);
                    return;
                }
                f.on_answer(ctx, index, time, raw, env, sink);
            }
            PeerMsg::ReadRefused { ctx, hint: theirs, .. } => {
                if let Some(f) = self.follower.as_mut() {
                    f.on_refused(ctx, theirs.or(hint), sink);
                }
            }
            PeerMsg::Follow { term, mode, durable, .. } => {
                if !from_leader(term, raw) {
                    return;
                }
                if mode != self.follow_mode || self.follower.is_none() {
                    self.follow_mode = mode;
                    self.update_follower(env, sink);
                }
                if let Some(f) = self.follower.as_mut() {
                    f.set_quorum_mark(term, durable);
                    if mode != FollowerApply::Off {
                        f.note_follow(term, sink.now);
                    }
                }
            }
            _ => {}
        }
    }

    /// `from` can lead without the stores: it does, if this leader still
    /// cannot.
    fn on_loads_alone(&mut self, from: NodeId, disks: &Disks, now: Mono) {
        let (Some(leader), Store::Running(raw)) = (&self.leader, &mut self.store) else { return };
        let free = raw.raft.lead_transferee.is_none() && !disks.stops(from);
        if leader.stores_fail(now) && free && transfer_check(raw, self.id, from).is_ok() {
            info!(self.log, "leadership handed over: the stores do not give what this member needs to load"; "group" => self.id.0, "to" => from.0);
            raw.transfer_leader(to_raft(self.id, from));
        }
    }

    /// The listing of this member's snapshots for a leader that cannot load.
    fn on_own_files(&mut self, result: Result<Vec<String>, IoError>, sink: &mut Sink<E>) {
        let Store::Running(raw) = &self.store else { return };
        let needed = LogIndex(raw.store().first_index().unwrap_or(1).saturating_sub(1));
        if let Some(leader) = self.own_files.on_listed(self.id, result, needed) {
            sink.peer.push((leader, PeerMsg::LoadsAlone { group: self.id }));
        }
    }

    /// The engine fenced itself: refuse waiting reads and abandon any
    /// unproposed open batch so buffered writes get `NotReady` instead of
    /// firing a batch timer while fenced or stranding after the fence ends.
    pub fn on_fence(&mut self, sink: &mut Sink<E>) {
        if let Some(leader) = self.leader.as_mut() {
            leader.refuse_reads(&CoreError::NotReady, None, sink);
            leader.refuse_open_batch(sink);
        }
    }

    /// A batch timer or other group timer.
    pub fn on_timer(&mut self, seq: u64, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &mut self.store) {
            leader.on_batch_timer(seq, raw, env, sink);
        }
    }

    /// True if `seq` is the timer of this leader's open batch.
    pub fn is_batch_timer(&self, seq: u64) -> bool {
        self.leader.as_ref().is_some_and(|l| l.is_batch_timer(seq))
    }

    /// A file completion with this group's token (not the log's).
    pub fn on_io(&mut self, input: Input, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        let input = match input {
            Input::Listed { token, result } if self.own_files.owns(token.seq) => {
                self.on_own_files(result, sink);
                return true;
            }
            input => input,
        };
        match (self.leader.as_mut().or(self.follower.as_deref_mut()), &mut self.store) {
            (Some(leader), Store::Running(raw)) => leader.on_io(input, raw, env, sink),
            _ => false,
        }
    }

    /// Reads came free for a job of `lane` this group's leader queued:
    /// start it, or answer it if it is too old. True if it was answered.
    pub fn start_queued_read(&mut self, lane: Lane, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        match (self.leader.as_mut().or(self.follower.as_deref_mut()), &mut self.store) {
            (Some(leader), Store::Running(raw)) => leader.start_queued_read(lane, raw, env, sink),
            _ => false,
        }
    }

    /// A helper fetch finished.
    pub fn on_fetched(&mut self, request: u64, result: Result<String, String>, covers: Option<LogIndex>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        match (self.leader.as_mut().or(self.follower.as_deref_mut()), &mut self.store) {
            (Some(leader), Store::Running(raw)) => leader.on_fetched(request, result, covers, raw, env, sink),
            _ => false,
        }
    }

    /// A file reads of this group waited for came, or did not
    /// (`Downloads::ended`).
    pub fn on_downloaded(&mut self, path: &str, copy: &Result<String, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut().or(self.follower.as_deref_mut()), &mut self.store) {
            leader.on_downloaded(path, copy, raw, env, sink);
        }
    }

    /// Hand leadership over, if this member leads and another can: a file it
    /// needs is damaged here, and the store has no copy of it.
    pub fn hand_over(&mut self, disks: &Disks) {
        let Store::Running(raw) = &mut self.store else { return };
        if let Some(to) = disks.successor(self.id, &raw.raft, TRANSFER_LAG_MAX) {
            info!(self.log, "leadership handed over: a file here is damaged"; "group" => self.id.0, "to" => to.0);
            raw.transfer_leader(to_raft(self.id, to));
        }
    }

    /// One part of a `ReadFeed` (`crate::feed`) for this group's leader:
    /// `Some` if answered at once, else it ends in `sink.feed_done`.
    pub fn feed_part(&mut self, part: crate::feed::PartOf, from: &plinth_core::feed::FeedFrom, budget: usize, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> Option<crate::feed::PartOut> {
        let hint = self.leader_hint();
        let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &self.store) else { return Some(crate::feed::PartOut::NotLeader(hint)) };
        if raw.raft.state != StateRole::Leader {
            return Some(crate::feed::PartOut::NotLeader(hint));
        }
        // A record of this group under a newer term was applied by a newer
        // leader: this one is deposed (cut off, it has not heard yet) and
        // cannot judge the position, so the reader goes elsewhere.
        if from.pos.group == self.id && from.pos.last.term > raw.raft.term {
            return Some(crate::feed::PartOut::NotLeader(None));
        }
        // Out of the log's range it answers 0, which no record holds.
        let log = &raw.raft.raft_log;
        leader.feed_ask(part, from, budget, |i| log.term(i.0).ok(), env, sink)
    }

    /// `CoreRequest::FeedInfo` for this group: its leader's info, or the
    /// leader known here if this replica does not lead (or is not serving
    /// yet).
    pub fn feed_info(&self, dc: plinth_core::DcId) -> Result<plinth_core::feed::FeedInfo, Option<NodeId>> {
        self.leads()?;
        self.leader.as_ref().and_then(|l| l.feed_info(dc)).ok_or(None)
    }

    /// True if this group's leader serves the feed positions of `group`:
    /// its own, or those of a group it was restored from.
    pub fn feeds_for(&self, group: GroupId) -> bool {
        self.leader.as_ref().is_some_and(|l| l.feed_serves(group))
    }

    /// `ToEngine::NextSegment` for this group's leader. True if it was ours.
    pub fn on_next_segment(&mut self, request: u64, result: Result<Option<LogIndex>, String>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        self.leader.as_mut().is_some_and(|l| l.on_next_segment(request, result, env, sink))
    }

    /// A client write or read for this group.
    pub fn client_request(&mut self, c: ClientRef, req: E::Request, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some(CoreRequestRef::ReadLog { after, max_bytes, .. }) = req.core() {
            self.read_log(c, after, max_bytes, env, sink);
            return;
        }
        let hint = self.leader_hint();
        let running = self.is_running();
        // Computed before borrowing the store mutably.
        let no_copy = match &self.store {
            Store::Running(raw) if self.leader.is_none() && !E::cost(&req).write => self.no_copy(raw),
            _ => None,
        };
        if let (None, Some(f)) = (&self.leader, self.follower.as_mut()) {
            if !E::cost(&req).write {
                f.follower_read(c, req, hint, env, sink);
                return;
            }
        }
        let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &mut self.store) else {
            let err = match no_copy {
                Some(e) => e,
                None if running => CoreError::NotLeader { hint },
                None => CoreError::NotReady,
            };
            sink.replies.push((c, error_reply::<E>(err)));
            return;
        };
        if E::cost(&req).write {
            leader.client_write(c, req, raw, env, sink)
        } else {
            leader.client_read(c, req, raw, env, sink)
        }
    }

    /// Periodic sync: a syncfs is being issued after this log's writes.
    /// The last index written, and its entry's term, are durable once it
    /// lands (`durable_landed`).
    pub fn written_mark(&mut self) -> Option<DurableMark> {
        self.sync_noted = false;
        let Store::Running(raw) = &self.store else { return None };
        let index = raw.raft.raft_log.persisted;
        let term = raw.raft.raft_log.term(index).ok()?;
        Some(DurableMark { group: self.id, index, term })
    }

    /// The syncfs that covered `mark` (`written_mark`) landed. Returns the
    /// node of the group's leader to report it to, if another node leads
    /// and this member votes.
    pub fn durable_landed(&mut self, mark: DurableMark) -> Option<NodeId> {
        self.durable = (mark.index, mark.term);
        self.report_to()
    }

    /// The node to report this member's durable index to: the group's
    /// leader, if another node leads it and this member votes (the
    /// quorum-durable index counts voters only, `DurableMarks::mark`).
    fn report_to(&self) -> Option<NodeId> {
        let voter = self.role == StateRole::Follower && !self.is_learner();
        (self.leader_id != 0 && self.leader_id != to_raft(self.id, self.me) && voter).then(|| from_raft(self.id, self.leader_id))
    }

    /// This member's durable index, for a report to `node` sent again
    /// once the link to it reconnects (a report lost with the link would
    /// otherwise wait for the group's next write).
    pub fn durable_for(&self, node: NodeId, sync_on_commit: bool) -> Option<DurableMark> {
        self.durable_mark(sync_on_commit).filter(|_| self.report_to() == Some(node))
    }

    /// How far this member's log is on disk. On an engine that syncs on
    /// commit that is all it acknowledges; also what an earlier process
    /// did, once it has caught up after a power loss.
    fn durable_mark(&self, sync_on_commit: bool) -> Option<DurableMark> {
        let Store::Running(raw) = &self.store else { return None };
        let (index, term) = if sync_on_commit { (u64::MAX, raw.raft.term) } else { self.durable };
        let known = if sync_on_commit { !raw.raft.lost_tail } else { index > 0 };
        known.then_some(DurableMark { group: self.id, index, term })
    }

    /// Tell each leader and term how far this member's log is on disk. The
    /// engine may sync otherwise than before (`Leader::sync_changed`) or
    /// have ended before a report, and an idle group or `sync_on_commit`
    /// follower writes nothing that would bring a periodic syncfs report.
    fn tell_durable(&mut self, env: &Env<'_, E>, sink: &mut Sink<E>) {
        let Store::Running(raw) = &self.store else { return };
        let (Some(leader), Some(mark)) = (self.report_to(), self.durable_mark(env.cfg.sync_on_commit)) else { return };
        let target = (leader, raw.raft.term);
        if self.told_durable == Some(target) {
            return;
        }
        self.told_durable = Some(target);
        sink.peer.push((leader, PeerMsg::Durable { marks: vec![mark] }));
    }

    /// The engine of `node` syncs otherwise than before.
    pub fn sync_changed(&mut self, node: NodeId, periodic: bool) {
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut(), &self.store) {
            leader.sync_changed(node, periodic, raw);
        }
    }

    /// Follower `from` reported its log durable up to `index` (of `term`).
    pub fn on_durable(&mut self, from: NodeId, index: u64, term: u64) {
        if let Some(leader) = self.leader.as_mut() {
            leader.on_durable(from, index, term);
        }
    }

    pub fn on_peer(&mut self, from: NodeId, msg: PeerFrame<E>, env: &mut Env<'_, E>, sink: &mut Sink<E>) -> bool {
        match (self.leader.as_mut(), &mut self.store) {
            (Some(leader), Store::Running(raw)) => {
                leader.on_peer(from, msg, raw, env, sink);
                true
            }
            _ => false,
        }
    }

    // ----- change stream ------------------------------------------------

    /// Answer the committed entries after `after`. One this member has not
    /// applied yet may still come to it: nothing new, for now. One it has
    /// applied with another term is of a history the group lost.
    fn read_log(&mut self, c: ClientRef, after: FeedMark, max_bytes: u32, env: &Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            sink.replies.push((c, error_reply::<E>(CoreError::Moved { epoch: env.routing.epoch() })));
            return;
        }
        let hint = self.leader_hint();
        let Store::Running(raw) = &mut self.store else {
            sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
            return;
        };
        let learner = raw.raft.prs().conf().learners().contains(&to_raft(self.id, self.me));
        if learner {
            sink.replies.push((c, error_reply::<E>(CoreError::NotLeader { hint })));
            return;
        }
        let here = after.index.0 > self.raft_applied || raw.store().term(after.index.0).is_ok_and(|t| t == after.term);
        if !here || after.index.0 >= self.raft_applied {
            let last = if here { after } else { log_start(raw.store()) };
            sink.replies.push((c, answer_reply::<E>(Ok(CoreAnswer::Log { entries: Vec::new(), last, trimmed: !here }))));
            return;
        }
        let from = LogIndex(after.index.0 + 1);
        let max = usize::try_from(max_bytes).unwrap_or(usize::MAX).min(CLIENT_FRAME_MAX - READ_LOG_SLACK);
        let to = LogIndex(self.raft_applied + 1);
        if let Some(entries) = raw.store().committed_in_ram(from, to, max) {
            sink.replies.push((c, answer_reply::<E>(Ok(log_reply(after, entries)))));
            return;
        }
        if self.read_logs.len() >= READ_LOGS_MAX {
            self.stats.refused.add(Refusal::ReadLogs);
            sink.replies.push((c, error_reply::<E>(crate::admission::retry(self.tune.admission_budget_ms))));
            return;
        }
        let request = sink.next_id();
        raw.mut_store().read_committed(request, from, to, max, &mut sink.out);
        self.read_logs.insert(request, (c, after));
    }

    fn log_read_done(&mut self, request: u64, entries: Vec<Entry>, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if let Some((c, after)) = self.read_logs.remove(&request) {
            if env.fenced {
                sink.replies.push((c, error_reply::<E>(CoreError::NotReady)));
                return;
            }
            if self.leaving {
                sink.replies.push((c, error_reply::<E>(CoreError::Moved { epoch: env.routing.epoch() })));
                return;
            }
            // Trimmed while the disk was read.
            let reply = if entries.is_empty() {
                CoreAnswer::Log { entries: Vec::new(), last: self.raft_log().map_or(after, log_start), trimmed: true }
            } else {
                log_reply(after, entries)
            };
            sink.replies.push((c, answer_reply::<E>(Ok(reply))));
            return;
        }
        if self.leaving {
            return;
        }
        // A snapshot from the leader replaced the log a follower copy was
        // reading (it was cut off past a trim): the copy starts again from
        // the stored chain. Only a leader's own log missing is fatal.
        if entries.is_empty() && self.leader.is_none() && self.follower.as_ref().is_some_and(|f| f.reads_log(request)) {
            self.drop_follower("a snapshot replaced the log it was reading", true, self.leader_hint(), env, sink);
            return;
        }
        if let (Some(leader), Store::Running(raw)) = (self.leader.as_mut().or(self.follower.as_deref_mut()), &mut self.store) {
            leader.on_log_read(request, entries, raw, env, sink);
        }
    }

    // ----- admin --------------------------------------------------------

    /// `ChangeMembers`, `TransferLeader`, or a leader step. Every step is
    /// idempotent: a repeat of a step already in effect answers `Ok`.
    pub fn admin(&mut self, admin: Admin, env: &mut Env<'_, E>, sink: &mut Sink<E>) {
        if self.leaving {
            sink.admin_done(admin, Err("group is leaving".into()));
            return;
        }
        let Store::Running(raw) = &mut self.store else {
            sink.admin_done(admin, Err("group is starting".into()));
            return;
        };
        match &admin {
            Admin::ChangeMembers { voters, learners, .. } => {
                if raw.raft.state != StateRole::Leader {
                    sink.admin_done(admin.clone(), Err("not leader".into()));
                    return;
                }
                if let Err(why) = keeps_leader(env.cfg.voters, self.me, voters) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if let Err(why) = members_fit(env.cfg.voters, voters.len(), learners.len(), raw.raft.prs().conf().voters().ids().iter().count()) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if let Err(why) = valid_members(self.id, voters, learners) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if raw.raft.has_pending_conf() {
                    sink.admin_done(admin.clone(), Err("a configuration change is pending; retry".into()));
                    return;
                }
                let current = raw.raft.prs().conf().to_conf_state();
                let behind = new_voters_behind(raw, self.id, voters);
                if let Err(why) = self.answered.keep_a_quorum(&raw.raft, self.id, voters, &behind) {
                    sink.admin_done(admin.clone(), Err(why));
                    return;
                }
                if let Some(first) = behind.first() {
                    let why = format!("node {} is a learner until it holds the log; retry", first.0);
                    let nodes = |ids: &[u64]| ids.iter().map(|id| from_raft(self.id, *id)).collect::<Vec<_>>();
                    let cc = member_change(self.id, &current, &nodes(&current.voters), &[nodes(&current.learners), behind].concat());
                    let changed = !cc.changes.is_empty();
                    let added = if changed { raw.propose_conf_change(Vec::new(), cc) } else { Ok(()) };
                    if changed && added.is_ok() {
                        if let Some(leader) = self.leader.as_mut() {
                            leader.on_conf_proposed();
                        }
                    }
                    sink.admin_done(admin, Err(added.map_or_else(|e| e.to_string(), |()| why)));
                    return;
                }
                let cc = member_change(self.id, &current, voters, learners);
                let before = raw.raft.raft_log.last_index();
                let changed = !cc.changes.is_empty();
                // Nothing to change: an empty entry. These are the members
                // applied here, but this log may hold a change of them not
                // applied yet, or another member may lead by now: answered
                // once an entry of this leadership is committed.
                let proposed = if changed { raw.propose_conf_change(Vec::new(), cc) } else { raw.propose(Vec::new(), Vec::new()) };
                match proposed {
                    Ok(()) if raw.raft.raft_log.last_index() > before => {
                        if changed {
                            if let Some(leader) = self.leader.as_mut() {
                                leader.on_conf_proposed();
                            }
                        }
                        self.conf_waiters.insert(raw.raft.raft_log.last_index(), admin);
                    }
                    Ok(()) => sink.admin_done(admin, Err("proposal dropped".into())),
                    Err(e) => sink.admin_done(admin, Err(e.to_string())),
                }
            }
            Admin::TransferLeader { to, .. } => {
                let id = to_raft(self.id, *to);
                let other = id != raw.raft.id;
                let fit = || match (self.answered.lacks(&raw.raft, id), other && env.disks.is_slow(*to), other && env.disks.is_unfit(*to)) {
                    (true, ..) => Err(format!("no answer from node {} lately: is it up?", to.0)),
                    (_, true, _) => Err(format!("the disk of node {} is slow", to.0)),
                    (.., true) => Err(format!("the helper of node {} is out of touch with etcd or S3", to.0)),
                    _ => Ok(()),
                };
                let result = transfer_check(raw, self.id, *to).and_then(|()| fit());
                if result.is_ok() && id != raw.raft.id && raw.raft.lead_transferee != Some(id) {
                    raw.transfer_leader(id);
                }
                sink.admin_done(admin, result);
            }
            _ => match (self.leader.as_mut(), &mut self.store) {
                (Some(leader), Store::Running(raw)) => leader.admin(admin, raw, env, sink),
                _ => sink.admin_done(admin, Err("not leader".into())),
            },
        }
    }

    // ----- status -------------------------------------------------------

    /// This member's status line.
    pub fn status(&self) -> GroupStatus {
        let first = self.raft_log().and_then(|l| l.first_index().ok()).unwrap_or(1);
        let (role, term, commit, learner) = match &self.store {
            Store::Running(raw) => {
                let learner = raw.raft.prs().conf().learners().contains(&to_raft(self.id, self.me));
                let role = match raw.raft.state {
                    StateRole::Leader => Role::Leader,
                    _ if !hears_leader(raw) => Role::NoLeader,
                    _ if learner => Role::Learner,
                    _ => Role::Keeper,
                };
                (role, raw.raft.term, raw.raft.raft_log.committed, learner_match(raw, self.id, self.me.dc()))
            }
            _ => (Role::Keeper, 0, 0, None),
        };
        GroupStatus {
            group: self.id,
            role,
            term,
            commit: LogIndex(commit),
            applied: self.leader.as_ref().or(self.follower.as_deref()).map_or(LogIndex(0), |l| l.applied()),
            first_index: LogIndex(first),
            learner_match: learner,
            // Raft can make this member leader while the node handles an
            // input; the leader itself is built on the turn's settle. Until
            // then it cannot serve or take admin steps: report it loading.
            loading: self.leader.as_ref().map_or(!self.is_running() || role == Role::Leader, |l| l.loading()),
            // Filled by `take_status` (they reset or cost a walk).
            load: 0,
            hot: Vec::new(),
            keep_warm: Vec::new(),
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: self.leader.as_ref().is_some_and(|l| l.trim_stopped()),
            state_bytes: self.leader.as_ref().or(self.follower.as_deref()).map_or(0, |l| l.state_bytes()),
            tail_guard: self.tail_guard_until.is_some(),
            tail_unguarded: self.tail_unguarded(),
            applies: self.follower.is_some(),
            replicas: self.leader.as_ref().map_or(0, |l| l.replicas_setting()),
            members: self.told_members(),
            frozen: vec![],
            strays: vec![],
        }
    }

    /// `GroupStatus::members`.
    fn told_members(&self) -> Option<Members> {
        let Store::Running(raw) = &self.store else { return None };
        let settled = raw.raft.state == StateRole::Leader && !raw.raft.has_pending_conf();
        // A log cut at damage may lack the newest change.
        if !settled && (hears_leader(raw) || raw.raft.raft_log.store.is_cut()) {
            return None;
        }
        let conf = raw.raft.prs().conf().to_conf_state();
        let nodes = |ids: &[u64]| {
            let mut nodes: Vec<NodeId> = ids.iter().map(|id| from_raft(self.id, *id)).collect();
            nodes.sort_unstable();
            nodes
        };
        conf.voters_outgoing.is_empty().then(|| Members { voters: nodes(&conf.voters), learners: nodes(&conf.learners) })
    }

    /// `status` for the helper, once per status interval: on the leader
    /// also the load since the last call (which resets it), the hottest
    /// vshards, the warm segments the local archive must keep and the GC
    /// parts (warm floor; dead block files at a slower cadence, and while
    /// there is `dead_room`: `Leader::gc_status`).
    pub fn take_status(&mut self, now: Mono, wall_ms: u64, dead_room: &mut usize, warm_room: &mut usize) -> GroupStatus {
        let mut st = self.status();
        if let Some(l) = self.leader.as_mut() {
            let (load, hot) = l.take_load();
            st.load = load;
            st.hot = hot;
            l.gc_status(now, wall_ms, dead_room, warm_room, &mut st);
            st.snap_floor = l.snap_floor();
            st.snap_whole = l.whole_snapshot();
            st.frozen = l.frozen_units();
            st.strays = l.strays();
        }
        st
    }

    /// True once the leader side is built (tests).
    #[cfg(test)]
    pub fn leader_built(&self) -> bool {
        self.leader.is_some()
    }

    /// The follower copy holds at most `bytes` of handed entries (tests).
    #[cfg(test)]
    pub fn set_copy_handed_max(&mut self, bytes: usize) -> bool {
        self.follower.as_mut().map(|f| f.set_handed_max(bytes)).is_some()
    }

    /// Spare copies given up and rebuilt since the counters were last
    /// taken, without taking them (tests and simulations).
    pub fn copy_give_ups(&self) -> (u64, u64) {
        (self.stats.follower_give_ups, self.stats.follower_rebuilds)
    }

    /// When the follower copy was last built (tests).
    #[cfg(test)]
    pub fn copy_built_at(&self) -> Mono {
        self.follower_since
    }

    /// This member's raft (tests).
    #[cfg(test)]
    pub fn raft(&self) -> Option<&raft::Raft<RaftLog>> {
        let Store::Running(raw) = &self.store else { return None };
        Some(&raw.raft)
    }

    /// [`Self::raft`], to set when it campaigns.
    #[cfg(test)]
    pub fn raft_mut(&mut self) -> Option<&mut raft::Raft<RaftLog>> {
        let Store::Running(raw) = &mut self.store else { return None };
        Some(&mut raw.raft)
    }

    /// The last index of this member's log (tests).
    #[cfg(test)]
    pub fn last_index(&self) -> Option<u64> {
        let Store::Running(raw) = &self.store else { return None };
        Some(raw.raft.raft_log.last_index())
    }

    /// Bytes of log this member keeps in RAM (tests).
    #[cfg(test)]
    pub fn log_ram(&self) -> usize {
        self.raft_log().map_or(0, RaftLog::ram_bytes)
    }

    /// Log chunks its leader read from disk for apply (tests).
    #[cfg(test)]
    pub fn log_reads(&self) -> u32 {
        self.leader.as_ref().map_or(0, |l| l.log_reads())
    }

    /// Whether its leader holds a chunk of the log read ahead (tests).
    #[cfg(test)]
    pub fn has_read_ahead(&self) -> bool {
        self.leader.as_ref().is_some_and(|l| l.has_read_ahead())
    }

    /// The first index of this member's log (tests).
    #[cfg(test)]
    pub fn first_index(&self) -> Option<u64> {
        let Store::Running(raw) = &self.store else { return None };
        Some(raw.raft.raft_log.first_index())
    }

    /// The quorum-durable index the follower copy was told (tests).
    #[cfg(test)]
    pub fn copy_quorum_mark(&self) -> Option<u64> {
        let term = self.raft()?.term;
        self.follower.as_ref().and_then(|f| f.quorum_mark(term))
    }

    /// The leader side, if built.
    pub(crate) fn leader_side(&self) -> Option<&Leader<E>> {
        self.leader.as_ref()
    }

    /// The follower copy, if built (tests).
    #[cfg(test)]
    pub(crate) fn follower_side(&self) -> Option<&Leader<E>> {
        self.follower.as_deref()
    }

    /// This member's Raft role.
    pub fn role(&self) -> StateRole {
        self.role
    }

    /// Counters since the last call (the leader's included), then reset.
    pub fn take_stats(&mut self) -> GroupStats {
        let mut s = std::mem::take(&mut self.stats);
        if let Some(l) = self.leader.as_mut().or(self.follower.as_deref_mut()) {
            s.merge(&l.take_stats());
        }
        s
    }

    /// `Leader::debug_deliveries` of this group's leader, if it leads.
    pub fn debug_deliveries(&self) -> usize {
        self.leader.as_ref().map_or(0, |l| l.debug_deliveries())
    }

    /// Busy delivery streams of this member's leader, and its raft view of
    /// the peers; what the next vote depends on, if it hears no leader (for
    /// simulation traces).
    pub fn debug_streams(&self) -> Vec<String> {
        let mut out = self.leader.as_ref().map_or_else(Vec::new, |l| l.debug_streams());
        if let (Some(_), Store::Running(raw)) = (&self.leader, &self.store) {
            out.push(raft_view(raw));
        }
        if let Store::Running(raw) = &self.store {
            if !hears_leader(raw) {
                out.push(vote_view(raw, self.past.last));
            }
        }
        out
    }

    /// `Leader::debug_evict` of this group's leader, if it leads.
    pub fn debug_evict(&mut self) -> (u64, u64, u64) {
        self.leader.as_mut().map_or((0, 0, 0), |l| l.debug_evict())
    }

    /// Vshards served as leader (for simulation checkers).
    pub fn serving(&self) -> Vec<plinth_core::VShardId> {
        self.leader.as_ref().map_or_else(Vec::new, |l| l.serving_vshards())
    }

    /// Whether it holds `v` in any status, if it serves as leader (for the
    /// simulator's movers).
    pub fn holds_vshard(&self, v: plinth_core::VShardId) -> Option<bool> {
        self.leader.as_ref().and_then(|l| l.holds_vshard(v))
    }

    /// `GroupStatus::tail_unguarded`: guard expiries, plus elections won
    /// with the votes of members that may have lost acknowledged writes.
    fn tail_unguarded(&self) -> u32 {
        let wins = match &self.store {
            Store::Running(raw) => raw.raft.lost_tail_weak_wins,
            _ => 0,
        };
        self.tail_unguarded.saturating_add(u32::try_from(wins).unwrap_or(u32::MAX))
    }

    /// For simulation checkers: this member's Raft view, or None before
    /// Raft runs.
    pub fn debug_raft(&self) -> Option<RaftView> {
        let Store::Running(raw) = &self.store else { return None };
        let r = &raw.raft;
        Some(RaftView {
            leader: r.state == StateRole::Leader,
            term: r.term,
            commit: r.raft_log.committed,
            last_index: r.raft_log.last_index(),
            unguarded: self.tail_unguarded(),
            voter: r.promotable(),
            guarded: r.lost_tail || r.raft_log.persisted < r.raft_log.committed,
            time: self.leader.as_ref().or(self.follower.as_deref()).map_or(LogTime(0), |l| l.applied_time()),
        })
    }

    /// For simulation checkers: the term of the entry at `index`, if this
    /// member's log still holds it.
    pub fn debug_term(&self, index: u64) -> Option<u64> {
        let Store::Running(raw) = &self.store else { return None };
        raw.raft.raft_log.term(index).ok().filter(|_| index >= raw.raft.raft_log.first_index())
    }
}

/// A member's Raft state, for simulation checkers (`Group::debug_raft`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaftView {
    /// It leads its term.
    pub leader: bool,
    /// Current term.
    pub term: u64,
    /// Commit index.
    pub commit: u64,
    /// Last log index.
    pub last_index: u64,
    /// `GroupStatus::tail_unguarded`.
    pub unguarded: u32,
    /// A voter of the configuration it applied.
    pub voter: bool,
    /// It may lack entries it acknowledged: it lost power or its log was
    /// damaged, and it has not caught up with a leader since
    /// (vendor/raft-lost-tail.md) or has not all of that on its disk yet.
    pub guarded: bool,
    /// The time of the last batch it applied; 0 on a member that applies
    /// none.
    pub time: LogTime,
}

/// The initial configuration of new group `group`, in raft ids.
pub(crate) fn conf_state(group: GroupId, voters: &[NodeId], learners: &[NodeId]) -> ConfState {
    ConfState {
        voters: to_raft_all(group, voters),
        learners: to_raft_all(group, learners),
        ..Default::default()
    }
}

/// What this member's votes and elections depend on, for traces. `past`: how
/// far its log went when it left the group before.
fn vote_view(raw: &Raw, past: (u64, u64)) -> String {
    let (r, log) = (&raw.raft, &raw.raft.raft_log);
    let guard = if r.lost_tail { "guards its lost tail" } else { "whole" };
    format!(
        "no leader: {:?} in term {}, voted for {}, log {} to {} (term {}), commit {}, conf {:?}, {guard} (cut {}, votes in full {}, longer log {:?}, asks {:?} too), past {past:?}",
        r.state,
        r.term,
        r.vote,
        log.first_index(),
        log.last_index(),
        log.last_term(),
        log.committed,
        r.prs().conf().to_conf_state(),
        raw.store().is_cut(),
        r.lost_tail_may_vote,
        r.lost_tail_longer,
        r.lost_tail_removed
    )
}

/// A leader's raft view for traces: commit, log bounds, the marker it
/// serves lagging peers (index, term, configuration), the configuration
/// and each peer's progress.
fn raft_view(raw: &Raw) -> String {
    let log = &raw.raft.raft_log;
    let marker = raw.store().snapshot(0, 0).ok().and_then(|s| s.metadata).map(|m| (m.index, m.term, m.conf_state));
    let mut peers: Vec<String> = raw
        .raft
        .prs()
        .iter()
        .map(|(id, p)| {
            format!(
                "{}: {:?} matched {} next {} pending snapshot {} active {} paused {}",
                id, p.state, p.matched, p.next_idx, p.pending_snapshot, p.recent_active, p.paused
            )
        })
        .collect();
    peers.sort();
    format!(
        "raft commit {}, log [{}, {}], marker {:?}, conf {:?}, peers [{}]",
        log.committed,
        log.first_index(),
        log.last_index(),
        marker,
        raw.raft.prs().conf().to_conf_state(),
        peers.join("; ")
    )
}

/// raft leaves a leader that its configuration no longer lists as a voter
/// leading (its TODO in `post_conf_change`): it drops every proposal while
/// its heartbeats keep the voters from electing anyone, so the group stops
/// for good. The proposer refuses such a change at the proposer, but a removed
/// member that restarts without its removal (sim seed 5000081: periodic
/// sync, it was down while the others committed it) can still win an
/// election and then commit its own removal as leader. It hands leadership
/// to the most caught-up voter; `tick` calls this again once raft gives up
/// on a transfer. Returns the voter asked.
pub(crate) fn hand_over_if_removed<S: Storage>(raw: &mut RawNode<S>) -> Option<u64> {
    let me = raw.raft.id;
    let prs = raw.raft.prs();
    if raw.raft.state != StateRole::Leader || prs.conf().voters().contains(me) || raw.raft.lead_transferee.is_some() {
        return None;
    }
    let voters = prs.conf().voters();
    let (to, _) = prs
        .iter()
        .filter(|(id, _)| **id != me && voters.contains(**id))
        .max_by_key(|(id, p)| (p.matched, std::cmp::Reverse(**id)))?;
    let to = *to;
    raw.transfer_leader(to);
    Some(to)
}

/// The members that answered this leader between raft's last two quorum
/// checks. raft forgets who did (`recent_active`) at each check, so just after
/// one it alone would call every member silent.
#[derive(Default)]
struct Answered {
    term: u64,
    members: Vec<u64>,
}

impl Answered {
    /// Before a tick: keep what raft forgets in it.
    fn note<S: Storage>(&mut self, raft: &raft::Raft<S>) {
        if raft.state != StateRole::Leader || raft.election_elapsed + 1 < raft.election_timeout() {
            return;
        }
        self.term = raft.term;
        self.members.clear();
        self.members.extend(raft.prs().iter().filter(|(_, p)| p.recent_active).map(|(id, _)| *id));
    }

    /// Whether member `id` answered this leader within the last one or two
    /// election timeouts.
    fn has<S: Storage>(&self, raft: &raft::Raft<S>, id: u64) -> bool {
        let before = self.term == raft.term && self.members.contains(&id);
        id == raft.id || before || raft.prs().get(id).is_some_and(|p| p.recent_active)
    }

    /// Whether member `id` is known to be silent: a leader just elected heard
    /// nobody yet, and may hand over all the same.
    fn lacks<S: Storage>(&self, raft: &raft::Raft<S>, id: u64) -> bool {
        self.term == raft.term && !self.has(raft, id)
    }

    /// Refuse `voters` in place of the voters `group` has if most of them would
    /// not be there: the change is committed by those that leave too, and
    /// nothing after it. Those `behind` are on their way in: they are asked
    /// for once they have the log.
    fn keep_a_quorum<S: Storage>(&self, raft: &raft::Raft<S>, group: GroupId, voters: &[NodeId], behind: &[NodeId]) -> Result<(), String> {
        let now = raft.prs().conf().voters().ids();
        if voters.len() == now.iter().count() && voters.iter().all(|v| now.contains(to_raft(group, *v))) {
            return Ok(());
        }
        let silent: Vec<String> = voters.iter().filter(|v| !behind.contains(v) && !self.has(raft, to_raft(group, **v))).map(|v| v.0.to_string()).collect();
        if (voters.len() - silent.len()) * 2 > voters.len() {
            return Ok(());
        }
        Err(format!("no answer from node {} lately: with these voters the group could not go on; keep those that are up", silent.join(", ")))
    }
}

/// A member change must keep the leader `me` a
/// voter. raft leaves a removed or demoted leader leading (its TODO in
/// `post_conf_change`): it drops every proposal while its heartbeats keep
/// the others from electing anyone, so writes stop. The operator transfers
/// leadership first, then changes the members. A 1-voter group has nobody to
/// transfer it to.
fn keeps_leader(cfg: Voters, me: NodeId, voters: &[NodeId]) -> Result<(), String> {
    match voters.contains(&me) {
        true => Ok(()),
        false if cfg == Voters::ONE => Err(format!("node {} is this group's one voter and must stay it; move the group's vshards to a group on another engine", me.0)),
        false => Err(format!("node {} leads this group and must stay a voter; transfer leadership first", me.0)),
    }
}

/// The new ones of `voters` that do not hold the log yet. They are learners
/// first: as voters they could not help to commit, and their votes are weak.
fn new_voters_behind(raw: &Raw, group: GroupId, voters: &[NodeId]) -> Vec<NodeId> {
    let prs = raw.raft.prs();
    let last = raw.raft.raft_log.last_index();
    let behind = |v: &&NodeId| {
        let id = to_raft(group, **v);
        !prs.conf().voters().contains(id) && prs.get(id).is_none_or(|p| p.matched == 0 || p.matched + TRANSFER_LAG_MAX < last)
    };
    voters.iter().filter(behind).copied().collect()
}

/// Why an engine set back to one voter per group does not start with a group
/// that has more members: the others may have writes it lacks.
fn more_than_one(voters: usize, learners: usize) -> String {
    format!(
        "its log says {voters} voters and {learners} learners, and this engine runs voters = 1: \
         set voters = 3 again, as a group with more than one copy does not go back to one"
    )
}

/// How a cluster with one voter per group gets more copies.
pub(crate) const TO_THREE: &str = "for more copies have three servers, set voters = 3 on every engine and restart one after the other: the planner then makes them";

/// Whether a group with `voters` voters and `learners` learners fits an
/// engine configured with `cfg` voters per group (`had`: the voters it has
/// before the change; 0: it is being created). A new 3-voter group has
/// three, and no change drops one to a single voter (a member change passes
/// through two or four); only a group made for one voter, or restored from
/// its last copy, has one, until its first new copy became a voter. On an
/// engine for one it has one voter and no learners: no replication.
pub(crate) fn members_fit(cfg: Voters, voters: usize, learners: usize, had: usize) -> Result<(), String> {
    if cfg == Voters::ONE {
        if voters == 1 && learners == 0 {
            return Ok(());
        }
        return Err(format!("this engine runs voters = 1: a group has one voter and no learners, not {voters} and {learners}; {TO_THREE}"));
    }
    match (had, voters) {
        (0, 3) | (1.., 2..) | (1, 1) => Ok(()),
        (0, _) => Err(format!("this engine runs voters = 3: a new group has 3 voters, not {voters}; a cluster of one server runs voters = 1")),
        _ => Err(format!("this engine runs voters = 3: a group keeps at least 2 voters, not {voters}")),
    }
}

/// A `ConfChangeV2` from `current` to the wanted voters and learners.
/// raft picks the simple protocol for one change and joint consensus (left
/// automatically) for more.
pub(crate) fn member_change(group: GroupId, current: &ConfState, voters: &[NodeId], learners: &[NodeId]) -> ConfChangeV2 {
    let single = |t: ConfChangeType, n: u64| new_conf_change_single(n, t);
    let (want_v, want_l) = (to_raft_all(group, voters), to_raft_all(group, learners));
    let mut cc = ConfChangeV2 { transition: ConfChangeTransition::Auto as i32, ..Default::default() };
    for v in &want_v {
        if !current.voters.contains(v) {
            cc.changes.push(single(ConfChangeType::AddNode, *v));
        }
    }
    for l in &want_l {
        if !current.learners.contains(l) && !want_v.contains(l) {
            cc.changes.push(single(ConfChangeType::AddLearnerNode, *l));
        }
    }
    let mut old: Vec<u64> = current.voters.iter().chain(current.learners.iter()).copied().collect();
    old.sort_unstable();
    old.dedup();
    for o in old {
        if !want_v.contains(&o) && !want_l.contains(&o) {
            cc.changes.push(single(ConfChangeType::RemoveNode, o));
        }
    }
    cc
}

/// Sim seed 1555: a member that applied its own removal
/// (or demotion to learner) may hold entries the voters lost in power
/// losses, the change itself included. raft never lets it campaign, and the voters lacking them must
/// not win without them: the group stalls, or loses them once their guard
/// gives up. A vote request from a voter whose log is behind this one
/// shows they still count it as a member and lack its entries: it
/// campaigns (in its own configuration), so that it can hand them on and
/// then hand leadership over (`hand_over_if_removed`). Not one that knows no
/// voters: with none to ask, raft lets it win.
pub(crate) fn removed_and_ahead<S: Storage>(raft: &raft::Raft<S>, m: &RaftMessage) -> bool {
    let log = &raft.raft_log;
    plain_vote(m) && !raft.promotable() && knows_voters(raft) && (m.log_term, m.index) < (log.last_term(), log.last_index())
}

/// Sim seed 102600981: no leader spoke to this member for long, or answered
/// its question, and raft never lets it campaign: it was removed, or is a
/// learner. The voters may not be able to either: one forgot the group, and
/// another does not know yet that it is a voter. This one may hold what they
/// lack: it campaigns, as in [`removed_and_ahead`]. Voters that hear a leader
/// refuse it (pre-vote).
fn alone_ahead<S: Storage>(raft: &raft::Raft<S>) -> bool {
    !raft.promotable() && !raft.lost_tail && knows_voters(raft)
}

fn knows_voters<S: Storage>(raft: &raft::Raft<S>) -> bool {
    !raft.prs().conf().to_conf_state().voters.is_empty()
}

/// Sim seed 723: after an allowed loss (two members lost a committed entry
/// in one power loss, the guard gave up) the leader holds another entry at an
/// index this member committed. Only lower commit when `m` will immediately
/// replace the conflicting entry (`MsgAppend` whose `m.index` matches this log
/// and whose first entry conflicts at or below `committed`, or `MsgSnapshot`
/// that `restore` will accept); a mismatching probe is rejected by raft
/// (`vendor/raft-compacted-conflict.md`) without lowering `applied` below
/// `RamTail::first_index()`.
pub(crate) fn lost_commit_at<S: Storage>(raft: &raft::Raft<S>, m: &RaftMessage) -> Option<u64> {
    if m.term < raft.term {
        return None;
    }
    let log = &raft.raft_log;
    match m.get_msg_type() {
        MessageType::MsgAppend => {
            // An empty probe or a new suffix cannot replace a committed
            // entry. Consult the log only for a possible overlap.
            let e = m.entries.first()?;
            if e.index > log.committed || e.index != m.index.checked_add(1)? {
                return None;
            }
            if e.index < log.first_index() || !log.match_term(m.index, m.log_term) {
                return None;
            }
            log.term(e.index).is_ok_and(|mine| mine != e.term).then_some(e.index)
        }
        MessageType::MsgSnapshot => {
            let committed = log.committed;
            let meta = m.get_snapshot().get_metadata();
            let cs = meta.get_conf_state();
            let listed = cs.voters.contains(&raft.id)
                || cs.learners.contains(&raft.id)
                || cs.voters_outgoing.contains(&raft.id);
            if !listed || meta.index > committed {
                return None;
            }
            let first = log.first_index();
            let base = first.saturating_sub(1);
            if meta.index >= first {
                log.term(meta.index).is_ok_and(|mine| mine != meta.term).then_some(meta.index)
            } else if meta.index == base && committed >= first {
                log.term(base).is_ok_and(|mine| mine != meta.term).then_some(first)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Sim seed 1460: raft counts a member by the
/// configuration it applied, so the old quorum may commit an entry with
/// the help of a member a change in the log removes (a leader counting it
/// while the removal is pending, or that member leading while it holds its
/// removal unapplied). A voter of the new configuration that held the
/// entry can lose it to one power loss and keep the change, and then every
/// voter of the new configuration may lack it. So the lost-tail guard's
/// "every voter granted" also needs the members the newest change removed,
/// while the log keeps the configuration before it (CONTRACT:
/// vendor/raft-lost-tail.md adds `raft.lost_tail_removed`, rule 8).
fn removed_by_newest_change(log: &RaftLog) -> Vec<u64> {
    log.newest_change().map(|(before, after)| removed_voters(before, after)).unwrap_or_default()
}

/// Whether the unapplied tail of `log` holds a change that adds a voter (or
/// cannot be read).
fn adds_voter(log: &RaftLog) -> bool {
    let (from, to) = (log.applied().0 + 1, log.last_index().unwrap_or(0) + 1);
    let from = from.max(log.first_index().unwrap_or(1));
    from < to && log.entries(from, to, None, GetEntriesContext::empty(false)).map_or(true, |tail| added_voters(&tail).next().is_some())
}

/// The voters the changes in `entries` add.
fn added_voters(entries: &[Entry]) -> impl Iterator<Item = u64> + '_ {
    let changes = entries.iter().filter(|e| e.get_entry_type() == EntryType::EntryConfChangeV2);
    let changes = changes.filter_map(|e| ConfChangeV2::decode(&e.data[..]).ok()).flat_map(|cc| cc.changes);
    changes.filter(|c| c.get_change_type() == ConfChangeType::AddNode).map(|c| c.node_id)
}

/// The non-joint voter set of `cs`: its outgoing voters while in a joint
/// configuration (the configuration before the change started), or its
/// voters otherwise.
fn base_voters(cs: &ConfState) -> &[u64] {
    if cs.voters_outgoing.is_empty() { &cs.voters } else { &cs.voters_outgoing }
}

/// Whether `named` matches the voter set `voters` (ignoring order).
fn same_voters(group: GroupId, named: &[NodeId], voters: &[u64]) -> bool {
    if voters.is_empty() {
        return false;
    }
    let mut a: Vec<u64> = named.iter().map(|n| to_raft(group, *n)).collect();
    let mut b: Vec<u64> = voters.to_vec();
    a.sort_unstable();
    a.dedup();
    b.sort_unstable();
    b.dedup();
    a == b
}

/// Whether `named` matches this cut log's current applied configuration or the
/// configuration immediately before its newest applied change (so `named` is
/// no newer than the cut log — e.g. stale etcd state after a planner crash
/// between `ChangeMembers` and recording). Never consults
/// `raft.lost_tail_removed`, which may also hold unapplied `AddNode`s.
fn named_not_newer(raw: &Raw, group: GroupId, named: &[NodeId]) -> bool {
    let cur = raw.raft.prs().conf().to_conf_state();
    if same_voters(group, named, base_voters(&cur)) {
        return true;
    }
    raw.store().newest_change().is_some_and(|(before, _)| same_voters(group, named, base_voters(before)))
}

/// The log was cut at damage, and what it lost may have added or removed
/// voters: `named`, the voters in etcd, is not known yet (`named.is_empty()`),
/// or does not match an applied configuration known to this cut log — in
/// either case, campaigning in our obsolete configuration is unsafe even past
/// `lost_tail_alone_ms`. When `named` matches our current or pre-newest-change
/// applied configuration, a lone-voter prefix (`is_alone()`, e.g. a rescued
/// group) still waits while the lost-tail guard waits or defers to a longer
/// log (sim seeds 731605751, 828500349).
fn may_lack_voters(raw: &Raw, group: GroupId, named: &[NodeId]) -> bool {
    let (r, log) = (&raw.raft, &raw.raft.raft_log);
    if !(r.lost_tail && raw.store().is_cut()) {
        return false;
    }
    if named.is_empty() || !named_not_newer(raw, group, named) {
        return true;
    }
    let waits = !r.lost_tail_may_vote || (log.last_term(), log.last_index()) < r.lost_tail_longer;
    waits && raw.store().is_alone()
}

/// Symmetric vote guard for a member whose log was cut at damage: even when
/// cut-log members do not campaign, an uncut removed voter still holding the
/// pre-cut configuration can campaign and win with their votes beside the new
/// voters (`named`, sim seed 828500349).
/// - While `named` is not known yet (`named.is_empty()`), refuse votes so
///   uncut removed voters cannot win if helpers/etcd are unreachable past
///   `election_ms`.
/// - If the cut log lost even its first configuration (`voters` empty), allow
///   guarded votes when `me` is in `named`; when `named` excludes `me`, only
///   allow `cand` in `named` (immediately if `cand` is the sole named voter,
///   or once the lost-tail guard expires when `named` may be stale after a
///   planner crash).
/// - If `named` matches this cut log's current or pre-newest-change applied
///   configuration (`named_not_newer`), `named` is no newer than the cut log
///   (it may be stale after a planner crash between `ChangeMembers` and
///   recording), so allow guarded votes.
/// - Otherwise `named` is strictly newer than the cut log: refuse all votes if
///   `named` excludes `me`, and refuse old voters (from our applied voters or
///   `removed_by_newest_change`) excluded from `named`.
fn may_not_vote_for(raw: &Raw, group: GroupId, me: NodeId, cand: NodeId, named: &[NodeId]) -> bool {
    let r = &raw.raft;
    if !(r.lost_tail && raw.store().is_cut()) {
        return false;
    }
    if named.is_empty() {
        return true;
    }
    let voters = r.prs().conf().voters();
    if voters.ids().is_empty() {
        if named.contains(&me) {
            return false;
        }
        if !named.contains(&cand) {
            return true;
        }
        return !r.lost_tail_may_vote && named.len() > 1;
    }
    if named_not_newer(raw, group, named) {
        return false;
    }
    if !named.contains(&me) {
        return true;
    }
    let removed = removed_by_newest_change(raw.store());
    let old_voter = |id: u64| voters.contains(id) || removed.contains(&id);
    !named.contains(&cand) && old_voter(to_raft(group, cand))
}

/// The next tick makes this member campaign, if raft lets it.
fn campaigns_now<S: Storage>(raft: &raft::Raft<S>) -> bool {
    raft.state != StateRole::Leader && raft.election_elapsed + 1 >= raft.randomized_election_timeout()
}

/// Who a campaign asks besides the voters, if only weak votes win it: the
/// members the newest change removed, and the voters a change in the log adds
/// that is not applied here. That change may have committed unheard: the
/// leader then committed entries with the help of the voter added, which
/// alone holds them once the leader lost them to a power loss.
fn asked_besides_voters(raft: &raft::Raft<RaftLog>) -> Vec<u64> {
    let log = &raft.raft_log;
    let mut ids = removed_by_newest_change(raft.store());
    let unapplied = log.slice(log.applied + 1, log.last_index() + 1, None, GetEntriesContext::empty(false)).unwrap_or_default();
    for id in added_voters(&unapplied) {
        if !raft.prs().conf().voters().contains(id) {
            ids.push(id);
        }
    }
    ids
}

/// The voters (incoming or outgoing) of `before` that `after` no longer
/// lists as voters, ascending.
pub(crate) fn removed_voters(before: &ConfState, after: &ConfState) -> Vec<u64> {
    let voter = |c: &ConfState, id: u64| c.voters.contains(&id) || c.voters_outgoing.contains(&id);
    let mut ids: Vec<u64> = before.voters.iter().chain(&before.voters_outgoing).copied().filter(|&id| !voter(after, id)).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Only these requests can use the named voters in `on_raft_message`,
/// including the checks for a removed member handing its log on.
pub(super) fn vote_request(m: &RaftMessage) -> bool {
    matches!(m.get_msg_type(), MessageType::MsgRequestVote | MessageType::MsgRequestPreVote)
}

/// A vote or pre-vote request not sent for a leadership transfer (raft
/// marks those with `CAMPAIGN_TRANSFER` and lets them through its lease).
fn plain_vote(m: &RaftMessage) -> bool {
    vote_request(m) && m.context != raft::CAMPAIGN_TRANSFER
}

/// Whether a Ready changes what must be durable before a follower answers
/// anything: its term or vote (`hard` holds the last ones) or a snapshot.
fn meta_change(hs: Option<&HardState>, snapshot: bool, hard: (u64, u64)) -> bool {
    snapshot || hs.is_some_and(|h| (h.term, h.vote) != hard)
}

/// Move a follower's heartbeat responses out of `msgs` into the sink, the
/// other messages keeping their order. A heartbeat appends nothing
/// and, at an unchanged term, changes only the commit index, which raft
/// never needs durable; the leader takes the answer as a ReadIndex ack and
/// a liveness sign, never as a match index. So it need not wait for the
/// log write of the Ready it came in (an fsync, ~14 ms).
fn send_heartbeat_responses(group: GroupId, msgs: &mut Vec<RaftMessage>, sink: &mut IoSink) {
    let mut i = 0;
    while i < msgs.len() {
        if msgs[i].get_msg_type() == MessageType::MsgHeartbeatResponse {
            sink.raft.push((group, msgs.remove(i)));
        } else {
            i += 1;
        }
    }
}

/// Keep at most one small buffer per group between batches. A later
/// Ready may already be filling the next buffer when a reply is released.
fn reuse_messages(target: &mut Vec<RaftMessage>, spare: Vec<RaftMessage>) {
    if target.capacity() == 0 && (1..=4).contains(&spare.capacity()) && spare.is_empty() {
        *target = spare;
    }
}

/// A `ReadLog` reply from raw entries: batches only, in order.
fn log_reply<C: LogCmd + Wire>(after: FeedMark, entries: Vec<Entry>) -> CoreAnswer<C> {
    let mut last = after;
    let mut out: Vec<(LogIndex, Batch<C>)> = Vec::new();
    for e in entries {
        last = FeedMark { index: LogIndex(e.index), term: e.term };
        if e.get_entry_type() != EntryType::EntryNormal || e.data.is_empty() {
            continue;
        }
        if let Ok(EntryData::Batch(mut b)) = from_bytes::<EntryData<C>>(&e.data) {
            // Commands the change stream hides (side data)
            // leave; the batch stays, so a consumer still sees every index.
            b.cmds.retain(|c| c.in_change_stream());
            out.push((LogIndex(e.index), b));
        }
    }
    CoreAnswer::Log { entries: out, last, trimmed: false }
}

/// The entry before the first one that `log` still has.
fn log_start(log: &impl Storage) -> FeedMark {
    let index = log.first_index().map_or(0, |first| first.saturating_sub(1));
    FeedMark { index: LogIndex(index), term: log.term(index).unwrap_or(0) }
}

/// Until when a member guards its lost tail (`tail_guard_until`,
/// `tail_alone_until`). One that knows that it lost writes (its log was cut,
/// or the leader knew of more) waits for the members that hold them as long as
/// if it were alone. Two members back from a power loss, which most likely lost
/// nothing, go on without the third much sooner.
fn guard_times(tune: &Tune, lost: bool, now: Mono) -> (Option<Mono>, Mono) {
    let alone = now.plus_ms(tune.lost_tail_alone_ms);
    (Some(if lost { alone } else { now.plus_ms(tune.lost_tail_grace_ms) }), alone)
}

/// A member that lost its tail stops waiting to catch up and votes in full:
/// past `until` once another member that lost its tail answered it (two
/// power losses: waiting longer may never end), else only past
/// `alone_until` (the members holding the writes it lost may only be away).
fn guard_gives_up(now: Mono, until: Mono, alone_until: Mono, peer_seen: bool) -> bool {
    now >= until && (peer_seen || now >= alone_until)
}

/// A member that lost its tail stops deferring to a longer log it heard of
/// (`raft.lost_tail_longer`) `grace_ms` after the long timeout ran out. Not at
/// once: from then on its vote counts in full, and whoever holds that log
/// needs the time to ask for it.
fn stops_deferring(now: Mono, alone_until: Mono, grace_ms: u64, longer: (u64, u64)) -> bool {
    longer != (0, 0) && now >= alone_until.plus_ms(grace_ms)
}

/// Since when a copy has been fresh without a break, after it was (not)
/// `fresh` at `now`.
fn fresh_run(since: Option<Mono>, fresh: bool, now: Mono) -> Option<Mono> {
    fresh.then(|| since.unwrap_or(now))
}

/// A copy fresh since `since` has been so long enough at `now` to reset
/// the rebuild wait.
fn resets_rebuild_wait(since: Option<Mono>, now: Mono) -> bool {
    since.is_some_and(|s| now.since(s) >= REBUILD_RESET_MS * 1_000_000)
}

/// The wait before a given-up spare copy is built again, after `prev`:
/// doubled, from `GIVE_UP_WAIT_MIN` up to `GIVE_UP_WAIT_MAX` times the
/// give-up age `give_up_ms`.
fn give_up_wait_ms(prev: u64, give_up_ms: u64) -> u64 {
    let (min, max) = (give_up_ms.saturating_mul(GIVE_UP_WAIT_MIN), give_up_ms.saturating_mul(GIVE_UP_WAIT_MAX));
    prev.saturating_mul(2).clamp(min, max.max(min))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_give_up_waits_a_minute_then_doubles_up_to_ten() {
        let give_up = Tune::default().follower_give_up_ms;
        let waits: Vec<u64> = std::iter::successors(Some(give_up_wait_ms(0, give_up)), |w| Some(give_up_wait_ms(*w, give_up))).take(6).collect();
        assert_eq!(waits, vec![60_000, 120_000, 240_000, 480_000, 600_000, 600_000]);
        // After another kind of drop's short wait, a give-up still waits a minute.
        assert_eq!(give_up_wait_ms(REBUILD_WAIT_MIN_MS, give_up), 60_000);
        // A shorter give-up (simulations) waits as much shorter.
        assert_eq!(give_up_wait_ms(0, 3_000), 6_000);
        assert_eq!(give_up_wait_ms(1 << 40, 3_000), 60_000);
    }

    #[test]
    fn only_a_minute_fresh_in_a_row_resets_the_rebuild_wait() {
        let s = |n: u64| Mono(n * 1_000_000_000);
        let mut since = None;
        for t in 0..59 {
            since = fresh_run(since, true, s(t));
            assert!(!resets_rebuild_wait(since, s(t)), "at {t} s");
        }
        // A break starts the run again: its life does not count.
        since = fresh_run(since, false, s(59));
        assert_eq!(since, None);
        since = fresh_run(since, true, s(60));
        assert!(!resets_rebuild_wait(since, s(119)));
        assert!(resets_rebuild_wait(fresh_run(since, true, s(120)), s(120)));
    }

    #[test]
    fn a_longer_log_is_deferred_to_until_a_while_after_the_long_timeout() {
        let alone = Mono(600);
        assert!(!stops_deferring(alone, alone, 1, (2, 9)), "its vote counts only now");
        assert!(!stops_deferring(Mono(1_000_599), alone, 1, (2, 9)));
        assert!(stops_deferring(Mono(1_000_600), alone, 1, (2, 9)));
        assert!(!stops_deferring(Mono(9_000_000), alone, 1, (0, 0)), "it heard of no longer log");
    }

    #[test]
    fn a_lone_lost_tail_waits_for_the_long_timeout() {
        let (until, alone) = (Mono(10), Mono(600));
        assert!(!guard_gives_up(Mono(9), until, alone, true), "inside the grace");
        assert!(guard_gives_up(Mono(10), until, alone, true), "another member lost its tail too");
        assert!(!guard_gives_up(Mono(10), until, alone, false), "alone: the others may only be away");
        assert!(guard_gives_up(Mono(600), until, alone, false));
    }

    use plinth_core::cmd::{CoreCmd, CoreCmdRef, DeliverySpan, LogCmd, Slice};
    use plinth_kvtest::KvCmd;
    use plinth_wire::{DecodeError, Reader};

    /// A log command: a core one, or one the engine keeps out of the
    /// change stream.
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Cmd {
        Core(CoreCmd),
        Hidden,
    }

    impl From<CoreCmd> for Cmd {
        fn from(c: CoreCmd) -> Self {
            Cmd::Core(c)
        }
    }

    /// Tag of `Cmd::Hidden`, clear of the core commands' tags.
    const HIDDEN: u8 = 200;

    impl Wire for Cmd {
        fn encode(&self, out: &mut Vec<u8>) {
            match self {
                Cmd::Core(c) => plinth_wire::put_core_cmd(out, c.by_ref()),
                Cmd::Hidden => out.push(HIDDEN),
            }
        }
        fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
            match r.u8()? {
                HIDDEN => Ok(Cmd::Hidden),
                tag => match plinth_wire::get_core_cmd(tag, r) {
                    Some(c) => Ok(Cmd::Core(c?)),
                    None => Err(DecodeError::BadTag { what: "Cmd", tag }),
                },
            }
        }
    }

    impl LogCmd for Cmd {
        fn core(&self) -> Option<CoreCmdRef<'_>> {
            match self {
                Cmd::Core(c) => Some(c.by_ref()),
                Cmd::Hidden => None,
            }
        }
        fn in_change_stream(&self) -> bool {
            *self != Cmd::Hidden
        }
        fn delivery(&self) -> Option<DeliverySpan> {
            None
        }
        fn set_delivery_acked(&mut self, _: plinth_core::StreamSeq) {}
    }

    #[test]
    fn the_change_stream_drops_hidden_commands_but_keeps_their_batches() {
        let hidden = Cmd::Hidden;
        let plain = Cmd::Core(CoreCmd::Slice(Slice { close: true }));
        let entry = |index: u64, cmds: Vec<Cmd>| Entry { index, term: 7, data: to_bytes(&EntryData::Batch(Batch { time: LogTime(1), cmds })).into(), ..Default::default() };
        let reply = log_reply(FeedMark { index: LogIndex(3), term: 6 }, vec![entry(4, vec![hidden.clone(), plain.clone()]), entry(5, vec![hidden])]);
        let want = vec![
            (LogIndex(4), Batch { time: LogTime(1), cmds: vec![plain] }),
            (LogIndex(5), Batch { time: LogTime(1), cmds: vec![] }),
        ];
        assert_eq!(reply, CoreAnswer::Log { entries: want, last: FeedMark { index: LogIndex(5), term: 7 }, trimmed: false });
    }

    #[test]
    fn trim_tag_differs_from_batch_tag() {
        let batch = to_bytes(&EntryData::Batch(Batch::<KvCmd> { time: LogTime(1), cmds: vec![] }));
        assert_ne!(trim_tag::<KvCmd>(), batch.get(1).copied());
        assert!(trim_tag::<KvCmd>().is_some());
    }

    #[test]
    fn config_is_valid_and_seeded_per_group() {
        let tune = Tune::default();
        let a = raft_config(NodeId(1), GroupId(1), 7, &tune, 0);
        let b = raft_config(NodeId(1), GroupId(2), 7, &tune, 0);
        assert!(a.validate().is_ok());
        assert!(a.pre_vote && a.check_quorum);
        assert_eq!(a.read_only_option, ReadOnlyOption::Safe);
        assert_eq!(a.heartbeat_tick, 2);
        assert_eq!(a.election_tick, 12);
        assert_ne!(a.election_seed, b.election_seed);
        assert!(a.skip_bcast_commit, "commit rides on the next append");
    }

    #[test]
    fn transfer_goes_only_to_a_close_voter() {
        let ok = ok_view();
        assert_eq!(ok.check(NodeId(2), 2), Ok(()));
        let edge = TransferView { matched: Some(5_000 - TRANSFER_LAG_MAX), ..ok };
        assert_eq!(edge.check(NodeId(2), 2), Ok(()));
        let behind = TransferView { matched: Some(5_000 - TRANSFER_LAG_MAX - 1), ..edge };
        assert!(behind.check(NodeId(2), 2).is_err_and(|e| e.contains("behind")));
        let follower = TransferView { leader: false, ..ok_view() };
        assert_eq!(follower.check(NodeId(2), 2), Err("not leader".into()));
        // A repeat after the transfer reaches the new leader: done already.
        assert_eq!(ok_view().check(NodeId(1), 1), Ok(()));
        let learner = TransferView { voter: false, ..ok_view() };
        assert!(learner.check(NodeId(2), 2).is_err());
        let unknown = TransferView { matched: None, ..ok_view() };
        assert!(unknown.check(NodeId(9), 9).is_err());
        let busy = TransferView { transferring: Some(3), ..ok_view() };
        assert!(busy.check(NodeId(2), 2).is_err_and(|e| e.contains("running")));
        let repeat = TransferView { transferring: Some(2), ..ok_view() };
        assert_eq!(repeat.check(NodeId(2), 2), Ok(()), "a repeat of the running transfer");
    }

    fn ok_view() -> TransferView {
        TransferView { leader: true, me: 1, voter: true, transferring: None, last_index: 5_000, matched: Some(4_500) }
    }

    #[test]
    fn odd_tunes_still_validate() {
        let tune = Tune { heartbeat_ms: 1, election_ms: 0, ..Default::default() };
        assert!(raft_config(NodeId(1), GroupId(1), 0, &tune, 0).validate().is_ok());
        assert_eq!(lease_ns(&tune), None, "no lease on a 2-tick election timeout");
    }

    #[test]
    fn the_lease_ends_before_a_follower_votes() {
        const MS: u64 = 1_000_000;
        // Defaults: 25 ms ticks, election after 12; a follower ignores
        // votes for at least 275 ms; capped at half of 300 ms, which
        // outlasts the 50 ms heartbeat.
        let tune = Tune::default();
        assert_eq!((tick_ms(&tune), heartbeat_tick(&tune), election_tick(&tune)), (25, 2, 12));
        assert_eq!(lease_ns(&tune), Some(150 * MS));
        // 2 ms ticks, 5 of them: (5 - 1) * 2 = 8 ms, less 0.2 % and the
        // 10 ms jitter margin: nothing left.
        let tiny = Tune { heartbeat_ms: 4, election_ms: 10, ..Default::default() };
        assert_eq!(lease_ns(&tiny), None);
        // 100 ms heartbeat, 300 ms election: (6 - 1) * 50 = 250 ms, capped
        // at 150 ms, which outlasts the 100 ms heartbeat.
        let short = Tune { heartbeat_ms: 100, election_ms: 300, ..Default::default() };
        assert_eq!(lease_ns(&short), Some(150 * MS));
        // 200 ms election: 100 ms cap, not above the heartbeat: no lease.
        let shorter = Tune { heartbeat_ms: 100, election_ms: 200, ..Default::default() };
        assert_eq!(lease_ns(&shorter), None);
        assert_eq!(lease_ns(&Tune { read_lease: false, ..Default::default() }), None, "switched off");
        // Long timeouts: half the election timeout.
        let long = Tune { heartbeat_ms: 100, election_ms: 3_000, ..Default::default() };
        assert_eq!(lease_ns(&long), Some(1_500 * MS));
        for t in [&tune, &short, &long] {
            let follower_ms = (election_tick(t) as u64 - 1) * tick_ms(t);
            assert!(lease_ns(t).is_some_and(|l| l < follower_ms * MS * 998 / 1_000), "{:?}", t.election_ms);
        }
    }

    #[test]
    fn plain_votes_are_told_from_transfer_votes() {
        let msg = |t: MessageType, transfer: bool| {
            let mut m = RaftMessage::default();
            m.set_msg_type(t);
            if transfer {
                m.context = raft::CAMPAIGN_TRANSFER.to_vec();
            }
            m
        };
        assert!(plain_vote(&msg(MessageType::MsgRequestVote, false)));
        assert!(plain_vote(&msg(MessageType::MsgRequestPreVote, false)));
        assert!(!plain_vote(&msg(MessageType::MsgRequestVote, true)));
        assert!(!plain_vote(&msg(MessageType::MsgRequestPreVote, true)));
        assert!(!plain_vote(&msg(MessageType::MsgHeartbeat, false)));
        assert!(!plain_vote(&msg(MessageType::MsgRequestVoteResponse, false)));
    }

    #[test]
    fn member_change_adds_and_removes() {
        let cs = ConfState { voters: vec![1, 2, 3], ..Default::default() };
        let cc = member_change(GroupId(1), &cs, &[NodeId(1), NodeId(2), NodeId(4)], &[NodeId(9)]);
        let kinds: Vec<(i32, u64)> = cc.changes.iter().map(|c| (c.change_type, c.node_id)).collect();
        assert_eq!(
            kinds,
            vec![
                (ConfChangeType::AddNode as i32, 4),
                (ConfChangeType::AddLearnerNode as i32, 9),
                (ConfChangeType::RemoveNode as i32, 3),
            ]
        );
        assert!(member_change(GroupId(1), &cs, &[NodeId(1), NodeId(2), NodeId(3)], &[]).changes.is_empty());
    }

    /// Sim seed 5000081: a leader that committed its own removal kept
    /// leading with every proposal dropped. It hands over to a voter, once
    /// per transfer, and a leader that is a voter keeps leading.
    #[test]
    fn removed_voters_are_those_a_change_drops_or_demotes() {
        let conf = |voters: &[u64], outgoing: &[u64], learners: &[u64]| ConfState {
            voters: voters.to_vec(),
            voters_outgoing: outgoing.to_vec(),
            learners: learners.to_vec(),
            ..ConfState::default()
        };
        assert_eq!(removed_voters(&conf(&[1, 2, 3], &[], &[]), &conf(&[2, 3], &[], &[])), vec![1]);
        assert_eq!(removed_voters(&conf(&[1, 2, 3], &[], &[]), &conf(&[2, 3], &[], &[1])), vec![1], "demoted");
        assert_eq!(removed_voters(&conf(&[2, 3], &[], &[]), &conf(&[2, 3, 4], &[], &[])), Vec::<u64>::new(), "added");
        // Entering a joint configuration keeps the old voters (outgoing);
        // leaving it drops them.
        assert_eq!(removed_voters(&conf(&[1, 2, 3], &[], &[]), &conf(&[2, 3, 4], &[1, 2, 3], &[])), Vec::<u64>::new());
        assert_eq!(removed_voters(&conf(&[2, 3, 4], &[1, 2, 3], &[]), &conf(&[2, 3, 4], &[], &[])), vec![1]);
    }

    #[test]
    fn lost_commit_check_skips_log_lookups_without_an_overlap() {
        use raft::storage::MemStorage;
        use std::cell::Cell;

        struct Counted(MemStorage, Cell<usize>);
        impl Storage for Counted {
            fn initial_state(&self) -> raft::Result<raft::RaftState> {
                self.0.initial_state()
            }
            fn entries(&self, lo: u64, hi: u64, max: impl Into<Option<u64>>, ctx: raft::GetEntriesContext) -> raft::Result<Vec<Entry>> {
                self.1.set(self.1.get() + 1);
                self.0.entries(lo, hi, max, ctx)
            }
            fn term(&self, index: u64) -> raft::Result<u64> {
                self.1.set(self.1.get() + 1);
                self.0.term(index)
            }
            fn first_index(&self) -> raft::Result<u64> {
                self.1.set(self.1.get() + 1);
                self.0.first_index()
            }
            fn last_index(&self) -> raft::Result<u64> {
                self.1.set(self.1.get() + 1);
                self.0.last_index()
            }
            fn snapshot(&self, request: u64, to: u64) -> raft::Result<raft::eraftpb::Snapshot> {
                self.0.snapshot(request, to)
            }
        }

        let store = MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
        let tail: Vec<Entry> = (1..=2).map(|index| Entry { index, term: 1, ..Default::default() }).collect();
        store.wl().append(&tail).unwrap();
        store.wl().mut_hard_state().term = 1;
        store.wl().mut_hard_state().commit = 2;
        let cfg = raft::Config { id: 1, ..raft::Config::default() };
        let raw = RawNode::new(&cfg, Counted(store, Cell::new(0)), &raft_logger()).unwrap();
        let reads = &raw.store().1;
        let mut m = RaftMessage { from: 2, to: 1, term: 2, index: 2, log_term: 1, ..Default::default() };
        reads.set(0);
        m.set_msg_type(MessageType::MsgAppendResponse);
        assert_eq!(lost_commit_at(&raw.raft, &m), None);
        let reply = reads.replace(0);
        m.set_msg_type(MessageType::MsgAppend);
        assert_eq!(lost_commit_at(&raw.raft, &m), None);
        let empty = reads.replace(0);
        m.entries.push(Entry { index: 3, term: 2, ..Default::default() });
        assert_eq!(lost_commit_at(&raw.raft, &m), None);
        let beyond = reads.replace(0);

        // A genuine conflict requires a matching predecessor.
        m.index = 1;
        m.entries[0].index = 2;
        assert_eq!(lost_commit_at(&raw.raft, &m), Some(2));
        assert!(reads.replace(0) > 0);
        m.log_term = 9;
        assert_eq!(lost_commit_at(&raw.raft, &m), None);
        assert!(reads.get() > 0);
        assert_eq!([reply, empty, beyond], [0; 3], "log lookups without an overlap");
    }

    #[test]
    fn a_leader_its_configuration_removed_hands_over() {
        let storage = raft::storage::MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
        let cfg = raft::Config { id: 1, ..raft::Config::default() };
        let mut raw = RawNode::new(&cfg, storage, &raft_logger()).expect("raft starts");
        raw.raft.become_candidate();
        raw.raft.become_leader();
        assert_eq!(hand_over_if_removed(&mut raw), None, "a voter keeps leading");
        let cc = member_change(GroupId(1), &raw.raft.prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
        raw.apply_conf_change(&cc).expect("its removal applies");
        assert_eq!(raw.raft.state, StateRole::Leader, "raft leaves it leading");
        let to = hand_over_if_removed(&mut raw);
        assert_eq!(to, Some(2), "the most caught-up voter, lowest id on a tie");
        assert_eq!(raw.raft.lead_transferee, to);
        assert_eq!(hand_over_if_removed(&mut raw), None, "one transfer at a time");
    }

    /// Sim seed 5000462: a leader that applied its own removal while its own
    /// entries were still being written panicked when the write finished,
    /// and when the voters' answers committed them: raft unwrapped its own
    /// progress, which the removal deleted (patch:
    /// vendor/raft-removed-leader-progress.md).
    #[test]
    fn a_removed_leader_survives_its_writes_and_commits() {
        let storage = raft::storage::MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
        let cfg = raft::Config { id: 1, ..raft::Config::default() };
        let mut raw = RawNode::new(&cfg, storage.clone(), &raft_logger()).expect("raft starts");
        raw.raft.become_candidate();
        raw.raft.become_leader();
        // Its first entry goes to the log; the write is still running.
        let rd = raw.ready();
        let number = rd.number();
        storage.wl().append(rd.entries()).expect("append");
        raw.advance_append_async(rd);
        let cc = member_change(GroupId(1), &raw.raft.prs().conf().to_conf_state(), &[NodeId(2), NodeId(3)], &[]);
        raw.apply_conf_change(&cc).expect("its removal applies");
        raw.on_persist_ready(number);
        // The voters store the entry: it commits without the leader.
        for from in [2, 3] {
            let mut m = RaftMessage::default();
            m.set_msg_type(MessageType::MsgAppendResponse);
            (m.from, m.to, m.term, m.index) = (from, 1, raw.raft.term, 1);
            raw.step(m).expect("an answer from a voter");
        }
        assert_eq!(raw.raft.raft_log.committed, 1);
        assert_eq!(raw.raft.state, StateRole::Leader);
    }

    #[test]
    fn the_leader_must_stay_a_voter() {
        assert_eq!(keeps_leader(Voters::THREE, NodeId(1), &[NodeId(1), NodeId(2)]), Ok(()));
        assert!(keeps_leader(Voters::THREE, NodeId(1), &[NodeId(2), NodeId(3)]).is_err_and(|e| e.contains("transfer leadership first")));
        assert!(keeps_leader(Voters::THREE, NodeId(1), &[]).is_err());
    }

    #[test]
    fn only_term_vote_or_snapshot_changes_hold_heartbeat_answers() {
        let hs = |term, vote, commit| HardState { term, vote, commit };
        assert!(!meta_change(None, false, (3, 1)));
        assert!(!meta_change(Some(&hs(3, 1, 9)), false, (3, 1)), "only the commit index moved");
        assert!(meta_change(Some(&hs(4, 0, 9)), false, (3, 1)), "new term");
        assert!(meta_change(Some(&hs(3, 2, 9)), false, (3, 0)), "new vote");
        assert!(meta_change(None, true, (3, 1)), "snapshot");
    }

    fn heartbeat_buffer(leader: bool) {
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_kvtest::Kv;

        let (mut w, _, l) = serving_cluster_with::<Kv>(Tune::default());
        let at = if leader { l } else { (l + 1) % 3 };
        assert!(w.run_until(2_000, |w| {
            w.nodes[at].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                g.waiting.is_empty() && !raw.has_ready() && raw.raft.raft_log.persisted == raw.raft.raft_log.last_index()
            })
        }));
        let now = w.now;
        let g = w.nodes[at].groups.get_mut(&GROUP).unwrap();
        let kind = if leader { MessageType::MsgHeartbeat } else { MessageType::MsgHeartbeatResponse };
        // A large burst must not set the group's memory floor. A normal
        // small batch can use the same allocation on consecutive readies.
        for n in [32, 2, 2] {
            let Store::Running(raw) = &mut g.store else { unreachable!() };
            assert_eq!(raw.raft.state == StateRole::Leader, leader);
            assert!(raw.raft.msgs.is_empty());
            for to in 1..=n {
                raw.raft.msgs.push(RaftMessage { msg_type: kind.into(), to, ..Default::default() });
            }
            let ptr = raw.raft.msgs.as_ptr();
            let cap = raw.raft.msgs.capacity();
            let mut sink = Sink::new(now, 0, 1);
            g.one_ready(&mut sink);
            assert_eq!(sink.raft.iter().map(|(id, m)| (*id, m.to, m.get_msg_type())).collect::<Vec<_>>(),
                (1..=n).map(|to| (GROUP, to, kind)).collect::<Vec<_>>());
            assert!(g.waiting.is_empty());
            let Store::Running(raw) = &g.store else { unreachable!() };
            assert!(raw.raft.msgs.is_empty());
            if n == 32 {
                assert!(raw.raft.msgs.capacity() <= 4);
            } else {
                assert_eq!(raw.raft.msgs.capacity(), cap, "small heartbeat buffer discarded");
                assert_eq!(raw.raft.msgs.as_ptr(), ptr);
            }
        }
    }

    #[test]
    fn group_accounts_for_a_retained_message_buffer() {
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_kvtest::Kv;

        let (mut w, _, l) = serving_cluster_with::<Kv>(Tune::default());
        let g = w.nodes[l].groups.get_mut(&GROUP).unwrap();
        let Store::Running(raw) = &mut g.store else { unreachable!() };
        raw.raft.msgs = Vec::new();
        let before = g.ram_bytes();
        let Store::Running(raw) = &mut g.store else { unreachable!() };
        raw.raft.msgs = Vec::with_capacity(4);
        let bytes = raw.raft.msgs.capacity() * std::mem::size_of::<RaftMessage>();
        assert_eq!(g.ram_bytes(), before + bytes, "retained message buffer missing from admission");
    }

    #[test]
    fn leader_reuses_heartbeat_buffer() {
        heartbeat_buffer(true);
    }

    #[test]
    fn follower_reuses_heartbeat_buffer() {
        heartbeat_buffer(false);
    }

    fn queued_reply_buffer(newer: bool) {
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_kvtest::Kv;

        let (mut w, _, l) = serving_cluster_with::<Kv>(Tune::default());
        let f = (l + 1) % 3;
        assert!(w.run_until(2_000, |w| {
            w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                g.waiting.is_empty() && !raw.has_ready() && raw.raft.raft_log.persisted == raw.raft.raft_log.last_index()
            })
        }));
        let from = to_raft(GROUP, w.nodes[l].cfg.node);
        let to = to_raft(GROUP, w.nodes[f].cfg.node);
        let mut sink = Sink::new(w.now, 0, 1);
        let g = w.nodes[f].groups.get_mut(&GROUP).unwrap();
        let Store::Running(raw) = &g.store else { unreachable!() };
        let term = raw.raft.term;
        let index = raw.raft.raft_log.last_index();
        let log_term = raw.raft.raft_log.term(index).unwrap();
        g.on_raft_message(RaftMessage {
            msg_type: MessageType::MsgAppend.into(), from, to, term, index, log_term, commit: index,
            entries: vec![Entry { index: index + 1, term, ..Default::default() }],
            ..Default::default()
        }, &[], &mut sink);
        g.one_ready(&mut sink);
        let (number, held) = g.waiting.front().unwrap();
        assert!(held.real && !held.msgs.is_empty());
        let (number, ptr, cap) = (*number, held.msgs.as_ptr(), held.msgs.capacity());
        let expected = held.msgs.clone();
        let Store::Running(raw) = &mut g.store else { unreachable!() };
        assert!(raw.raft.msgs.is_empty());
        if newer {
            raw.raft.msgs.push(RaftMessage { msg_type: MessageType::MsgHeartbeatResponse.into(), from: to, to: from, term, ..Default::default() });
        }
        let queued = raw.raft.msgs.clone();
        g.release(None, &mut sink);
        assert!(sink.raft.is_empty(), "append reply before persistence");
        g.release(Some(number), &mut sink);
        assert_eq!(sink.raft, expected.into_iter().map(|m| (GROUP, m)).collect::<Vec<_>>());
        let Store::Running(raw) = &g.store else { unreachable!() };
        assert_eq!(raw.raft.msgs, queued, "release changed a later batch");
        if !newer {
            assert_eq!(raw.raft.msgs.capacity(), cap, "small persisted reply buffer discarded");
            assert_eq!(raw.raft.msgs.as_ptr(), ptr);
        }
    }

    #[test]
    fn persisted_reply_reuses_small_buffer() {
        queued_reply_buffer(false);
    }

    #[test]
    fn persisted_reply_preserves_next_buffer() {
        queued_reply_buffer(true);
    }

    #[test]
    fn heartbeat_answers_leave_and_the_rest_keep_their_order() {
        let msg = |t: MessageType, to: u64| {
            let mut m = RaftMessage { to, ..Default::default() };
            m.set_msg_type(t);
            m
        };
        let mut msgs = vec![
            msg(MessageType::MsgAppendResponse, 1),
            msg(MessageType::MsgHeartbeatResponse, 2),
            msg(MessageType::MsgRequestVoteResponse, 3),
            msg(MessageType::MsgHeartbeatResponse, 4),
            msg(MessageType::MsgAppendResponse, 5),
        ];
        let mut sink = IoSink::new(Mono(0), 0, 1);
        send_heartbeat_responses(GroupId(7), &mut msgs, &mut sink);
        assert_eq!(msgs.iter().map(|m| m.to).collect::<Vec<_>>(), vec![1, 3, 5]);
        assert_eq!(sink.raft.iter().map(|(g, m)| (g.0, m.to)).collect::<Vec<_>>(), vec![(7, 2), (7, 4)]);
        assert!(sink.raft.iter().all(|(_, m)| m.get_msg_type() == MessageType::MsgHeartbeatResponse));
    }

    #[test]
    fn log_reply_keeps_batches_only() {
        let batch = Batch { time: LogTime(5), cmds: vec![KvCmd::Core(CoreCmd::Slice(Slice { close: true }))] };
        let e1 = Entry { index: 3, data: to_bytes(&EntryData::Batch(batch.clone())).into(), ..Default::default() };
        let e2 = Entry { index: 4, ..Default::default() };
        let mut e3 = Entry { index: 5, term: 2, ..Default::default() };
        e3.set_entry_type(EntryType::EntryConfChangeV2);
        match log_reply::<KvCmd>(FeedMark { index: LogIndex(2), term: 1 }, vec![e1, e2, e3]) {
            CoreAnswer::Log { entries, last, trimmed } => {
                assert_eq!(entries, vec![(LogIndex(3), batch)]);
                assert_eq!(last, FeedMark { index: LogIndex(5), term: 2 });
                assert!(!trimmed);
            }
            other => panic!("unexpected {:?}", other),
        }
    }

    #[test]
    fn mix_spreads() {
        assert_ne!(mix(1), mix(2));
    }

    /// A deferred `copy_to_end` abandon must never coexist with a newly built
    /// follower copy, or its later tick abandon wipes the new copy's queued
    /// `ReadSlots` entries and leaks `ReadSlots.queued`.
    #[test]
    fn deferred_copy_to_end_does_not_coexist_with_new_follower() {
        use crate::cluster_tests::{activate, ask, send};
        use crate::follower_tests::set_followers_of;
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::{FollowerApply, Tune};
        use plinth_core::io::Listener;
        use plinth_core::peer::PeerMsg;
        use plinth_kvtest::{key, Kv, KvItem, KvReply};
        use plinth_wire::to_bytes;

        let (mut w, helpers, l) = serving_cluster_with::<Kv>(Tune::default());
        let k = key(7);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
        assert_eq!(set_followers_of(&mut w, helpers[l], GROUP, FollowerApply::Full), Ok(()));
        let f = (l + 1) % 3;
        assert!(w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_some())));
        let Store::Running(raw) = &w.nodes[l].groups.get(&GROUP).expect("leader").store else { panic!("leader not running") };
        let term = raw.raft.term;
        let leader_node = w.nodes[l].cfg.node;
        let peer = w.connect_test(f, Listener::Peer);
        w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Hello { node: leader_node, addr: w.addrs[l].clone() }));
        while !w.queue.is_empty() {
            w.step();
        }
        {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            g.copy_to_end = g.follower.take();
            assert!(g.copy_to_end.is_some() && g.follower.is_none());
        }
        w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Follow { group: GROUP, term, mode: FollowerApply::Full, durable: 0 }));
        while !w.queue.is_empty() {
            w.step();
        }
        let g = w.nodes[f].groups.get(&GROUP).expect("group");
        assert!(!(g.copy_to_end.is_some() && g.follower.is_some()), "copy_to_end and a new follower copy must never coexist");
    }

    /// A `sync_on_commit` follower that already told one `(leader, term)`
    /// reports `u64::MAX` again when the leader or term changes, so a new
    /// leader whose `sync_changed` cleared `by_member` on an already-open
    /// peer link does not wait forever.
    #[test]
    fn tell_durable_reports_again_when_leader_or_term_changes() {
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::Tune;
        use plinth_core::peer::PeerMsg;
        use plinth_kvtest::Kv;

        let (mut w, _, l) = serving_cluster_with::<Kv>(Tune::default());
        let f = (l + 1) % 3;
        assert!(w.run_until(2_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.told_durable.is_some())), "follower did not tell initial leader");
        let g = w.nodes[f].groups.get(&GROUP).expect("follower group");
        let first = g.told_durable.expect("initial leader was told");
        let leader_node = w.nodes[l].cfg.node;
        assert_eq!(first.0, leader_node);

        // Simulate advancing to a new term while still following a leader on
        // an already-open link: tell_durable must emit a fresh Durable mark.
        let new_term = first.1 + 1;
        {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            let Store::Running(raw) = &mut g.store else { panic!("not running") };
            raw.raft.term = new_term;
        }
        let mut s = crate::sink::Sink::new(Mono(0), 0, 1);
        {
            let (env, groups) = w.nodes[f].env();
            groups.get_mut(&GROUP).expect("follower group").tell_durable(&env, &mut s);
        }
        assert!(
            s.peer.iter().any(|(to, m)| *to == leader_node && matches!(m, PeerMsg::Durable { marks } if marks.iter().any(|d| d.group == GROUP && d.index == u64::MAX && d.term == new_term))),
            "expected Durable(u64::MAX, term {new_term}) to {leader_node:?}, got {:?}",
            s.peer
        );
        // Calling again in the same (leader, term) emits nothing.
        s.peer.clear();
        {
            let (env, groups) = w.nodes[f].env();
            groups.get_mut(&GROUP).expect("follower group").tell_durable(&env, &mut s);
        }
        assert!(s.peer.is_empty(), "same (leader, term) should not re-emit");
    }

    /// A follower that compacted up to `(100, term 2)` must not blindly
    /// acknowledge `min(committed, m.index + len)` when a new leader's append
    /// (`m.index < committed`) carries conflicting term-3 entries across the
    /// compacted boundary: doing so lets the leader falsely commit 99..=100
    /// on a single copy and permanently wedges the follower at `matched == 100`.
    #[test]
    fn compacted_boundary_conflict_does_not_false_ack_or_wedge() {
        let cs = ConfState::from((vec![1, 2, 3], vec![]));

        // Follower 1 compacted 1..=100 at term 2 and holds 101..=105 (term 2),
        // committed up to 105.
        let store_a = raft::storage::MemStorage::new_with_conf_state(cs.clone());
        let mut snap = raft::eraftpb::Snapshot::default();
        let meta = snap.mut_metadata();
        (meta.index, meta.term) = (100, 2);
        meta.set_conf_state(cs.clone());
        store_a.wl().apply_snapshot(snap).unwrap();
        let tail_a: Vec<Entry> = (101..=105).map(|index| Entry { index, term: 2, ..Default::default() }).collect();
        store_a.wl().append(&tail_a).unwrap();
        store_a.wl().mut_hard_state().commit = 105;
        let cfg_a = raft_config(NodeId(1), GroupId(1), 7, &Tune::default(), 105);
        let mut a = raft::Raft::new(&cfg_a, store_a, &raft_logger()).unwrap();
        a.become_follower(2, 0);

        // Leader 2 lost 99..=105, won term 3 with peer 3 (now down), and wrote
        // 99..=101 in term 3 with commit still at 98.
        let store_b = raft::storage::MemStorage::new_with_conf_state(cs);
        let prefix_b: Vec<Entry> = (1..=98).map(|index| Entry { index, term: 2, ..Default::default() }).collect();
        store_b.wl().append(&prefix_b).unwrap();
        store_b.wl().mut_hard_state().commit = 98;
        let cfg_b = raft_config(NodeId(2), GroupId(1), 7, &Tune::default(), 98);
        let mut b = raft::Raft::new(&cfg_b, store_b, &raft_logger()).unwrap();
        b.become_follower(2, 0);
        b.become_candidate();
        b.become_leader(); // appends no-op at 99 (term 3)
        let persist_b = |r: &mut raft::Raft<raft::storage::MemStorage>| {
            let (idx, term) = (r.raft_log.last_index(), r.raft_log.last_term());
            let unstable = r.raft_log.unstable_entries().to_vec();
            if !unstable.is_empty() {
                r.raft_log.store().wl().append(&unstable).unwrap();
                r.raft_log.stable_entries(idx, term);
                r.on_persist_entries(idx, term);
            }
        };
        persist_b(&mut b);
        assert!(b.append_entry(&mut [Entry::default(), Entry::default()]));
        persist_b(&mut b);
        b.msgs.clear();
        assert_eq!((b.term, b.raft_log.committed, b.raft_log.last_index()), (3, 98, 101));

        // While peer 3 is down, leader 2 has no snapshot >= 100 yet.
        b.mut_store().wl().trigger_snap_unavailable();

        // Simulate leader 2 backing up and sending prev=98 (term 2) with
        // entries 99..=101 (term 3) to follower 1.
        let append_from_98 = RaftMessage {
            msg_type: MessageType::MsgAppend.into(),
            from: 2,
            to: 1,
            term: 3,
            index: 98,
            log_term: 2,
            commit: 98,
            entries: (99..=101).map(|index| Entry { index, term: 3, ..Default::default() }).collect(),
            ..Default::default()
        };
        if let Some(at) = lost_commit_at(&a, &append_from_98) {
            a.lower_commit(at - 1);
        }
        a.step(append_from_98).unwrap();
        let resp = a.msgs.iter().find(|m| m.get_msg_type() == MessageType::MsgAppendResponse).expect("append response").clone();
        assert!(resp.reject, "follower must reject conflicting entries across compacted boundary, got {resp:?}");
        assert_eq!(resp.request_snapshot, 100, "follower must request a snapshot at or above its compacted boundary");

        // Leader 2 steps follower 1's response while it has no snapshot >= 100:
        // it must not advance matched or falsely commit 99..=100.
        b.mut_prs().get_mut(1).unwrap().next_idx = 99;
        b.step(resp).unwrap();
        assert_eq!(b.prs().get(1).unwrap().matched, 0, "matched must not advance across compacted conflict");
        assert_eq!(b.raft_log.committed, 98, "leader must not falsely commit 99..=100 without follower 1 holding them");
        assert_eq!(b.prs().get(1).unwrap().pending_request_snapshot, 100);

        // Once peer 3 returns, commits 101, and leader 2 has a snapshot at 101,
        // follower 1 restores the snapshot and catches up cleanly.
        let ack_3 = RaftMessage {
            msg_type: MessageType::MsgAppendResponse.into(),
            from: 3,
            to: 2,
            term: 3,
            index: 101,
            commit: 98,
            ..Default::default()
        };
        b.step(ack_3).unwrap();
        assert_eq!(b.raft_log.committed, 101);
        b.mut_store().wl().commit_to(101).unwrap();
        b.msgs.clear();
        a.msgs.clear();

        b.bcast_heartbeat();
        let hb = std::mem::take(&mut b.msgs).into_iter().find(|m| m.to == 1).expect("heartbeat to 1");
        a.step(hb).unwrap();
        let hb_resp = std::mem::take(&mut a.msgs).into_iter().find(|m| m.to == 2).expect("heartbeat response");
        b.step(hb_resp).unwrap();
        let snap_msg = std::mem::take(&mut b.msgs)
            .into_iter()
            .find(|m| m.to == 1 && m.get_msg_type() == MessageType::MsgSnapshot)
            .expect("leader sends snapshot to recover follower 1");
        if let Some(at) = lost_commit_at(&a, &snap_msg) {
            a.lower_commit(at - 1);
        }
        a.step(snap_msg).unwrap();
        assert_eq!(a.raft_log.last_index(), 101);
        assert_eq!(a.raft_log.term(101).unwrap(), 3);
        let snap_ack = std::mem::take(&mut a.msgs)
            .into_iter()
            .find(|m| m.to == 2 && m.get_msg_type() == MessageType::MsgAppendResponse)
            .expect("snapshot ack");
        assert!(!snap_ack.reject);
        b.step(snap_ack).unwrap();
        assert_eq!(b.prs().get(1).unwrap().matched, 101);
    }

    /// A mismatching `MsgAppend` probe from a new leader that will be rejected
    /// must not lower `committed`/`applied`/`commit_since_index` below
    /// `RamTail::first_index()`, or advancing `committed` later panics with
    /// `LogTemporarilyUnavailable` in `RawNode::ready()`.
    #[test]
    fn rejected_append_probe_does_not_lower_commit_below_ram_tail() {
        use crate::cluster_tests::{activate, ask, send};
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::Tune;
        use plinth_core::io::Listener;
        use plinth_kvtest::{key, Kv, KvReply};

        let (mut w, helpers, l) = serving_cluster_with::<Kv>(Tune { log_ram_bytes: 1024, ..Tune::default() });
        let k = key(9);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        for i in 1..=25u64 {
            assert!(matches!(ask(&mut w, client, i, send(k, i)), KvReply::Done { .. }));
        }
        let f = (l + 1) % 3;
        let evicted = w.run_until(5_000, |w| {
            w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                raw.raft.raft_log.committed >= 20
                    && raw.raft.raft_log.applied >= 20
                    && raw.store().committed_in_ram(LogIndex(5), LogIndex(6), usize::MAX).is_none()
            })
        });
        assert!(evicted, "follower did not apply and evict early entries from RamTail");

        let f_id = to_raft(GROUP, w.nodes[f].cfg.node);
        let other_id = to_raft(GROUP, w.nodes[(f + 1) % 3].cfg.node);
        let (term, last, committed_before, applied_before) = {
            let g = w.nodes[f].groups.get(&GROUP).expect("follower group");
            let Store::Running(raw) = &g.store else { panic!("not running") };
            (raw.raft.term, raw.raft.raft_log.last_index(), raw.raft.raft_log.committed, raw.raft.raft_log.applied)
        };

        // Higher-term mismatching probe at evicted index 5 (no replacing entries).
        let probe = RaftMessage {
            msg_type: MessageType::MsgAppend.into(),
            from: other_id,
            to: f_id,
            term: term + 1,
            index: 5,
            log_term: term + 1,
            commit: 4,
            ..Default::default()
        };
        let mut s = crate::sink::Sink::new(Mono(0), 0, 1);
        let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
        g.on_raft_message(probe, &[], &mut s);
        let Store::Running(raw) = &mut g.store else { panic!("not running") };
        assert_eq!(raw.raft.raft_log.committed, committed_before, "rejected probe must not lower committed");
        assert_eq!(raw.raft.raft_log.applied, applied_before, "rejected probe must not lower applied");
        let reply = raw.raft.msgs.iter().find(|m| m.get_msg_type() == MessageType::MsgAppendResponse).expect("append response");
        assert!(reply.reject, "mismatching probe must be rejected, got {reply:?}");
        assert_eq!(reply.index, 5);
        // Advancing commit later without overwriting index 5 must not panic in Ready.
        raw.raft.raft_log.commit_to(last);
        let _ = raw.ready();
    }

    /// A singleton voter (`voters = {self}`) with an appended entry still
    /// persisting asynchronously must not fire `MsgHup` or `MsgTimeoutNow`
    /// before `on_persist_ready`, or `Raft::become_leader` panics on
    /// `assert_eq!(last_index, self.raft_log.persisted)`.
    #[test]
    fn singleton_voter_waits_for_in_flight_persist_before_campaigning() {
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::Tune;
        use plinth_kvtest::Kv;

        let (mut w, _, l) = serving_cluster_with::<Kv>(Tune::default());
        let f = (l + 1) % 3;
        let settled = w.run_until(2_000, |w| {
            w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                g.waiting.is_empty()
                    && !raw.has_ready()
                    && raw.raft.raft_log.persisted == raw.raft.raft_log.last_index()
            })
        });
        assert!(settled, "follower did not settle");

        let f_id = to_raft(GROUP, w.nodes[f].cfg.node);
        let l_id = to_raft(GROUP, w.nodes[l].cfg.node);
        let (term, last, log_term, timeout) = {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            let Store::Running(raw) = &mut g.store else { panic!("not running") };
            let singleton = ConfState { voters: vec![f_id], ..Default::default() };
            raw.raft.lower_conf(&singleton).expect("singleton conf");
            let last = raw.raft.raft_log.last_index();
            let log_term = raw.raft.raft_log.term(last).expect("last term");
            (raw.raft.term, last, log_term, raw.raft.randomized_election_timeout())
        };

        let mut s = crate::sink::Sink::new(Mono(0), 0, 1);
        let append = RaftMessage {
            msg_type: MessageType::MsgAppend.into(),
            from: l_id,
            to: f_id,
            term,
            index: last,
            log_term,
            commit: last,
            entries: vec![Entry { index: last + 1, term, ..Default::default() }],
            ..Default::default()
        };
        let number = {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            g.on_raft_message(append, &[], &mut s);
            g.one_ready(&mut s);
            let Store::Running(raw) = &g.store else { panic!("not running") };
            assert_eq!(raw.raft.raft_log.last_index(), last + 1);
            assert_eq!(raw.raft.raft_log.persisted, last);
            g.waiting.back().expect("in-flight persist").0
        };

        // Tick past election timeout and also deliver MsgTimeoutNow while
        // persist `number` is still in flight: must not panic.
        {
            let (mut env, groups) = w.nodes[f].env();
            let g = groups.get_mut(&GROUP).expect("follower group");
            for _ in 0..timeout + 2 {
                g.tick(false, &mut env, &mut s);
            }
            let timeout_now = RaftMessage {
                msg_type: MessageType::MsgTimeoutNow.into(),
                from: l_id,
                to: f_id,
                term,
                ..Default::default()
            };
            g.on_raft_message(timeout_now, &[], &mut s);
            let Store::Running(raw) = &g.store else { panic!("not running") };
            assert_eq!(raw.raft.state, StateRole::Follower, "must wait for persist before electing");

            // Once the persist completes, the next tick elects cleanly and
            // `one_ready` passes RawNode::ready's drained-records assert.
            g.persisted(number, &mut env, &mut s);
            g.tick(false, &mut env, &mut s);
            g.one_ready(&mut s);
            let Store::Running(raw) = &g.store else { panic!("not running") };
            assert_eq!(raw.raft.state, StateRole::Leader);
        }
    }

    /// A conflicting `MsgSnapshot` at `meta.index == base == committed` is
    /// accepted by `Raft::restore` even though `lost_commit_at` does not lower
    /// `committed`: `one_ready` must drop any active follower copy so it
    /// rebuilds from the restored snapshot instead of applying later entries
    /// onto divergent state.
    #[test]
    fn conflicting_snapshot_at_compacted_base_drops_follower_copy() {
        use crate::cluster_tests::{activate, ask, send};
        use crate::follower_tests::set_followers_of;
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::{FollowerApply, Tune};
        use plinth_core::io::Listener;
        use plinth_kvtest::{key, Kv, KvReply};

        let (mut w, helpers, l) = serving_cluster_with::<Kv>(Tune::default());
        let k = key(11);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
        assert_eq!(set_followers_of(&mut w, helpers[l], GROUP, FollowerApply::Full), Ok(()));
        let f = (l + 1) % 3;
        let ready = w.run_until(5_000, |w| {
            w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                let committed = raw.raft.raft_log.committed;
                g.waiting.is_empty()
                    && !raw.has_ready()
                    && committed > 0
                    && raw.raft.raft_log.last_index() == committed
                    && g.follower.as_ref().is_some_and(|fl| fl.fresh(w.now, 1_000_000_000) && fl.next_apply() == committed + 1)
            })
        });
        assert!(ready, "follower copy did not catch up");

        let f_id = to_raft(GROUP, w.nodes[f].cfg.node);
        let l_id = to_raft(GROUP, w.nodes[l].cfg.node);
        let (base, new_term, cs) = {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            let Store::Running(raw) = &mut g.store else { panic!("not running") };
            let base = raw.raft.raft_log.committed;
            let base_term = raw.raft.raft_log.term(base).expect("base term");
            let new_term = raw.raft.term + 1;
            let cs = raw.raft.prs().conf().to_conf_state();
            let mut out = Vec::new();
            raw.mut_store().owe_trim(LogIndex(base + 1), SnapshotMarker { index: LogIndex(base), term: base_term });
            raw.mut_store().trim_owed(&mut out);
            assert_eq!(raw.raft.raft_log.first_index(), base + 1);
            assert_eq!(raw.raft.raft_log.committed, base);
            assert_eq!(raw.raft.raft_log.term(base).ok(), Some(base_term));
            (base, new_term, cs)
        };

        let mut snap = raft::eraftpb::Snapshot::default();
        let meta = snap.mut_metadata();
        (meta.index, meta.term) = (base, new_term);
        meta.set_conf_state(cs);
        snap.data = plinth_log::encode_marker(&SnapshotMarker { index: LogIndex(base), term: new_term });
        let msg = RaftMessage {
            msg_type: MessageType::MsgSnapshot.into(),
            from: l_id,
            to: f_id,
            term: new_term,
            snapshot: Some(snap),
            ..Default::default()
        };
        let mut s = crate::sink::Sink::new(w.now, 0, 1);
        let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
        g.on_raft_message(msg, &[], &mut s);
        g.one_ready(&mut s);
        let Store::Running(raw) = &g.store else { panic!("not running") };
        assert_eq!(raw.raft.raft_log.term(base).ok(), Some(new_term), "raft must accept conflicting snapshot at base == committed");
        assert!(g.follower.is_none(), "conflicting snapshot at base == committed must drop active follower copy");
        assert!(g.copy_to_end.is_some(), "dropped follower copy must be queued in copy_to_end for abandon");
    }

    /// A follower copy that applies `SetFollowers(Off)` before reaching
    /// `Phase::Serving` (e.g. after a step-down before applying `Off`, or a
    /// dropped one-shot `PeerMsg::Follow { Off }`) must not stay alive forever
    /// once the leader serves with `Off` and stops sending `PeerMsg::Follow`.
    #[test]
    fn follower_drops_when_set_followers_off_applied_before_serving() {
        use crate::cluster_tests::{activate, ask, send};
        use crate::follower_tests::set_followers_of;
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::{FollowerApply, Tune};
        use plinth_core::io::Listener;
        use plinth_core::peer::PeerMsg;
        use plinth_kvtest::{key, Kv, KvItem, KvReply};
        use plinth_wire::to_bytes;

        let (mut w, helpers, l) = serving_cluster_with::<Kv>(Tune::default());
        let k = key(12);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
        assert_eq!(set_followers_of(&mut w, helpers[l], GROUP, FollowerApply::Full), Ok(()));
        let f = (l + 1) % 3;
        assert!(w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_some())));
        assert_eq!(set_followers_of(&mut w, helpers[l], GROUP, FollowerApply::Off), Ok(()));
        assert!(w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_none() && g.follow_mode == FollowerApply::Off)));

        // Case 1: follower rebuilt with stale `follow_mode = Full` (e.g. old
        // leader stepped down before applying Off) while leader serves Off.
        {
            let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
            g.follow_mode = FollowerApply::Full;
            g.follower_wanted = true;
        }
        assert!(
            w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| !g.follower_wanted && g.follower.is_some())),
            "stale follow_mode did not build follower copy"
        );
        assert!(
            w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_none() && g.follow_mode == FollowerApply::Off)),
            "follower copy applying SetFollowers(Off) before Serving must be dropped"
        );

        // Case 2: follower received Follow(Full) before one-shot Follow(Off)
        // was lost while replaying; once the leader stops sending Follow, the
        // copy must drop instead of lingering forever.
        let Store::Running(raw) = &w.nodes[l].groups.get(&GROUP).expect("leader").store else { panic!("leader not running") };
        let term = raw.raft.term;
        let leader_node = w.nodes[l].cfg.node;
        let peer = w.connect_test(f, Listener::Peer);
        w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Hello { node: leader_node, addr: w.addrs[l].clone() }));
        w.quiesce();
        w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Follow { group: GROUP, term, mode: FollowerApply::Full, durable: 0 }));
        assert!(
            w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_some())),
            "Follow(Full) did not build follower copy"
        );
        assert!(
            w.run_until(5_000, |w| w.nodes[f].groups.get(&GROUP).is_some_and(|g| g.follower.is_none() && g.follow_mode == FollowerApply::Off)),
            "follower copy with Off applied before Serving must drop once leader stops sending Follow"
        );
    }

    #[test]
    fn retired_group_guards_recovered_persisted_and_may_follow() {
        use crate::follower_tests::set_followers_of;
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::config::{FollowerApply, Tune};
        use plinth_core::control::FromEngine;
        use plinth_core::io::Output;
        use plinth_kvtest::Kv;

        // Sub-case A: CreateGroup retired while Store::Recovering must not
        // bootstrap, start Raft, or reply Ok(()) when recovery finishes.
        let (mut w, _helpers, l) = serving_cluster_with::<Kv>(Tune::default());
        let g_new = GroupId(GROUP.0 + 77);
        let me = w.nodes[0].cfg.node;
        let create_admin = Admin::CreateGroup { group: g_new, voters: vec![me], learners: Vec::new() };
        {
            let mut s = Sink::new(w.now, 0, 1);
            let (mut env, _) = w.nodes[0].env();
            let mut g = Group::<Kv>::create(g_new, conf_state(g_new, &[me], &[]), create_admin.clone(), &env, 1, raft_logger(), &mut s);
            let list_token = s
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("recovery must emit Output::List");
            s.out.clear();
            s.helper.clear();

            g.retire(&mut env, &mut s);
            s.out.clear();
            g.on_log_input(Input::Listed { token: list_token, result: Ok(Vec::new()) }, &mut env, &mut s);

            assert!(s.out.is_empty(), "retired group must not write log on recovered: {:?}", s.out);
            assert!(!g.is_running(), "retired group must not start Raft on recovered");
            assert!(!matches!(g.store, Store::Bootstrapping(..)), "retired group must not enter Bootstrapping");
            assert!(
                !s.helper.iter().any(|m| matches!(m, FromEngine::AdminDone { result: Ok(()), .. })),
                "retired CreateGroup must not reply Ok(()): {:?}",
                s.helper
            );
            assert!(
                s.helper.iter().any(|m| matches!(m, FromEngine::AdminDone { result: Err(_), .. })),
                "retired CreateGroup must reply Err: {:?}",
                s.helper
            );
        }

        // Sub-case B: CreateGroup retired while Store::Bootstrapping must not
        // start Raft or reply Ok(()) when bootstrap persist finishes.
        {
            let mut s = Sink::new(w.now, 0, 1);
            let (mut env, _) = w.nodes[0].env();
            let mut g = Group::<Kv>::create(g_new, conf_state(g_new, &[me], &[]), create_admin, &env, 1, raft_logger(), &mut s);
            let list_token = s
                .out
                .iter()
                .find_map(|o| if let Output::List { token, .. } = o { Some(*token) } else { None })
                .expect("recovery must emit Output::List");
            g.on_log_input(Input::Listed { token: list_token, result: Ok(Vec::new()) }, &mut env, &mut s);
            assert!(matches!(g.store, Store::Bootstrapping(..)), "expected Bootstrapping after empty recovery");
            s.out.clear();
            s.helper.clear();

            g.retire(&mut env, &mut s);
            g.persisted(0, &mut env, &mut s);
            assert!(!g.is_running(), "retired bootstrapping group must not start Raft on persisted");
            assert!(
                !s.helper.iter().any(|m| matches!(m, FromEngine::AdminDone { result: Ok(()), .. })),
                "retired bootstrapping CreateGroup must not reply Ok(()): {:?}",
                s.helper
            );
            assert!(
                s.helper.iter().any(|m| matches!(m, FromEngine::AdminDone { result: Err(_), .. })),
                "retired bootstrapping CreateGroup must reply Err: {:?}",
                s.helper
            );
        }

        // Sub-case C: retired or NotMember running group with an in-flight
        // persist must not emit held Raft messages when persisted() arrives.
        let f1 = (l + 1) % 3;
        let f2 = (l + 2) % 3;
        for f in [f1, f2] {
            let settled = w.run_until(2_000, |w| {
                w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                    let Store::Running(raw) = &g.store else { return false };
                    g.waiting.is_empty() && !raw.has_ready() && raw.raft.raft_log.persisted == raw.raft.raft_log.last_index()
                })
            });
            assert!(settled, "follower {f} did not settle");
        }
        let l_id = to_raft(GROUP, w.nodes[l].cfg.node);
        for (f, via_retire) in [(f1, true), (f2, false)] {
            let f_id = to_raft(GROUP, w.nodes[f].cfg.node);
            let (term, last, log_term) = {
                let g = w.nodes[f].groups.get(&GROUP).expect("follower group");
                let Store::Running(raw) = &g.store else { panic!("not running") };
                let last = raw.raft.raft_log.last_index();
                (raw.raft.term, last, raw.raft.raft_log.term(last).expect("last term"))
            };
            let append = RaftMessage {
                msg_type: MessageType::MsgAppend.into(),
                from: l_id,
                to: f_id,
                term,
                index: last,
                log_term,
                commit: last,
                entries: vec![Entry { index: last + 1, term, ..Default::default() }],
                ..Default::default()
            };
            let mut s = Sink::new(w.now, 0, 1);
            let (mut env, groups) = w.nodes[f].env();
            let g = groups.get_mut(&GROUP).expect("follower group");
            g.on_raft_message(append, &[], &mut s);
            g.one_ready(&mut s);
            let (number, held_msgs) = g.waiting.back().map(|(n, w)| (*n, w.msgs.len())).expect("in-flight persist");
            assert!(held_msgs > 0, "expected held Raft messages awaiting persist");
            if via_retire {
                g.retire(&mut env, &mut s);
            } else {
                let Store::Running(raw) = &mut g.store else { panic!("not running") };
                raw.raft.election_elapsed = raw.raft.election_timeout();
                assert!(g.answered_no_member(), "expected NotMember to mark group leaving");
            }
            s.raft.clear();
            g.persisted(number, &mut env, &mut s);
            assert!(s.raft.is_empty(), "leaving group (retire={via_retire}) must not emit held Raft messages on persisted: {:?}", s.raft);
        }

        // Sub-case D: retire() on a leader with FollowerApply::Full must not
        // spawn a new Leader::follower or list snapshots for it.
        let (mut w2, helpers2, l2) = serving_cluster_with::<Kv>(Tune::default());
        assert_eq!(set_followers_of(&mut w2, helpers2[l2], GROUP, FollowerApply::Full), Ok(()));
        let ready = w2.run_until(5_000, |w| {
            w.nodes[l2]
                .groups
                .get(&GROUP)
                .and_then(|g| g.leader.as_ref())
                .is_some_and(|ld| ld.followers_setting() == FollowerApply::Full)
        });
        assert!(ready, "leader did not apply FollowerApply::Full");
        let mut s = Sink::new(w2.now, 0, 1);
        let (mut env, groups) = w2.nodes[l2].env();
        let g = groups.get_mut(&GROUP).expect("leader group");
        g.retire(&mut env, &mut s);
        assert!(g.follower.is_none(), "retire() must not spawn Leader::follower");
        assert!(!g.may_follow(&env), "may_follow() must return false when leaving");
        assert!(
            !s.out.iter().any(|o| matches!(o, Output::List { .. })),
            "retire() must not emit Output::List for a new follower copy: {:?}",
            s.out
        );
    }

    #[test]
    fn read_lease_invalidated_across_conf_change_and_inflight_rounds() {
        use crate::cluster_tests::{history, leased_cluster};
        use crate::testkit::GROUP;
        use plinth_core::control::ToEngine;

        // Part 1: proposing ChangeMembers immediately clears the lease and
        // blocks lease-based reads while the conf change is pending.
        {
            let (mut w, _helpers, a, _client, key) = leased_cluster();
            let b = (a + 1) % 3;
            let voters = vec![w.nodes[a].cfg.node, w.nodes[b].cfg.node];
            let now = w.now;
            let before = w.nodes[a].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("leader").lease_until();
            assert!(before > now, "leader should hold a read lease before ChangeMembers");

            let mut s = Sink::new(now, 0, 1);
            let (mut env, groups) = w.nodes[a].env();
            let g = groups.get_mut(&GROUP).expect("leader group");
            g.admin(Admin::ChangeMembers { group: GROUP, voters, learners: Vec::new() }, &mut env, &mut s);
            assert!(g.raft().expect("raft").has_pending_conf(), "conf change must be pending");
            assert_eq!(g.leader_mut().expect("leader").lease_until(), Mono(0), "proposing ChangeMembers must clear lease_until");

            let mut rs = Sink::new(now, 0, 1);
            g.client_request(ClientRef { conn: plinth_core::io::ConnId(99), id: 1 }, history(key), &mut env, &mut rs);
            assert!(rs.replies.is_empty(), "read while conf change is pending must not be answered from old lease");
        }

        // Part 2: applying ChangeMembers clears the old-quorum lease, and an
        // in-flight ReadIndex round started before the change cannot renew the
        // lease once it completes after apply_conf; a fresh round after does.
        {
            let (mut w, helpers, a, _client, key) = leased_cluster();
            let b = (a + 1) % 3;
            let voters = vec![w.nodes[a].cfg.node, w.nodes[b].cfg.node];
            let before = w.nodes[a].groups.get_mut(&GROUP).and_then(|g| g.leader_mut()).expect("leader").lease_until();
            assert!(before > w.now, "leader should hold a read lease before ChangeMembers");

            // Start an in-flight ReadIndex round R1 before ChangeMembers (using
            // `now = before` so it does not hit the active lease), drop its
            // outbound heartbeats, and detach it from raft's read_only queue so
            // periodic heartbeats cannot complete R1 before apply_conf.
            let r1_ctx = {
                let mut s = Sink::new(before, 0, 1);
                let (mut env, groups) = w.nodes[a].env();
                let g = groups.get_mut(&GROUP).expect("leader group");
                g.client_request(ClientRef { conn: plinth_core::io::ConnId(99), id: 2 }, history(key), &mut env, &mut s);
                let Store::Running(raw) = &mut g.store else { panic!("not running") };
                g.leader.as_mut().expect("leader").start_round(raw, &mut s);
                let mut ctx = None;
                raw.raft.msgs.retain(|m| {
                    if m.get_msg_type() == MessageType::MsgHeartbeat && !m.context.is_empty() {
                        ctx = Some(m.context.clone());
                        false
                    } else {
                        true
                    }
                });
                let ctx = ctx.expect("ReadIndex must emit MsgHeartbeat with context");
                raw.raft.read_only.advance(&ctx, &raft_logger());
                ctx
            };

            w.control(helpers[a], &ToEngine::Admin(Admin::ChangeMembers { group: GROUP, voters, learners: Vec::new() }));
            let applied = w.run_until(5_000, |w| {
                w.nodes[a]
                    .groups
                    .get(&GROUP)
                    .and_then(|g| g.raft())
                    .is_some_and(|r| r.prs().conf().voters().ids().iter().count() == 2 && !r.has_pending_conf())
            });
            assert!(applied, "ChangeMembers did not apply: {}", w.describe());

            let now = w.now;
            let (mut env, groups) = w.nodes[a].env();
            let g = groups.get_mut(&GROUP).expect("leader group");
            assert_eq!(g.leader_mut().expect("leader").lease_until(), Mono(0), "applying voter change must invalidate old-quorum lease");
            assert_eq!(g.leader_mut().expect("leader").rounds_out(), 1, "pre-change ReadIndex round R1 should still be pending");

            // Complete pre-change round R1 after apply_conf: must NOT renew lease.
            let mut s = Sink::new(now, 0, 1);
            let Store::Running(raw) = &mut g.store else { panic!("not running") };
            let committed = raw.raft.raft_log.committed;
            g.leader.as_mut().expect("leader").on_read_state(ReadState { index: committed, request_ctx: r1_ctx }, raw, &mut env, &mut s);
            assert_eq!(g.leader_mut().expect("leader").lease_until(), Mono(0), "pre-change ReadIndex round must not renew lease after conf change");

            // A fresh ReadIndex round started under the new voter set DOES renew the lease.
            let mut s2 = Sink::new(now, 0, 100);
            g.client_request(ClientRef { conn: plinth_core::io::ConnId(99), id: 3 }, history(key), &mut env, &mut s2);
            let Store::Running(raw) = &mut g.store else { panic!("not running") };
            let leader = g.leader.as_mut().expect("leader");
            leader.start_round(raw, &mut s2);
            let r2_ctx = raw
                .raft
                .msgs
                .iter()
                .rev()
                .find(|m| m.get_msg_type() == MessageType::MsgHeartbeat && !m.context.is_empty())
                .expect("fresh ReadIndex heartbeat")
                .context
                .clone();
            leader.on_read_state(ReadState { index: committed, request_ctx: r2_ctx }, raw, &mut env, &mut s2);
            assert!(leader.lease_until() > now, "fresh ReadIndex round after conf change must renew lease");
        }
    }

    /// `RawNode::lower_commit` must also lower `prev_hs.commit`, so when a new
    /// leader replaces a committed entry and re-commits at the same index,
    /// `Ready::hs()` emits the new commit and `RaftLog` advances
    /// `state.hard.commit` instead of staying stuck below `raft_log.committed`.
    #[test]
    fn lower_commit_lowers_prev_hs_so_recommit_at_same_index_emits_hs() {
        use crate::cluster_tests::{activate, ask, send};
        use crate::testkit::{serving_cluster_with, GROUP};
        use plinth_core::io::Listener;
        use plinth_kvtest::{key, Kv, KvReply};

        // Part 1: direct RawNode::lower_commit check.
        let store = raft::storage::MemStorage::new_with_conf_state(ConfState::from((vec![1, 2], vec![])));
        let entries: Vec<Entry> = (1..=5).map(|index| Entry { index, term: 1, ..Default::default() }).collect();
        store.wl().append(&entries).unwrap();
        store.wl().mut_hard_state().commit = 5;
        let cfg = raft_config(NodeId(1), GroupId(1), 7, &Tune::default(), 5);
        let mut raw = RawNode::new(&cfg, store, &raft_logger()).unwrap();
        raw.lower_commit(3);
        raw.raft.raft_log.commit_to(5);
        let rd = raw.ready();
        assert_eq!(rd.hs().map(|h| h.commit), Some(5), "Ready::hs must emit commit when re-committing at the old index");

        // Part 2: end-to-end Group::lower_lost_commit + replacing MsgAppend
        // re-committing at the same index in the same term after a heartbeat
        // already synced prev_hs.
        let (mut w, helpers, l) = serving_cluster_with::<Kv>(Tune::default());
        let k = key(13);
        activate(&mut w, helpers[l], k);
        let client = w.connect_test(l, Listener::Client);
        assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
        let f = (l + 1) % 3;
        let settled = w.run_until(5_000, |w| {
            w.nodes[f].groups.get(&GROUP).is_some_and(|g| {
                let Store::Running(raw) = &g.store else { return false };
                g.waiting.is_empty()
                    && !raw.has_ready()
                    && raw.raft.raft_log.committed >= 2
                    && raw.raft.raft_log.committed == raw.raft.raft_log.last_index()
            })
        });
        assert!(settled, "follower did not settle");

        let f_id = to_raft(GROUP, w.nodes[f].cfg.node);
        let other_id = to_raft(GROUP, w.nodes[(f + 1) % 3].cfg.node);
        let (term, committed, prev_term) = {
            let g = w.nodes[f].groups.get(&GROUP).expect("follower group");
            let Store::Running(raw) = &g.store else { panic!("not running") };
            let c = raw.raft.raft_log.committed;
            (raw.raft.term, c, raw.raft.raft_log.term(c - 1).expect("prev term"))
        };
        let new_term = term + 1;

        let mut s = Sink::new(w.now, 0, 1);
        let g = w.nodes[f].groups.get_mut(&GROUP).expect("follower group");
        let hb = RaftMessage {
            msg_type: MessageType::MsgHeartbeat.into(),
            from: other_id,
            to: f_id,
            term: new_term,
            commit: committed,
            ..Default::default()
        };
        g.on_raft_message(hb, &[], &mut s);
        g.one_ready(&mut s);

        let append = RaftMessage {
            msg_type: MessageType::MsgAppend.into(),
            from: other_id,
            to: f_id,
            term: new_term,
            index: committed - 1,
            log_term: prev_term,
            commit: committed,
            entries: vec![Entry { index: committed, term: new_term, ..Default::default() }],
            ..Default::default()
        };
        g.on_raft_message(append, &[], &mut s);
        g.one_ready(&mut s);

        let Store::Running(raw) = &g.store else { panic!("not running") };
        assert_eq!(raw.raft.raft_log.committed, committed);
        assert_eq!(
            raw.store().initial_state().unwrap().hard_state.commit,
            committed,
            "RaftLog hard.commit must advance back to {committed} after lower_lost_commit + re-commit"
        );
        let read = raw.store().committed_in_ram(LogIndex(committed), LogIndex(committed + 1), usize::MAX);
        assert_eq!(read.as_ref().map(Vec::len), Some(1), "re-committed entry at {committed} must be readable from committed_in_ram");
        assert_eq!(read.unwrap()[0].term, new_term);
    }

    /// `Raft::poll` must not declare `VoteResult::Won` for a `lost_tail`
    /// candidate whose log is behind `lost_tail_longer`, even when every voter
    /// of its (possibly stale) configuration grants or a strong quorum of peers
    /// unaware of the longer log grants.
    #[test]
    fn lost_tail_candidate_does_not_win_poll_while_deferring_to_longer_log() {
        let make = |id: u64, last: u64| {
            let store = raft::storage::MemStorage::new_with_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
            let entries: Vec<Entry> = (1..=last).map(|index| Entry { index, term: 1, ..Default::default() }).collect();
            store.wl().append(&entries).unwrap();
            let cfg = raft_config(NodeId(id), GroupId(1), 7, &Tune::default(), 0);
            let mut r = raft::Raft::new(&cfg, store, &raft_logger()).unwrap();
            r.become_follower(1, 0);
            r
        };
        let settle = |rs: &mut [raft::Raft<raft::storage::MemStorage>]| loop {
            let msgs: Vec<RaftMessage> = rs.iter_mut().flat_map(|r| std::mem::take(&mut r.msgs)).collect();
            if msgs.is_empty() {
                break;
            }
            for m in msgs {
                if (1..=3).contains(&m.to) {
                    let _ = rs[m.to as usize - 1].step(m);
                }
            }
        };
        let hup = |to: u64| RaftMessage { msg_type: MessageType::MsgHup.into(), to, ..Default::default() };

        // Case A: stale config {1, 2, 3} where 1 and 2 lost tail before
        // `lost_tail_may_vote` and learned non-voter 4 holds (term 1, index 6).
        // All three voters of {1, 2, 3} grant (weak + weak + strong), yet 1
        // must stay pending instead of winning via `tally_votes()`'s `all`.
        let mut rs = vec![make(1, 5), make(2, 5), make(3, 5)];
        rs[0].lost_tail = true;
        rs[1].lost_tail = true;
        for to in [1u64, 2] {
            let ask = RaftMessage {
                msg_type: MessageType::MsgRequestPreVote.into(),
                from: 4,
                to,
                term: 2,
                index: 6,
                log_term: 1,
                ..Default::default()
            };
            rs[to as usize - 1].step(ask).unwrap();
        }
        assert_eq!(rs[0].lost_tail_longer, (1, 6));
        rs[0].step(hup(1)).unwrap();
        settle(&mut rs);
        assert_ne!(rs[0].state, StateRole::Leader, "lost_tail candidate won via all-voter weak tally despite lost_tail_longer");

        // Case B: candidate 1 gave up waiting (`lost_tail_may_vote = true`) and
        // knows peer 4 holds (1, 6), while intact peers 2 and 3 have not heard
        // from 4 and grant strong votes: 1 must still defer while `lost_tail_longer` holds.
        let mut rs = vec![make(1, 5), make(2, 5), make(3, 5)];
        rs[0].lost_tail = true;
        rs[0].lost_tail_may_vote = true;
        let ask = RaftMessage {
            msg_type: MessageType::MsgRequestPreVote.into(),
            from: 4,
            to: 1,
            term: 2,
            index: 6,
            log_term: 1,
            ..Default::default()
        };
        rs[0].step(ask).unwrap();
        assert_eq!(rs[0].lost_tail_longer, (1, 6));
        rs[0].step(hup(1)).unwrap();
        settle(&mut rs);
        assert_ne!(rs[0].state, StateRole::Leader, "lost_tail candidate won via strong peer votes despite lost_tail_longer");

        // Once the node stops deferring (`lost_tail_longer = (0, 0)`), 1 can win.
        rs[0].lost_tail_longer = (0, 0);
        rs[0].step(hup(1)).unwrap();
        settle(&mut rs);
        assert_eq!(rs[0].state, StateRole::Leader, "candidate should win once lost_tail_longer is cleared");
    }

    /// In periodic-sync mode, `LogEvent::SyncWanted` fires on `Output::Write`
    /// before a mandatory per-segment `Step::Sync` (new-term `HardState`, vote
    /// change, snapshot, `is_alone()`). If `Node::start_syncfs` fires while
    /// `fdatasync` is still in flight, it clears `sync_noted` and snapshots
    /// stale `persisted`; when `Persisted(n)` later arrives with no subsequent
    /// `set_commit`/`set_applied` write, `Group` must re-note syncfs so
    /// `durable` advances instead of staying permanently stale.
    #[test]
    fn periodic_sync_updates_durable_after_mandatory_segment_sync_races_with_syncfs() {
        use crate::cluster_tests::{activate, ask, send, World};
        use crate::testkit::{created_cluster_on, nid, GROUP};
        use plinth_core::io::Listener;
        use plinth_kvtest::{key, KvItem, KvReply};

        let setup = |key_id: u64| {
            let (mut w, helpers) = created_cluster_on(World::with_config(3, |c| EngineConfig {
                sync_on_commit: false,
                periodic_sync_ms: 10,
                ..c
            }));
            assert!(w.run_until(10_000, |w| w.leader().is_some_and(|l| w.serving(l))), "{}", w.describe());
            let l = w.leader().expect("leader");
            let (f1, f2) = ((l + 1) % 3, (l + 2) % 3);
            let k = key(key_id);
            activate(&mut w, helpers[l], k);
            let client = w.connect_test(l, Listener::Client);
            assert!(matches!(ask(&mut w, client, 1, send(k, 1)), KvReply::Done { .. }));
            let old_term = w.nodes[l].group_status(GROUP).expect("leader status").term;
            let target = w.nodes[l].group_status(GROUP).expect("leader status").commit.0;
            assert!(
                w.run_until(2_000, |w| {
                    (0..3).all(|i| {
                        w.nodes[i].groups.get(&GROUP).is_some_and(|g| {
                            g.raft().is_some_and(|r| {
                                let p = r.raft_log.persisted;
                                p >= target
                                    && r.raft_log.last_index() == p
                                    && r.raft_log.committed == p
                                    && g.raft_applied == p
                                    && g.durable == (p, old_term)
                            })
                        })
                    })
                }),
                "initial durable did not settle: {}",
                w.describe()
            );
            let settled = w.nodes[f2].groups.get(&GROUP).and_then(|g| g.raft()).expect("f2 raft").raft_log.persisted;
            (w, f1, f2, old_term, settled)
        };

        // Part A: follower receiving an uncommitted new-term MsgAppend
        // (`hs.term` change queues mandatory `Step::Sync`, `commit` unchanged
        // so neither `set_commit` nor `set_applied` writes after `Persisted`).
        {
            let (mut w, f1, f2, old_term, target) = setup(21);
            let new_term = old_term + 1;
            w.cut = Some(f2);
            w.hold_syncs = Some((f2, "log/"));
            w.log_syncs.clear();

            let peer = w.connect_test(f2, Listener::Peer);
            w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Hello { node: nid(f1 as u64 + 1), addr: String::new() }));
            let append = RaftMessage {
                msg_type: MessageType::MsgAppend.into(),
                from: to_raft(GROUP, nid(f1 as u64 + 1)),
                to: to_raft(GROUP, nid(f2 as u64 + 1)),
                term: new_term,
                index: target,
                log_term: old_term,
                commit: target,
                entries: vec![Entry { index: target + 1, term: new_term, ..Entry::default() }],
                ..RaftMessage::default()
            };
            w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Raft { group: GROUP, msg: append.encode_to_vec() }));
            assert!(
                w.run_until(500, |w| !w.held_syncs.is_empty() && w.log_syncs.iter().any(|s| s.0 == f2 && s.2 == 0)),
                "Part A: expected start_syncfs to race with f2 mandatory Step::Sync: held={} syncs={:?}",
                w.held_syncs.len(),
                w.log_syncs
            );
            assert!(
                w.nodes[f2].groups.get(&GROUP).and_then(|g| g.raft()).is_some_and(|r| r.raft_log.last_index() == target + 1 && r.raft_log.persisted == target),
                "Part A: expected new-term entry still behind held Step::Sync"
            );

            w.land_held_syncs();
            let updated = w.run_until(500, |w| w.nodes[f2].groups.get(&GROUP).is_some_and(|g| g.durable == (target + 1, new_term)));
            assert!(
                updated,
                "Part A: durable stayed stale {:?} after new-term Step::Sync raced with start_syncfs",
                w.nodes[f2].groups.get(&GROUP).map(|g| g.durable)
            );
        }

        // Part B: follower installing a conflicting MsgSnapshot at
        // `index == raft_applied` with a higher term (`write_snapshot` queues
        // mandatory `Step::Sync`, `index > raft_applied` is false and `commit`
        // is already `index`, so neither `set_commit` nor `set_applied` runs).
        {
            let (mut w, f1, f2, old_term, target) = setup(22);
            let new_term = old_term + 1;
            let cs = w.nodes[f2].groups.get(&GROUP).and_then(|g| g.raft()).expect("f2 raft").prs().conf().to_conf_state();
            assert_eq!(w.nodes[f2].groups.get(&GROUP).expect("f2 group").raft_applied, target);

            w.cut = Some(f2);
            w.hold_syncs = Some((f2, "log/"));
            w.log_syncs.clear();

            let mut snap = raft::eraftpb::Snapshot::default();
            let meta = snap.mut_metadata();
            (meta.index, meta.term) = (target, new_term);
            meta.set_conf_state(cs);
            snap.data = plinth_log::encode_marker(&SnapshotMarker { index: LogIndex(target), term: new_term });
            let msg = RaftMessage {
                msg_type: MessageType::MsgSnapshot.into(),
                from: to_raft(GROUP, nid(f1 as u64 + 1)),
                to: to_raft(GROUP, nid(f2 as u64 + 1)),
                term: new_term,
                snapshot: Some(snap),
                ..RaftMessage::default()
            };
            let peer = w.connect_test(f2, Listener::Peer);
            w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Hello { node: nid(f1 as u64 + 1), addr: String::new() }));
            w.send_test(peer, &to_bytes(&PeerMsg::<KvItem>::Raft { group: GROUP, msg: msg.encode_to_vec() }));
            assert!(
                w.run_until(500, |w| !w.held_syncs.is_empty() && w.log_syncs.iter().any(|s| s.0 == f2 && s.2 == 0)),
                "Part B: expected start_syncfs to race with f2 snapshot Step::Sync: held={} syncs={:?}",
                w.held_syncs.len(),
                w.log_syncs
            );

            w.land_held_syncs();
            let updated = w.run_until(500, |w| w.nodes[f2].groups.get(&GROUP).is_some_and(|g| g.durable == (target, new_term)));
            assert!(
                updated,
                "Part B: durable stayed stale {:?} after snapshot Step::Sync raced with start_syncfs",
                w.nodes[f2].groups.get(&GROUP).map(|g| g.durable)
            );
        }
    }
}
