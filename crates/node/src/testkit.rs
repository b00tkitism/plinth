//! Node internals for tests, and the cluster harness: three `Node`s, an
//! in-memory disk each, an in-memory network and a virtual clock (the full
//! simulator with faults lives in crate `sim`). Built for this crate's
//! tests and, with feature `testkit`, for the tests of engine crates: not
//! a stable API.

use crate::conns::Kind;
use crate::{ClientFrameFor, Node, NodeEngine};
use plinth_state::State;
use plinth_core::config::{EngineConfig, Tune};
use plinth_core::control::{Admin, AdminError, FromEngine, GroupStatus, Role, ToEngine, Uploaded};
use plinth_core::io::{ConnId, FileId, Input, IoError, Listener, Machine, Output, Token};
use plinth_core::{DcId, GroupId, LogIndex, MapEpoch, Mono, NodeId, VShardId, VSHARDS};
use plinth_wire::{frame_into, from_bytes, to_bytes, ClientFrame, FrameReader};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub use crate::admission::UNAPPLIED_BYTES_MAX;
pub use crate::fds::READ_QUEUE_WAIT_MS;
pub use crate::load::LoadGen;

/// Node state that the tests of engine crates read or set.
impl<E: NodeEngine> Node<E> {
    /// The status of group `g`, if this node is a member.
    pub fn group_status(&self, g: GroupId) -> Option<GroupStatus> {
        self.groups.get(&g).map(|x| x.status())
    }

    /// Group `g`'s raft view of ids: this member's raft id, the voters'
    /// (sorted) and the leader's (0 = none); `None` before raft runs.
    pub fn raft_ids(&self, g: GroupId) -> Option<(u64, Vec<u64>, u64)> {
        self.groups.get(&g).and_then(|x| x.raft_ids())
    }

    /// Group `g`'s members as node ids (empty before raft runs).
    pub fn group_members(&self, g: GroupId) -> Vec<NodeId> {
        self.groups.get(&g).map(|x| x.members()).unwrap_or_default()
    }

    /// The leader node `g` names in its hints, if any.
    pub fn group_leader_hint(&self, g: GroupId) -> Option<NodeId> {
        self.groups.get(&g).and_then(|x| x.leader_hint())
    }

    /// The state of the leader side of group `g`, if this node leads it.
    pub fn leader_state(&self, g: GroupId) -> Option<&State<E>> {
        self.groups.get(&g).and_then(|x| x.leader_side()).map(|l| l.state())
    }

    /// Key `k` of group `g`'s leader refers to `bytes` of block file `f`
    /// and is out of RAM (`BlockFiles::debug_out_of_ram`), for engines whose
    /// units refer to no block file. False unless this node leads `g`.
    pub fn debug_key_out_of_ram(&mut self, g: GroupId, f: plinth_core::cold::FileId, k: plinth_core::Key, bytes: u64) -> bool {
        let Some(l) = self.groups.get_mut(&g).and_then(|x| x.leader_mut()) else { return false };
        l.state_mut().sh.units.cold.debug_out_of_ram(f, plinth_state::store::bkey(k), bytes);
        true
    }

    /// Timers of group `g`'s leader being fired, and the timer steps the
    /// engine prepared for it; `None` unless this node leads `g`.
    pub fn leader_timers(&self, g: GroupId) -> Option<(usize, usize)> {
        self.groups.get(&g).and_then(|x| x.leader_side()).map(|l| (l.timers_len(), l.timer_steps()))
    }

    /// Count `bytes` (signed) more as proposed and not yet applied by
    /// group `g`'s leader: admission sees the load; false unless this
    /// node leads `g`.
    pub fn add_unapplied(&mut self, g: GroupId, bytes: isize) -> bool {
        self.groups.get_mut(&g).and_then(|x| x.leader_mut()).map(|l| l.add_unapplied(bytes)).is_some()
    }

    /// Bound the RAM cache of group `g`'s leader to `bytes` of units
    /// (`units_ram_mib` to the byte); false unless this node leads `g`.
    pub fn set_units_budget(&mut self, g: GroupId, bytes: usize) -> bool {
        self.groups.get_mut(&g).and_then(|x| x.leader_mut()).map(|l| l.set_units_budget(bytes)).is_some()
    }

    /// Group `g`'s leader is to take a snapshot past `past`, as after a member
    /// change there; false unless this node leads `g`.
    pub fn snapshot_soon(&mut self, g: GroupId, past: u64) -> bool {
        self.groups.get_mut(&g).and_then(|x| x.leader_mut()).map(|l| l.snapshot_soon(past)).is_some()
    }

    /// Set the memory budget.
    pub fn set_memory_mib(&mut self, mib: u64) {
        self.cfg.memory_mib = mib;
    }

    /// Replace the disk reads with ones of these bounds (open handles,
    /// reads in flight).
    pub fn set_disk_bounds(&mut self, handles: usize, reads: usize) {
        self.disk = crate::fds::DiskReads::with_bounds(handles, reads);
    }

    /// Replace the disk read slots with ones of these bounds: reads in
    /// flight, and jobs waiting for them (a small queue refuses new jobs
    /// sooner, `ReadFail::Busy`).
    pub fn set_read_slots(&mut self, reads: usize, queue: usize) {
        self.disk.slots = crate::fds::ReadSlots::new(reads, queue);
    }

    /// Take `units` disk read slots; false when they are not free.
    pub fn take_read_slots(&mut self, units: usize) -> bool {
        self.disk.slots.take(units)
    }

    /// Give back `units` disk read slots.
    pub fn release_read_slots(&mut self, units: usize) {
        self.disk.slots.release(units);
    }

    /// Queue a job of `units` for a read slot on the prepares lane, as
    /// group `g`; false when it cannot wait.
    pub fn queue_read_job(&mut self, g: GroupId, units: usize, now: Mono) -> bool {
        self.disk.slots.enqueue(g, crate::fds::Lane::Prepares, units, now)
    }

    /// Drop `units` queued read jobs.
    pub fn drop_read_jobs(&mut self, units: usize) {
        self.disk.slots.unqueued(units);
    }

    /// Disk read jobs holding a slot, and waiting for one.
    pub fn read_jobs(&self) -> (usize, usize) {
        (self.disk.slots.in_flight(), self.disk.slots.queued())
    }

    /// Read jobs since the last call that waited for a slot, and those
    /// dropped unread after waiting `READ_QUEUE_WAIT_MS`.
    pub fn take_read_waits(&mut self) -> (u64, u64) {
        let n = self.disk.slots.take_counts();
        (n.queued, n.expired)
    }

    /// Cached read handles in use.
    pub fn pinned_handles(&self) -> usize {
        self.disk.fds.pinned()
    }

    /// Reads served by a cached handle and reads that opened their file,
    /// since the last call.
    pub fn take_read_opens(&mut self) -> (u64, u64) {
        let n = self.disk.fds.take_counts();
        (n.hits, n.misses)
    }

    /// Some connection is subscribed to group `g` here.
    pub fn has_subscribers(&self, g: GroupId) -> bool {
        self.subs.wants(g)
    }

    /// Feed asks held (in flight or parked).
    pub fn feed_asks(&self) -> usize {
        self.feeds.len()
    }
}

/// The delivery streams' source and destination sides.
pub mod outbox {
    pub use crate::outbox::*;
}

pub const GROUP: GroupId = GroupId(1);

/// Group 1 of DC 1, the DC of every node here (`nid`): unlike `GROUP` (in
/// no DC), its raft ids are the members' numbers (`raft_id`). Set as
/// `World::group` before `created_cluster_on`.
pub const DC_GROUP: GroupId = GroupId(1 << GroupId::DC_SHIFT | 1);

/// In-memory files of one node.
#[derive(Default)]
pub struct Disk {
    pub files: BTreeMap<String, Vec<u8>>,
    pub dirs: BTreeSet<String>,
    pub open: BTreeMap<u64, String>,
    pub next_file: u64,
    /// Writes to files under this prefix fail with `NoSpace`.
    pub full_under: Option<String>,
    /// Reads of files under this prefix fail with an IO error (EIO).
    pub bad_under: Option<String>,
    /// Reads of this file at or behind this offset fail, until it is
    /// written there.
    pub bad_from: Option<(String, u64)>,
    /// Listings and opens under this prefix find no descriptor free
    /// (EMFILE), this many times.
    pub no_fds: Option<(String, u32)>,
}

impl Disk {
    /// True if a listing or an open of `path` finds no descriptor free.
    fn short_of_fds(&mut self, path: &str) -> bool {
        match &mut self.no_fds {
            Some((under, left)) if *left > 0 && path.starts_with(under.as_str()) => {
                *left -= 1;
                true
            }
            _ => false,
        }
    }

    /// Rename a directory with everything in it; one with files at `to` is
    /// not replaced.
    pub fn rename_dir(&mut self, from: &str, to: &str) -> Result<(), IoError> {
        let below = |path: &str, dir: &str| path.strip_prefix(dir).is_some_and(|rest| rest.starts_with('/'));
        if !self.dirs.contains(from) {
            return Err(IoError::NotFound);
        }
        if self.files.keys().chain(&self.dirs).any(|p| below(p, to)) {
            return Err(IoError::Os(39));
        }
        let moved = |path: &str| match path.strip_prefix(from) {
            Some(rest) if rest.is_empty() || rest.starts_with('/') => format!("{to}{rest}"),
            _ => path.to_string(),
        };
        self.files = std::mem::take(&mut self.files).into_iter().map(|(p, f)| (moved(&p), f)).collect();
        self.dirs = std::mem::take(&mut self.dirs).iter().map(|p| moved(p)).collect();
        self.open.values_mut().for_each(|p| *p = moved(p));
        Ok(())
    }

    pub fn make_parents(&mut self, path: &str) {
        let mut at = 0;
        while let Some(i) = path[at..].find('/') {
            self.dirs.insert(path[..at + i].to_string());
            at += i + 1;
        }
    }

    pub fn open(&mut self, path: &str, create: bool) -> Result<(FileId, u64), IoError> {
        if !self.files.contains_key(path) {
            if !create {
                return Err(IoError::NotFound);
            }
            self.make_parents(path);
            self.files.insert(path.to_string(), Vec::new());
        }
        self.next_file += 1;
        self.open.insert(self.next_file, path.to_string());
        let len = self.files.get(path).map_or(0, |f| f.len() as u64);
        Ok((FileId(self.next_file), len))
    }

    pub fn file(&mut self, file: FileId) -> Option<&mut Vec<u8>> {
        let path = self.open.get(&file.0)?;
        self.files.get_mut(path)
    }

    pub fn list(&self, path: &str) -> Result<Vec<String>, IoError> {
        if !self.dirs.contains(path) {
            return Err(IoError::NotFound);
        }
        let prefix = format!("{}/", path);
        let mut names = BTreeSet::new();
        for p in self.files.keys().chain(self.dirs.iter()) {
            if let Some(rest) = p.strip_prefix(&prefix) {
                if let Some(first) = rest.split('/').next() {
                    names.insert(first.to_string());
                }
            }
        }
        Ok(names.into_iter().collect())
    }
}

/// The other end of a connection.
#[derive(Clone, Copy, Debug)]
pub enum End {
    Node(usize, ConnId),
    Test(u64),
}

/// Three nodes, their disks, the network and the clock.
pub struct World<E: NodeEngine> {
    pub nodes: Vec<Node<E>>,
    pub addrs: Vec<String>,
    pub disks: Vec<Disk>,
    pub now: Mono,
    pub queue: VecDeque<(usize, Input)>,
    pub timers: BTreeMap<(Mono, u64), (usize, Token)>,
    pub timer_seq: u64,
    pub links: BTreeMap<(usize, u64), End>,
    pub next_conn: u64,
    /// Frames received by test endpoints.
    pub inbox: BTreeMap<u64, (FrameReader, Vec<Vec<u8>>)>,
    /// Node cut off from the others: data between it and them is dropped.
    pub cut: Option<usize>,
    /// Node paused: its inputs and timers wait in `held` (the clock goes on).
    pub frozen: Option<usize>,
    /// Nodes gone for good: what is for them is lost.
    pub dead: BTreeSet<usize>,
    pub held: Vec<(usize, Input)>,
    /// Log syncs issued, as (node, step, group, the step was a node-wide
    /// timer); a syncfs is group 0. A step is one `handle` call.
    pub log_syncs: Vec<(usize, u64, u64, bool)>,
    pub steps: u64,
    /// Nodes whose syncfs calls do not land until `land_held_syncfs`.
    pub hold_syncfs: Vec<usize>,
    pub held_syncfs: Vec<(usize, Input)>,
    /// Node whose syncs of files under a prefix do not land until
    /// `land_held_syncs`.
    pub hold_syncs: Option<(usize, &'static str)>,
    pub held_syncs: Vec<(usize, Input)>,
    /// The group `created_cluster_on`, `leader`, `serving` and `describe`
    /// work on (`GROUP` unless a test sets another).
    pub group: GroupId,
    /// No node has spare time (peak load): `Machine::idle` is never called.
    pub no_spare_time: bool,
    /// Spare-time slices handed out (`Machine::idle`), per node.
    pub idles: Vec<u64>,
    /// How far each node's wall clock is ahead of `now`, in ms.
    pub wall_ahead_ms: Vec<u64>,
}

impl<E: NodeEngine> World<E> {
    pub fn new(n: usize) -> Self {
        Self::with_tune(n, Tune::default())
    }

    /// `n` nodes with tuning `tune`.
    pub fn with_tune(n: usize, tune: Tune) -> Self {
        Self::with_config(n, |c| EngineConfig { tune: tune.clone(), ..c })
    }

    /// `n` nodes, each with `config(node)` passed through `f`.
    pub fn with_config(n: usize, f: impl Fn(EngineConfig) -> EngineConfig) -> Self {
        let mut w = World {
            nodes: Vec::new(),
            addrs: Vec::new(),
            disks: Vec::new(),
            now: Mono(1_000_000_000),
            queue: VecDeque::new(),
            timers: BTreeMap::new(),
            timer_seq: 0,
            links: BTreeMap::new(),
            next_conn: 100,
            inbox: BTreeMap::new(),
            cut: None,
            frozen: None,
            dead: BTreeSet::new(),
            held: Vec::new(),
            log_syncs: Vec::new(),
            steps: 0,
            hold_syncfs: Vec::new(),
            held_syncfs: Vec::new(),
            hold_syncs: None,
            held_syncs: Vec::new(),
            group: GROUP,
            no_spare_time: false,
            idles: vec![0; n],
            wall_ahead_ms: vec![0; n],
        };
        for i in 0..n {
            let cfg = f(config(i as u64 + 1));
            w.addrs.push(cfg.peer_addr.clone());
            w.nodes.push(Node::new(cfg, 1_000 + i as u64));
            w.disks.push(Disk::default());
            w.queue.push_back((i, Input::Start));
        }
        // No group starts before the engine knows what is on its disk.
        w.quiesce();
        w
    }

    pub fn conn_id(&mut self) -> u64 {
        self.next_conn += 1;
        self.next_conn
    }

    /// Open a test connection (client or helper) to node `i`.
    pub fn connect_test(&mut self, i: usize, listener: Listener) -> u64 {
        let node_conn = self.conn_id();
        let test = self.conn_id();
        self.links.insert((i, node_conn), End::Test(test));
        self.inbox.insert(test, (FrameReader::new(64 << 20), Vec::new()));
        self.queue.push_back((i, Input::Accepted { conn: ConnId(node_conn), listener }));
        test
    }

    pub fn send_test(&mut self, test: u64, payload: &[u8]) {
        self.send_test_frames(test, &[payload]);
    }

    /// Send `payloads` as frames of one read: the node handles them in one turn.
    pub fn send_test_frames(&mut self, test: u64, payloads: &[&[u8]]) {
        let found = self.links.iter().find(|(_, e)| matches!(e, End::Test(t) if *t == test)).map(|(k, _)| *k);
        let Some((i, conn)) = found else { return };
        let mut data = Vec::new();
        for payload in payloads {
            frame_into(payload, &mut data);
        }
        self.queue.push_back((i, Input::Received { conn: ConnId(conn), data }));
    }

    pub fn control(&mut self, helper: u64, msg: &ToEngine) {
        self.send_test(helper, &to_bytes(msg));
    }

    pub fn take_frames(&mut self, test: u64) -> Vec<Vec<u8>> {
        self.inbox.get_mut(&test).map(|(_, f)| std::mem::take(f)).unwrap_or_default()
    }

    /// Handle one input or fire one timer. False when nothing is left.
    pub fn step(&mut self) -> bool {
        let (i, input) = match self.queue.pop_front() {
            Some(x) => x,
            None => {
                // No input is waiting: spare time, before the clock moves on.
                if self.spare_slice() {
                    return true;
                }
                let Some(((at, _), (i, token))) = self.timers.pop_first() else { return false };
                self.now = self.now.max(at);
                (i, Input::Timer { token })
            }
        };
        if self.dead.contains(&i) {
            return true;
        }
        if self.frozen == Some(i) {
            self.held.push((i, input));
            return true;
        }
        let mut out = Vec::new();
        let wall = self.now.0 / 1_000_000 + self.wall_ahead_ms[i];
        let node_timer = matches!(&input, Input::Timer { token } if token.group == 0);
        self.nodes[i].handle(self.now, wall, input, &mut out);
        self.steps += 1;
        for o in &out {
            match o {
                Output::Sync { token, .. } if token.tag == plinth_core::io::tag::LOG => {
                    self.log_syncs.push((i, self.steps, token.group, node_timer));
                }
                Output::SyncFs { .. } => self.log_syncs.push((i, self.steps, 0, node_timer)),
                _ => {}
            }
        }
        for o in out {
            self.output(i, o);
        }
        true
    }

    /// One spare-time slice of the first node that wants one (`Machine::idle`).
    fn spare_slice(&mut self) -> bool {
        if self.no_spare_time {
            return false;
        }
        let Some(i) = (0..self.nodes.len()).find(|i| self.frozen != Some(*i) && !self.dead.contains(i) && self.nodes[*i].wants_idle()) else { return false };
        let mut out = Vec::new();
        let wall = self.now.0 / 1_000_000 + self.wall_ahead_ms[i];
        self.nodes[i].idle(self.now, wall, &mut out);
        self.idles[i] += 1;
        self.steps += 1;
        for o in out {
            self.output(i, o);
        }
        true
    }

    pub fn output(&mut self, i: usize, o: Output) {
        let disk = &mut self.disks[i];
        let done = match o {
            Output::Connect { token, addr } => {
                match self.addrs.iter().position(|a| *a == addr) {
                    Some(j) => {
                        let (a, b) = (self.conn_id(), self.conn_id());
                        self.links.insert((i, a), End::Node(j, ConnId(b)));
                        self.links.insert((j, b), End::Node(i, ConnId(a)));
                        self.queue.push_back((j, Input::Accepted { conn: ConnId(b), listener: Listener::Peer }));
                        Input::Connected { token, conn: ConnId(a) }
                    }
                    None => Input::ConnectFailed { token },
                }
            }
            // No send queue here: both classes arrive in the order sent.
            Output::Send { conn, data } | Output::SendBulk { conn, data } => {
                match self.links.get(&(i, conn.0)).copied() {
                    Some(End::Node(j, _)) if self.cut.is_some_and(|x| x == i || x == j) => {}
                    Some(End::Node(j, c)) => self.queue.push_back((j, Input::Received { conn: c, data })),
                    Some(End::Test(t)) => {
                        if let Some((reader, frames)) = self.inbox.get_mut(&t) {
                            reader.push(&data);
                            while let Ok(Some(f)) = reader.next_frame() {
                                frames.push(f);
                            }
                        }
                    }
                    None => {}
                }
                return;
            }
            Output::Close { conn } => {
                if let Some(End::Node(j, c)) = self.links.remove(&(i, conn.0)) {
                    self.links.remove(&(j, c.0));
                    self.queue.push_back((j, Input::Closed { conn: c }));
                }
                Input::Closed { conn }
            }
            Output::Open { token, path, .. } if disk.short_of_fds(&path) => Input::Opened { token, result: Err(IoError::Os(24)) },
            Output::Open { token, path, create } => Input::Opened { token, result: disk.open(&path, create) },
            Output::Write { token, file, offset, data } => {
                let full = disk.open.get(&file.0).zip(disk.full_under.as_ref()).is_some_and(|(p, pre)| p.starts_with(pre.as_str()));
                let end = offset + data.len() as u64;
                disk.bad_from.take_if(|(bad, from)| disk.open.get(&file.0) == Some(bad) && end > *from);
                let result = match disk.file(file) {
                    Some(_) if full => Err(IoError::NoSpace),
                    Some(f) => {
                        let end = offset as usize + data.len();
                        if f.len() < end {
                            f.resize(end, 0);
                        }
                        f[offset as usize..end].copy_from_slice(&data);
                        Ok(())
                    }
                    None => Err(IoError::Os(9)),
                };
                Input::Written { token, result }
            }
            // A reservation changes nothing visible.
            Output::Allocate { token, file, .. } => {
                let result = if disk.file(file).is_some() { Ok(()) } else { Err(IoError::Os(9)) };
                Input::Allocated { token, result }
            }
            Output::Sync { token, file } => {
                let result = if disk.open.contains_key(&file.0) { Ok(()) } else { Err(IoError::Os(9)) };
                let path = disk.open.get(&file.0).map_or("", String::as_str);
                if self.hold_syncs.is_some_and(|(n, prefix)| n == i && path.starts_with(prefix)) {
                    self.held_syncs.push((i, Input::Synced { token, result }));
                    return;
                }
                Input::Synced { token, result }
            }
            Output::Read { token, file, offset, len } => {
                let path = disk.open.get(&file.0);
                let bad = path.zip(disk.bad_under.as_ref()).is_some_and(|(p, pre)| p.starts_with(pre.as_str()))
                    || path.zip(disk.bad_from.as_ref()).is_some_and(|(p, (bad, from))| p == bad && offset + u64::from(len) > *from);
                let result = match disk.file(file) {
                    Some(_) if bad => Err(IoError::Os(5)),
                    Some(f) => {
                        let start = (offset as usize).min(f.len());
                        let end = (start + len as usize).min(f.len());
                        Ok(f[start..end].to_vec())
                    }
                    None => Err(IoError::Os(9)),
                };
                Input::Read { token, result }
            }
            Output::CloseFile { file } => {
                disk.open.remove(&file.0);
                return;
            }
            Output::List { token, path } if disk.short_of_fds(&path) => Input::Listed { token, result: Err(IoError::Os(24)) },
            Output::List { token, path } => Input::Listed { token, result: disk.list(&path) },
            Output::Remove { token, path } => {
                let result = if disk.files.remove(&path).is_some() || disk.dirs.remove(&path) { Ok(()) } else { Err(IoError::NotFound) };
                Input::Done { token, result }
            }
            Output::RemoveDir { token, path } => {
                let result = match disk.list(&path) {
                    Ok(names) if !names.is_empty() => Err(IoError::Os(39)),
                    _ if disk.dirs.remove(&path) => Ok(()),
                    _ => Err(IoError::NotFound),
                };
                Input::Done { token, result }
            }
            Output::Rename { token, from, to } => {
                let result = match disk.files.remove(&from) {
                    Some(f) => {
                        disk.make_parents(&to);
                        disk.files.insert(to.clone(), f);
                        for p in disk.open.values_mut() {
                            if *p == from {
                                *p = to.clone();
                            }
                        }
                        Ok(())
                    }
                    None => disk.rename_dir(&from, &to),
                };
                Input::Done { token, result }
            }
            Output::SyncDir { token, .. } => Input::Done { token, result: Ok(()) },
            Output::SyncFs { token } if self.hold_syncfs.contains(&i) => {
                self.held_syncfs.push((i, Input::Synced { token, result: Ok(()) }));
                return;
            }
            Output::SyncFs { token } => Input::Synced { token, result: Ok(()) },
            Output::SetTimer { token, at } => {
                self.timer_seq += 1;
                self.timers.insert((at.max(self.now), self.timer_seq), (i, token));
                return;
            }
        };
        self.queue.push_back((i, done));
    }

    /// Syncfs calls land again, the held ones first.
    pub fn land_held_syncfs(&mut self) {
        self.hold_syncfs.clear();
        self.queue.extend(self.held_syncfs.drain(..));
    }

    /// File syncs land again, the held ones first.
    pub fn land_held_syncs(&mut self) {
        self.hold_syncs = None;
        self.queue.extend(self.held_syncs.drain(..));
    }

    /// Run until `cond` holds or `ms` of virtual time pass.
    pub fn run_until(&mut self, ms: u64, mut cond: impl FnMut(&mut Self) -> bool) -> bool {
        let deadline = self.now.plus_ms(ms);
        for _ in 0..5_000_000 {
            if cond(self) {
                return true;
            }
            if self.now > deadline || !self.step() {
                return false;
            }
        }
        false
    }

    /// Handle every queued input and every timer already due (wakes),
    /// without moving the clock. False if it never got quiet.
    pub fn quiesce(&mut self) -> bool {
        for _ in 0..1_000_000 {
            let due = self.timers.first_key_value().is_some_and(|((at, _), _)| *at <= self.now);
            if self.queue.is_empty() && !due {
                return true;
            }
            self.step();
        }
        false
    }

    /// Restart node `i` as a new process with `cfg` (a new `boot_id` is a
    /// machine reboot): its files stay, as everything here is synced; its
    /// connections, timers and queued inputs go, and the other ends of its
    /// peer links see them close. Test connections to it are gone too:
    /// open new ones.
    pub fn restart(&mut self, i: usize, cfg: EngineConfig) {
        let mine: Vec<(usize, u64)> = self.links.keys().filter(|(n, _)| *n == i).copied().collect();
        for key in mine {
            if let Some(End::Node(j, c)) = self.links.remove(&key) {
                self.links.remove(&(j, c.0));
                self.queue.push_back((j, Input::Closed { conn: c }));
            }
        }
        self.queue.retain(|(n, _)| *n != i);
        self.held.retain(|(n, _)| *n != i);
        self.timers.retain(|_, (n, _)| *n != i);
        self.disks[i].open.clear();
        self.nodes[i] = Node::new(cfg, 2_000 + i as u64);
        self.queue.push_back((i, Input::Start));
    }

    /// Resume the paused node: it gets, in order, what was queued for it
    /// since, then everything held while it was paused.
    pub fn thaw(&mut self) {
        self.frozen = None;
        let held = std::mem::take(&mut self.held);
        self.queue.extend(held);
    }

    /// Node `at`'s connection accepted from node `from` (after its Hello).
    pub fn peer_in_conn(&self, at: usize, from: usize) -> Option<ConnId> {
        self.links.iter().find_map(|((i, c), end)| {
            let linked = *i == at && matches!(end, End::Node(j, _) if *j == from);
            let kind = self.nodes[at].conns.get(ConnId(*c)).map(|conn| conn.kind);
            (linked && kind == Some(Kind::PeerIn { from: Some(self.nodes[from].cfg.node) })).then_some(ConnId(*c))
        })
    }

    /// One line per node for assert messages: exit flag and group status.
    pub fn describe(&self) -> String {
        (0..self.nodes.len())
            .map(|i| format!("node {}: exit={} {:?}", i + 1, self.nodes[i].should_exit(), self.nodes[i].groups.get(&self.group).map(|g| g.status())))
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// True once node `i` leads the group and serves (state loaded and
    /// caught up with its term).
    pub fn serving(&self, i: usize) -> bool {
        self.nodes[i].groups.get(&self.group).is_some_and(|g| {
            let st = g.status();
            st.role == Role::Leader && !st.loading
        })
    }

    pub fn leader(&self) -> Option<usize> {
        let leaders: Vec<usize> = (0..self.nodes.len())
            .filter(|i| self.nodes[*i].groups.get(&self.group).is_some_and(|g| g.status().role == Role::Leader))
            .collect();
        (leaders.len() == 1).then(|| leaders[0])
    }
}

/// Node `n` of DC 1, where every test world here runs (`n` = 0 is in no
/// DC's range).
pub fn nid(n: u64) -> NodeId {
    NodeId(1 << GroupId::DC_SHIFT | n)
}

pub fn config(node: u64) -> EngineConfig {
    EngineConfig {
        node: nid(node),
        dc: DcId(1),
        data_dir: "data".into(),
        core: None,
        client_addr: format!("c{}", node),
        peer_addr: format!("p{}", node),
        control_addr: format!("h{}", node),
        sync_on_commit: true,
        periodic_sync_ms: 10,
        voters: Default::default(),
        boot_id: 1,
        memory_mib: 1024,
        read_only: false,
        tune: Tune::default(),
        load: None,
    }
}

pub fn admin_results<E: NodeEngine>(w: &mut World<E>, helper: u64) -> Vec<(Admin, Result<(), AdminError>)> {
    w.take_frames(helper)
        .iter()
        .filter_map(|f| match from_bytes::<FromEngine>(f) {
            Ok(FromEngine::AdminDone { admin, result }) => Some((admin, result)),
            _ => None,
        })
        .collect()
}

/// Replies the test client got, single or batched (several replies made
/// in one engine call go out as one `ReplyBatch` frame).
pub fn client_replies<E: NodeEngine>(w: &mut World<E>, client: u64) -> Vec<(u64, E::Reply)> {
    w.take_frames(client)
        .iter()
        .flat_map(|f| match from_bytes::<ClientFrameFor<E>>(f) {
            Ok(ClientFrame::Reply { id, reply }) => vec![(id, reply)],
            Ok(ClientFrame::ReplyBatch { items }) => items,
            _ => Vec::new(),
        })
        .collect()
}

/// Three nodes with group `GROUP` (`World::group`) created on all of them: the world and
/// the helper connections.
pub fn created_cluster<E: NodeEngine>() -> (World<E>, Vec<u64>) {
    created_cluster_with(Tune::default())
}

/// `created_cluster` with tuning `tune`.
pub fn created_cluster_with<E: NodeEngine>(tune: Tune) -> (World<E>, Vec<u64>) {
    created_cluster_on(World::with_tune(3, tune))
}

/// `created_cluster` on world `w` (its disks may hold files already).
pub fn created_cluster_on<E: NodeEngine>(mut w: World<E>) -> (World<E>, Vec<u64>) {
    let helpers: Vec<u64> = (0..3).map(|i| w.connect_test(i, Listener::Control)).collect();
    let voters = vec![nid(1), nid(2), nid(3)];
    let group = w.group;
    let all: Vec<(VShardId, GroupId, MapEpoch)> = (0..VSHARDS as u16).map(|v| (VShardId(v), group, MapEpoch(1))).collect();
    for (i, h) in helpers.iter().enumerate() {
        for (j, addr) in w.addrs.clone().into_iter().enumerate() {
            if i != j {
                w.control(*h, &ToEngine::PeerAddr { node: nid(j as u64 + 1), addr });
            }
        }
        w.control(*h, &ToEngine::Map { dc: DcId(1), epoch: MapEpoch(1), entries: all.clone() });
        w.control(*h, &ToEngine::Admin(Admin::CreateGroup { group, voters: voters.clone(), learners: vec![] }));
    }

    // Group creation is answered on every node.
    let mut created = BTreeSet::new();
    assert!(w.run_until(5_000, |w| {
        for (i, h) in helpers.iter().enumerate() {
            if admin_results(w, *h).iter().any(|(a, r)| matches!(a, Admin::CreateGroup { .. }) && r.is_ok()) {
                created.insert(i);
            }
        }
        created.len() == 3
    }), "group creation not answered: {}", w.describe());
    (w, helpers)
}

/// `created_cluster` with a serving leader; also the leader's index.
pub fn serving_cluster<E: NodeEngine>() -> (World<E>, Vec<u64>, usize) {
    serving_cluster_with(Tune::default())
}

/// `serving_cluster` with tuning `tune`.
pub fn serving_cluster_with<E: NodeEngine>(tune: Tune) -> (World<E>, Vec<u64>, usize) {
    let (mut w, helpers) = created_cluster_with(tune);
    // Exactly one leader within a few election timeouts.
    assert!(w.run_until(20_000, |w| w.leader().is_some()), "no leader elected: {}", w.describe());
    let l = w.leader().unwrap_or(0);
    // Admin log steps on a loading leader are refused; the helper retries.
    // The test waits for the leader to serve instead.
    assert!(w.run_until(10_000, |w| w.serving(l)), "leader never served: {}", w.describe());
    (w, helpers, l)
}

/// Stands in for the helper and S3 of node `i` (connection `helper`):
/// answers every upload as verified in DC 1 when `verify`, and serves
/// fetches. A snapshot fetch gets, as the helper does, the whole state
/// merged from the group's uploaded chain (`snaps`, by index) up to the
/// first snapshot index S at or above the index asked for, and S; a warm
/// segment is copied from node `src`'s disk. Returns the snapshot fetches
/// as (index asked for, S).
pub fn serve<E: NodeEngine>(w: &mut World<E>, i: usize, helper: u64, verify: bool, snaps: &BTreeMap<u64, Vec<u8>>, src: usize) -> Vec<(u64, u64)> {
    let mut bases = Vec::new();
    for f in w.take_frames(helper) {
        match from_bytes::<FromEngine>(&f) {
            Ok(FromEngine::Upload { group, object, .. }) if verify => {
                w.control(helper, &ToEngine::Verified { group, object, dc: DcId(1) });
            }
            Ok(FromEngine::Leaving { request, .. }) if verify => w.control(helper, &ToEngine::Stored { request }),
            Ok(FromEngine::Fetch { request, group, object, .. }) => {
                let (bytes, covers) = match object {
                    Uploaded::Snapshot { index } => match snaps.range(index.0..).next().map(|(s, _)| *s) {
                        Some(s) => {
                            bases.push((index.0, s));
                            (merged_base(snaps, s), Some(LogIndex(s)))
                        }
                        None => (None, None),
                    },
                    Uploaded::Warm { index } => (w.disks[src].files.get(&format!("warm/{}/{:020}.seg", group.0, index.0)).cloned(), None),
                    Uploaded::Export { .. } => (None, None),
                    // The part from node `src`'s disk (its upload), or an
                    // empty file when it has none, as the helper answers.
                    Uploaded::Side { index, .. } => (Some(w.disks[src].files.get(&format!("snap/{}/{:020}.sec", group.0, index.0)).cloned().unwrap_or_default()), None),
                };
                let result = match bytes {
                    Some(b) => {
                        let path = format!("fetch/{}", request);
                        w.disks[i].make_parents(&path);
                        w.disks[i].files.insert(path.clone(), b);
                        Ok(path)
                    }
                    None => Err("not in S3".to_string()),
                };
                w.control(helper, &ToEngine::Fetched { request, result, covers });
            }
            _ => {}
        }
    }
    bases
}

/// Stands in for the helper of node `i` (connection `helper`): puts the
/// snapshots and side parts of node `src` on its disk, and tells it.
pub fn mirror_snapshots<E: NodeEngine>(w: &mut World<E>, i: usize, helper: u64, src: usize) {
    let files: Vec<(String, Vec<u8>)> = w.disks[src].files.iter().filter(|(p, _)| p.starts_with("snap/")).map(|(p, b)| (p.clone(), b.clone())).collect();
    for (path, bytes) in files {
        if !w.disks[i].files.contains_key(&path) {
            w.disks[i].make_parents(&path);
            w.disks[i].files.insert(path.clone(), bytes);
            w.control(helper, &ToEngine::FileChanged { path });
        }
    }
}

/// Answer the warm segment and engine part uploads of `helper` as verified
/// in DC 1 and leave snapshot uploads unverified. Returns the snapshot indexes
/// announced.
pub fn verify_warm_only<E: NodeEngine>(w: &mut World<E>, helper: u64) -> Vec<u64> {
    let mut snapshots = Vec::new();
    for f in w.take_frames(helper) {
        match from_bytes::<FromEngine>(&f) {
            // A snapshot's upload waits for its engine part too.
            Ok(FromEngine::Upload { group, object: object @ (Uploaded::Warm { .. } | Uploaded::Side { .. }), .. }) => {
                w.control(helper, &ToEngine::Verified { group, object, dc: DcId(1) });
            }
            Ok(FromEngine::Upload { object: Uploaded::Snapshot { index }, .. }) => snapshots.push(index.0),
            _ => {}
        }
    }
    snapshots
}

/// The chain's files up to `index` (which must be one of them) merged
/// into one whole state.
pub fn merged_base(snaps: &BTreeMap<u64, Vec<u8>>, index: u64) -> Option<Vec<u8>> {
    if !snaps.contains_key(&index) {
        return None;
    }
    let mut files: Vec<&[u8]> = snaps.range(..=index).map(|(_, b)| b.as_slice()).collect();
    let (base, rest) = files.split_first_mut()?;
    let mut deltas: Vec<&mut dyn std::io::Read> = rest.iter_mut().map(|d| d as &mut dyn std::io::Read).collect();
    let mut out = Vec::new();
    plinth_state::snapfile::merge(base, &mut deltas, &mut out).ok()?;
    Some(out)
}
