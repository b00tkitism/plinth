//! Simulated clients, engine-neutral: each operation is routed like the
//! real client library routes it (the key's home DC -> that DC's vshard
//! map -> group -> cached leader), following `NotLeader` hints and
//! retrying the refusals the engine names (`SimEngine::refused`), lost
//! connections and silence with the same request bytes until a deadline.
//! The engine makes the requests and judges the outcomes; this module
//! only carries them.

use std::collections::{BTreeMap, VecDeque};

use plinth_core::io::{ConnId, Input, Listener};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::{GroupId, NodeId};
use plinth_wire::{frame_into, ClientFrame, FrameReader};
use rand::Rng;

use crate::history::Violation;
use crate::world::{End, Event, SimEngine, SimMachine, World};

const MS: u64 = 1_000_000;
/// Deadline of a workload operation.
pub const OP_DEADLINE: u64 = 10_000 * MS;
/// Deadline of one final read.
pub const FINAL_DEADLINE: u64 = 60_000 * MS;
/// Silence after which an attempt is retried.
const ATTEMPT_TIMEOUT: u64 = 1_000 * MS;
/// Retryable errors kept per operation for a timeout report.
const LAST_ERRORS: usize = 8;
/// Longest wait of the final reads for a move or member change to finish. A
/// group whose third member is gone and whose other two lost their log's end
/// elects only after `Tune::lost_tail_alone_ms`, and again when the new leader
/// finds a file its disk cannot read (`--copies` seed 220328523).
pub(crate) const FINAL_WAIT_MAX: u64 = 300_000 * MS;
/// Longest wait of the final reads for the engines' uploads: two of the
/// longest waits between two sends of one (`plinth_node`'s `RETRY_MAX_MS`),
/// and room.
const UPLOADS_WAIT_MAX: u64 = 300_000 * MS;
/// Longest wait of the final reads for deliveries between groups (one to a
/// group that was without a leader comes with the next retry). What is still
/// missing then is missing in the final reads.
const DELIVERIES_WAIT_MAX: u64 = 120_000 * MS;
/// Longest wait for the copies to be where they belong: one step a round,
/// and a member that is out finds that out late.
const COPIES_WAIT_MAX: u64 = 300_000 * MS;

/// A frame on a client connection of engine `E`. Clients never subscribe,
/// so pushes carry nothing.
type Frame<E> = ClientFrame<<E as SimEngine>::Request, <E as SimEngine>::Reply, ()>;

/// One simulated client's connections and leader cache.
#[derive(Default)]
pub struct Client {
    conns: BTreeMap<usize, u64>,
    frames: BTreeMap<u64, FrameReader>,
    pending: BTreeMap<(u64, u64), (u64, u32)>,
    leaders: BTreeMap<GroupId, usize>,
    next_frame: u64,
    ops_done: usize,
}

/// An operation in flight.
pub struct Op<E: SimEngine> {
    /// The client running it.
    pub client: usize,
    /// The request, sent as is on every attempt.
    pub request: E::Request,
    /// The key it routes by.
    pub key: plinth_core::Key,
    /// When it started.
    pub invoke: u64,
    deadline: u64,
    attempt: u32,
    /// Why it runs (the engine's).
    pub purpose: E::Purpose,
    /// The last few retryable errors with the node (index) that sent each,
    /// reported if the op times out.
    last_errors: VecDeque<(Option<usize>, E::Error)>,
}

impl<E: SimEngine> Op<E> {
    /// An operation not attempted yet that never times out (tests).
    pub fn new(client: usize, key: plinth_core::Key, request: E::Request, purpose: E::Purpose) -> Self {
        Op { client, request, key, invoke: 0, deadline: u64::MAX, attempt: 0, purpose, last_errors: VecDeque::new() }
    }
}

/// What a refusal asks of the client (`SimEngine::refused`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retry {
    /// Not the leader: try the hinted one (or another member) soon.
    NotLeader {
        /// The leader the engine knows of.
        hint: Option<NodeId>,
    },
    /// Try again after this many ms.
    After(u64),
    /// Final: the operation ends with this reply.
    No,
}

impl<M: SimMachine, E: SimEngine> World<M, E> {
    /// The client that makes the final reads (after the workload clients).
    pub fn final_client(&self) -> usize {
        self.clients.len() - 1
    }

    /// Client `c`'s next workload operation, if it has one left.
    pub(crate) fn client_next(&mut self, c: usize) {
        let limit = if self.probing { self.cfg.probe_ops } else { self.cfg.ops_per_client };
        if self.closed || c >= self.final_client() || self.clients[c].ops_done >= limit {
            return;
        }
        let request = E::next_request(self);
        self.start_op(c, request, E::WORKLOAD, OP_DEADLINE);
    }

    /// Start an operation of `client`; a request routed by no key is
    /// dropped.
    pub fn start_op(&mut self, client: usize, request: E::Request, purpose: E::Purpose, deadline: u64) {
        let Some(key) = E::key_of(&request) else { return };
        let id = self.next_op;
        self.next_op += 1;
        let op = Op { client, request, key, invoke: self.now, deadline: self.now + deadline, attempt: 0, purpose, last_errors: VecDeque::new() };
        self.ops.insert(id, op);
        self.attempt(id);
    }

    fn attempt(&mut self, id: u64) {
        let now = self.now;
        let Some(op) = self.ops.get_mut(&id) else { return };
        if now >= op.deadline {
            if E::is_final(&op.purpose) {
                let (b, last) = (op.key, format!("{:?}", op.last_errors));
                self.note(format!("final read of {b:?} timed out; last errors {last}"));
                if let Some(g) = self.group_of_key(b) {
                    let lines: Vec<String> = self
                        .helpers
                        .iter()
                        .enumerate()
                        .filter_map(|(n, h)| h.status.get(&g).map(|s| format!("  node {} status of {g:?}: {s:?}", n + 1)))
                        .collect();
                    for line in lines {
                        self.note(line);
                    }
                }
            }
            self.complete(id, None);
            return;
        }
        op.attempt += 1;
        let (c, attempt, b) = (op.client, op.attempt, op.key);
        let request = op.request.clone();
        let Some(group) = self.group_of_key(b) else {
            self.schedule_in(50 * MS, Event::OpRetry { op: id, attempt });
            return;
        };
        let voters = self.groups.get(&group).cloned().unwrap_or_default();
        if voters.is_empty() {
            self.schedule_in(50 * MS, Event::OpRetry { op: id, attempt });
            return;
        }
        // With follower reads possible, half the reads go to any voter.
        let spread = self.cfg.followers != Some(plinth_core::config::FollowerApply::Off) && E::is_read(&request) && self.rng.gen_bool(0.5);
        // Half the reads of a group with read replicas go to one of them.
        let replicas = self.replicas.get(&group).map_or(0, Vec::len);
        let to_replica = replicas > 0 && E::is_read(&request) && self.rng.gen_bool(0.5);
        let stray = self.cfg.stray > 0.0 && self.rng.gen_bool(self.cfg.stray.min(1.0));
        let node = match self.clients[c].leaders.get(&group) {
            _ if to_replica => self.replicas[&group][self.rng.gen_range(0..replicas)],
            Some(n) if voters.contains(n) && !spread && !stray => *n,
            _ => voters[self.rng.gen_range(0..voters.len())],
        };
        if !self.node_up(node) {
            self.clients[c].leaders.remove(&group);
            self.schedule_in(20 * MS, Event::OpRetry { op: id, attempt });
            return;
        }
        let conn = self.client_conn(c, node);
        let state = &mut self.clients[c];
        state.next_frame += 1;
        let frame = state.next_frame;
        state.pending.insert((conn, frame), (id, attempt));
        let mut bytes = Vec::new();
        frame_into(&plinth_wire::to_bytes(&Frame::<E>::Request { id: frame, request }), &mut bytes);
        self.send(conn, bytes);
        self.schedule_in(ATTEMPT_TIMEOUT, Event::OpTimeout { op: id, attempt });
    }

    /// The client's open connection to `node`, opening one if needed.
    fn client_conn(&mut self, c: usize, node: usize) -> u64 {
        if let Some(conn) = self.clients[c].conns.get(&node) {
            if self.links.get(conn).is_some_and(|l| l.open) {
                return *conn;
            }
        }
        let (mine, theirs) = self.new_link(End::Client(c), End::Node(node));
        let at = self.now + self.net_delay(node);
        self.input_at(node, at, Input::Accepted { conn: ConnId(theirs), listener: Listener::Client });
        self.set_next_at(mine, at);
        self.set_next_at(theirs, at);
        let state = &mut self.clients[c];
        state.conns.insert(node, mine);
        state.frames.insert(mine, FrameReader::new(CLIENT_FRAME_MAX));
        // Its id 0 is no op's (they count from 1): the answer is dropped.
        if let Some(request) = E::hello() {
            let mut bytes = Vec::new();
            frame_into(&plinth_wire::to_bytes(&Frame::<E>::Request { id: 0, request }), &mut bytes);
            self.send(mine, bytes);
        }
        mine
    }

    pub(crate) fn op_retry(&mut self, id: u64, attempt: u32) {
        if self.ops.get(&id).is_some_and(|o| o.attempt == attempt) {
            self.attempt(id);
        }
    }

    pub(crate) fn op_timeout(&mut self, id: u64, attempt: u32) {
        let Some(op) = self.ops.get(&id) else { return };
        if op.attempt != attempt {
            return;
        }
        let (c, b) = (op.client, op.key);
        if let Some(g) = self.group_of_key(b) {
            self.clients[c].leaders.remove(&g);
        }
        self.attempt(id);
    }

    pub(crate) fn client_net(&mut self, c: usize, conn: u64, data: Option<Vec<u8>>) {
        let Some(data) = data else {
            let state = &mut self.clients[c];
            state.conns.retain(|_, v| *v != conn);
            state.frames.remove(&conn);
            let lost: Vec<(u64, u32)> = state.pending.iter().filter(|((k, _), _)| *k == conn).map(|(_, v)| *v).collect();
            state.pending.retain(|(k, _), _| *k != conn);
            for (op, attempt) in lost {
                self.schedule_in(20 * MS, Event::OpRetry { op, attempt });
            }
            return;
        };
        let node = self.clients[c].conns.iter().find(|(_, v)| **v == conn).map(|(n, _)| *n);
        let mut replies = Vec::new();
        let mut broken = false;
        if let Some(frames) = self.clients[c].frames.get_mut(&conn) {
            frames.push(&data);
            loop {
                match frames.next_payload() {
                    Ok(Some(p)) => match plinth_wire::from_bytes::<Frame<E>>(p) {
                        Ok(ClientFrame::Reply { id, reply }) => replies.push((id, reply)),
                        Ok(ClientFrame::ReplyBatch { items }) => replies.extend(items),
                        // The sim never subscribes: a push is out of sync too.
                        Ok(ClientFrame::Request { .. } | ClientFrame::RequestBatch { .. } | ClientFrame::Pushed { .. } | ClientFrame::Ended { .. } | ClientFrame::Started { .. }) | Err(_) => {
                            broken = true;
                            break;
                        }
                    },
                    Ok(None) => break,
                    Err(_) => {
                        broken = true;
                        break;
                    }
                }
            }
        }
        if broken {
            // An engine must only send well-formed replies: record it and
            // drop the connection, as the real client does.
            self.note(format!("client {c}: bad frame from engine; closing"));
            self.close(conn);
        }
        for (frame, reply) in replies {
            let Some((op, attempt)) = self.clients[c].pending.remove(&(conn, frame)) else { continue };
            if self.ops.get(&op).is_some_and(|o| o.attempt == attempt) {
                self.on_reply(op, attempt, node, reply);
            }
        }
    }

    fn on_reply(&mut self, id: u64, attempt: u32, node: Option<usize>, reply: E::Reply) {
        let Some(op) = self.ops.get(&id) else { return };
        let (c, b) = (op.client, op.key);
        let group = self.group_of_key(b);
        let Some((e, retry)) = E::refused(&reply) else {
            // The answering node's own Raft view: a helper's roles lag a
            // leader change, which made a leader's answers count here.
            let follower = |w: &Self, n: usize, g| {
                w.nodes[n].machine.as_ref().is_some_and(|m| m.debug_raft().iter().any(|(rg, v)| *rg == g && !v.leader))
            };
            if let (Some(n), Some(g)) = (node, group) {
                if E::is_read(&op.request) && self.is_reader(n) {
                    self.replica_reads += 1;
                } else if E::is_read(&op.request) && follower(self, n, g) {
                    self.follower_reads += 1;
                }
            }
            return self.complete(id, Some(reply));
        };
        let delay = match retry {
            Retry::NotLeader { hint } => Some({
                if let Some(g) = group {
                    match self.hinted_node(hint, node) {
                        Some(h) => {
                            self.clients[c].leaders.insert(g, h);
                        }
                        None => {
                            self.clients[c].leaders.remove(&g);
                        }
                    }
                }
                if hint.is_some() { MS } else { 20 * MS }
            }),
            Retry::After(ms) => Some(ms * MS),
            Retry::No => None,
        };
        if let Some(op) = self.ops.get_mut(&id) {
            if op.last_errors.len() == LAST_ERRORS {
                op.last_errors.pop_front();
            }
            op.last_errors.push_back((node, e));
        }
        match delay {
            Some(d) => self.schedule_in(d, Event::OpRetry { op: id, attempt }),
            None => self.complete(id, Some(reply)),
        }
    }

    /// End operation `id` with `reply` (`None`: its outcome is not known).
    fn complete(&mut self, id: u64, reply: Option<E::Reply>) {
        let Some(op) = self.ops.remove(&id) else { return };
        if E::is_final(&op.purpose) {
            return E::final_step(self, op, reply);
        }
        let client = op.client;
        if self.probing && reply.is_none() {
            let what = format!("{:?}: no answer in {} s from a healthy cluster; last errors {:?}", op.key, OP_DEADLINE / 1_000 / MS, op.last_errors);
            self.history.stuck.push(Violation(what));
        }
        E::record(self, id, op, reply);
        self.clients[client].ops_done += 1;
        let think = if self.cfg.think_ms == 0 { 0 } else { self.rng.gen_range(0..self.cfg.think_ms) * MS };
        self.schedule_in(think, Event::ClientNext { client });
    }

    /// The uploads the running engines still wait for.
    fn uploads_waiting(&self) -> Vec<(GroupId, String)> {
        (self.nodes.iter().enumerate())
            .filter_map(|(i, n)| n.machine.as_ref().map(|m| (i, m.debug_uploads_waiting())))
            .flat_map(|(i, paths)| paths.into_iter().map(move |(g, p)| (g, format!("node {}: upload {p}", i + 1))))
            .collect()
    }

    /// Start the final reads once the workload and any move or member
    /// change have finished (the latter waited for at most
    /// `FINAL_WAIT_MAX`), so the final state is stable.
    pub(crate) fn final_reads(&mut self) {
        if self.ops.values().any(|o| !E::is_final(&o.purpose)) {
            // Let in-flight writes finish first, so the final state is stable.
            self.schedule_in(1_000 * MS, Event::FinalReads);
            return;
        }
        // A move or member change still running would leave keys frozen
        // or deliveries held: wait for it, but not for ever. The cluster is
        // healthy again, so one that never ends fails the run: the group may
        // serve without the member it waits for, and then no read fails.
        let due = *self.final_due.get_or_insert(self.now);
        let busy: Vec<&str> = [(self.moving.is_some(), "a move"), (self.member_change.is_some(), "a member change")]
            .into_iter()
            .filter_map(|(b, what)| b.then_some(what))
            .collect();
        if !busy.is_empty() {
            if self.now.saturating_sub(due) < FINAL_WAIT_MAX {
                self.schedule_in(1_000 * MS, Event::FinalReads);
                return;
            }
            let what = Violation(format!("{} still running {} s after the faults ended", busy.join(" and "), FINAL_WAIT_MAX / 1_000 / MS));
            // Once, though the probe operations come back here.
            if !self.history.stuck.contains(&what) {
                self.note(what.0.clone());
                self.history.stuck.push(what);
            }
        }
        if let Some(why) = self.copies_unsettled() {
            if self.now.saturating_sub(due) < COPIES_WAIT_MAX {
                self.schedule_in(1_000 * MS, Event::FinalReads);
                return;
            }
            let what = Violation(format!("copies not settled {} s after the faults ended: {why}", COPIES_WAIT_MAX / 1_000 / MS));
            if self.history.stuck.is_empty() {
                self.note(what.0.clone());
                self.history.stuck.push(what);
            }
        }
        if self.cfg.probe_ops > 0 && !self.probed {
            return self.drive_probes();
        }
        // An upload that never ends holds its group's snapshots back, so
        // its trims, and no read fails.
        let waiting = self.uploads_waiting();
        if !waiting.is_empty() {
            if self.now.saturating_sub(due) < UPLOADS_WAIT_MAX {
                self.schedule_in(1_000 * MS, Event::FinalReads);
                return;
            }
            for (group, what) in waiting {
                let what = Violation(format!("{what} not stored {} s after the faults ended", UPLOADS_WAIT_MAX / 1_000 / MS));
                self.note(what.0.clone());
                self.history.unstored.push((group, what));
            }
        }
        let since = *self.deliveries_due.get_or_insert(self.now);
        let delivering = self.nodes.iter().filter_map(|n| n.machine.as_ref()).any(|m| m.debug_deliveries() > 0);
        if delivering && self.now.saturating_sub(since) < DELIVERIES_WAIT_MAX {
            self.schedule_in(1_000 * MS, Event::FinalReads);
            return;
        }
        self.check_last_times(due);
        self.note("final reads start".to_string());
        // Delivery streams still busy after the quiet period (a trace aid).
        let busy: Vec<String> = (self.nodes.iter().enumerate())
            .filter_map(|(i, n)| n.machine.as_ref().map(|m| (i, m.debug_streams())))
            .flat_map(|(i, lines)| lines.into_iter().map(move |l| format!("  node {} {}", i + 1, l)))
            .collect();
        for line in busy {
            self.note(line);
        }
        E::start_final_reads(self);
    }

    /// `SimConfig::probe_ops`: every client works again, on a cluster
    /// without faults, moves and member changes; once all are done the
    /// cluster settles again and the final reads come.
    fn drive_probes(&mut self) {
        let workers = 0..self.final_client();
        if !self.probing {
            self.note("probe operations start".to_string());
            (self.probing, self.closed) = (true, false);
            for client in workers {
                self.clients[client].ops_done = 0;
                self.schedule_in(0, Event::ClientNext { client });
            }
        } else if workers.clone().all(|c| self.clients[c].ops_done >= self.cfg.probe_ops) {
            (self.probing, self.closed, self.probed) = (false, true, true);
            self.schedule_in(self.cfg.settle_ms * MS, Event::FinalReads);
            return;
        }
        self.schedule_in(1_000 * MS, Event::FinalReads);
    }

    /// True if an operation of the workload (not a final read) is in
    /// flight.
    pub(crate) fn workload_in_flight(&self) -> bool {
        self.ops.values().any(|o| !E::is_final(&o.purpose))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SimConfig;
    use plinth_kvtest::{KvReply, KvRequest};

    /// `World::attempt` must clamp out-of-range / NaN `cfg.stray` instead of
    /// panicking inside `gen_bool`.
    #[test]
    fn attempt_clamps_out_of_range_stray() {
        for stray in [1.5, f64::INFINITY, f64::NAN, -0.5] {
            let mut w = crate::kv::world(SimConfig { stray, ..SimConfig::default() });
            let key = w.keys()[0];
            w.start_op(0, KvRequest::Get { key }, false, OP_DEADLINE);
            assert_eq!(w.ops.len(), 1, "stray={stray} must not panic");
        }
    }

    /// `drive_probes` must run the full `probe_ops` per client even when
    /// `probe_ops > ops_per_client` (including `ops_per_client == 0`).
    #[test]
    fn drive_probes_runs_full_probe_ops_even_above_ops_per_client() {
        for (ops_per_client, probe_ops, clients) in [(0, 5, 2), (2, 5, 1)] {
            let mut w = crate::kv::world(SimConfig { ops_per_client, probe_ops, clients, ..SimConfig::default() });
            for client in &mut w.clients[..clients] {
                client.ops_done = ops_per_client;
            }
            w.closed = true;
            w.drive_probes();
            assert!(w.probing && !w.closed && !w.probed);

            let mut executed = vec![0usize; clients];
            for step in 0..probe_ops + 2 {
                for (c, done) in executed.iter_mut().enumerate() {
                    let before = w.ops.len();
                    w.client_next(c);
                    if w.ops.len() > before {
                        *done += 1;
                        let id = *w.ops.keys().last().unwrap();
                        w.complete(id, Some(KvReply::Value { version: 0, value: 0, balance: 0 }));
                    }
                }
                if step + 1 < probe_ops {
                    w.drive_probes();
                    assert!(!w.probed, "must not finish probing early at step {step} (ops={ops_per_client}, probe_ops={probe_ops})");
                }
            }
            assert_eq!(executed, vec![probe_ops; clients], "ops={ops_per_client}, probe_ops={probe_ops}");
            w.drive_probes();
            assert!(w.probed && !w.probing && w.closed);
        }
    }
}
