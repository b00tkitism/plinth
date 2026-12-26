//! How admin tools reach engines: through each node's helper (admin
//! protocol), behind a trait so movers and promotion are tested with fakes.

use crate::heal::Gap;
use crate::proto::{self, AdminReply, AdminRequest, FreeId, SnapEnd};
use plinth_directory::keys::unit_name;
use plinth_directory::ClusterView;
use plinth_core::cmd::ObjectRef;
use plinth_core::control::{Admin, GroupStatus};
use plinth_core::{DcId, GroupId, MoveUnit, NodeId};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// Longest wait for the statuses of a DC's engines, all asked at once.
pub const STATUS_WAIT: Duration = Duration::from_secs(2);

/// Every call's answer, all running at once for `limit` at most (`None`: not
/// in time).
pub async fn each_within<F: Future>(limit: Duration, calls: impl Iterator<Item = F>) -> Vec<Option<F::Output>> {
    let mut calls: Vec<_> = calls.map(|c| (Box::pin(tokio::time::timeout(limit, c)), None)).collect();
    std::future::poll_fn(|cx| {
        let mut all = Poll::Ready(());
        for (call, answer) in calls.iter_mut().filter(|(_, answer)| answer.is_none()) {
            match call.as_mut().poll(cx) {
                Poll::Ready(r) => *answer = Some(r.ok()),
                Poll::Pending => all = Poll::Pending,
            }
        }
        all
    })
    .await;
    calls.into_iter().map(|(_, answer)| answer.flatten()).collect()
}

/// One DC's engines, as an admin tool sees them.
pub trait Cluster: Send + Sync {
    /// Run an admin step on one node's engine. A step for a group's log
    /// fails on a node that is not the group's leader.
    fn step_on(&self, node: NodeId, admin: Admin) -> impl Future<Output = Result<(), String>> + Send;
    /// Run an export step (`Admin::Export` or `ExportLive`) on one node and
    /// upload its file under `key`.
    fn export_on(&self, node: NodeId, step: Admin, key: String) -> impl Future<Output = Result<ObjectRef, String>> + Send;
    // CONTRACT: added (restore of 1-voter groups).
    /// On one node's helper: store the base of group `to` restored from
    /// group `from`'s newest snapshot in S3, after deleting the objects of
    /// the new group `replaces` of a replaced claim, and return its index
    /// (`restore::store_base`).
    fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> impl Future<Output = Result<SnapEnd, String>> + Send;
    /// On one node's helper: the first group id from `ask.from` on that no
    /// store has an object of, nor of a later one.
    fn free_group_on(&self, node: NodeId, ask: FreeId) -> impl Future<Output = Result<GroupId, String>> + Send;
    /// One node's group status.
    fn status_of(&self, node: NodeId) -> impl Future<Output = Result<Vec<GroupStatus>, String>> + Send;
    /// Voters of a group per the DC's etcd.
    fn voters(&self, group: GroupId) -> Vec<NodeId>;
    /// The group that is `group` now: itself, or the one it was restored as.
    fn restored_as(&self, group: GroupId) -> GroupId;
    /// Every node with a registered helper.
    fn nodes(&self) -> Vec<NodeId>;
}

/// The real cluster: helpers found through a watched etcd view.
pub struct HelperCluster {
    view: watch::Receiver<Arc<ClusterView>>,
    timeout: Duration,
}

impl HelperCluster {
    /// Use `view` to find helpers; `timeout` bounds one call.
    pub fn new(view: watch::Receiver<Arc<ClusterView>>, timeout: Duration) -> Self {
        Self { view, timeout }
    }

    fn addr(&self, node: NodeId) -> Result<String, String> {
        self.view.borrow().helpers.get(&node).cloned().ok_or_else(|| format!("no helper registered for node {}", node.0))
    }

    /// Ask the helpers of the group's voters to store again what the store
    /// does not give (`AdminRequest::StoreAgain`). One that does not answer
    /// is asked with the next file found missing.
    pub async fn store_again(&self, gap: Gap) {
        // Of a restored group, the engine with its last copy still has files.
        for node in self.voters(self.restored_as(gap.group)) {
            let Ok(addr) = self.addr(node) else { continue };
            if let Err(e) = proto::call(&addr, &AdminRequest::StoreAgain(gap.clone()), self.timeout).await {
                eprintln!("plinth-helper: asking node {} for files of group {}: {e}", node.0, gap.group.0);
            }
        }
    }

    /// The current view.
    pub fn view(&self) -> Arc<ClusterView> {
        self.view.borrow().clone()
    }
}

impl Cluster for HelperCluster {
    async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
        match proto::call(&self.addr(node)?, &AdminRequest::Engine(admin), self.timeout).await? {
            AdminReply::Done(r) => r,
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn export_on(&self, node: NodeId, step: Admin, key: String) -> Result<ObjectRef, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::Export { step, key }, self.timeout).await? {
            AdminReply::Exported(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<SnapEnd, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::RestoreBase { from, to, replaces }, self.timeout).await? {
            AdminReply::Restored(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn free_group_on(&self, node: NodeId, ask: FreeId) -> Result<GroupId, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::FreeGroup(ask), self.timeout).await? {
            AdminReply::Free(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn status_of(&self, node: NodeId) -> Result<Vec<GroupStatus>, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::Status, self.timeout).await? {
            AdminReply::Status(s) => Ok(s),
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    fn voters(&self, group: GroupId) -> Vec<NodeId> {
        self.view.borrow().voters(group).to_vec()
    }

    fn restored_as(&self, group: GroupId) -> GroupId {
        self.view.borrow().restored_as(group)
    }

    fn nodes(&self) -> Vec<NodeId> {
        self.view.borrow().helpers.keys().copied().collect()
    }
}

/// Pause between rounds over a group's voters.
pub(crate) const ROUND_PAUSE: Duration = Duration::from_millis(200);

/// How long one voter is waited for alone. A group's leader does most steps in
/// a few milliseconds, and the others refuse at once.
const SILENT_AFTER: Duration = Duration::from_millis(500);

/// The calls to a group's voters that have no answer yet.
struct Open<F> {
    calls: Vec<(NodeId, Pin<Box<F>>)>,
    /// The last refusal.
    refusal: String,
}

impl<T, F: Future<Output = Result<T, String>>> Open<F> {
    fn has(&self, node: NodeId) -> bool {
        self.calls.iter().any(|(n, _)| *n == node)
    }

    /// The first answer that is no refusal; none once `enough` are answered.
    async fn first(&mut self, enough: impl Fn(&Self) -> bool) -> Option<T> {
        std::future::poll_fn(|cx| {
            let mut done = None;
            let refusal = &mut self.refusal;
            self.calls.retain_mut(|(node, call)| match call.as_mut().poll(cx) {
                Poll::Pending => true,
                Poll::Ready(Ok(answer)) => {
                    done = Some(answer);
                    false
                }
                Poll::Ready(Err(e)) => {
                    *refusal = format!("node {}: {e}", node.0);
                    false
                }
            });
            match done.is_some() || enough(self) {
                true => Poll::Ready(done),
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// Ask for `admin` what only the leader of a group gives. Its `voters` are
/// asked one after another, over and over until `deadline` (or for `rounds`),
/// as the others refuse at once. One that does not answer soon may have died,
/// or lead and need long: its call goes on, and the next ones are asked beside
/// it. So a step may reach two leaders, one after the other, as after any lost
/// answer. In the end those who still have a call are waited for.
async fn of_leader<T, F: Future<Output = Result<T, String>>>(
    voters: impl Fn() -> Vec<NodeId>,
    admin: &Admin,
    rounds: u32,
    deadline: Instant,
    call: impl Fn(NodeId) -> F,
) -> Result<T, String> {
    let mut open = Open { calls: vec![], refusal: format!("group {} has no voters", admin.group().0) };
    let mut round = 0;
    loop {
        for node in voters() {
            if open.has(node) {
                continue;
            }
            open.calls.push((node, Box::pin(call(node))));
            if let Ok(Some(answer)) = tokio::time::timeout(SILENT_AFTER, open.first(|o| !o.has(node))).await {
                return Ok(answer);
            }
        }
        round += 1;
        let last = Instant::now() + ROUND_PAUSE > deadline || (round >= rounds && open.calls.is_empty());
        let answer = match last {
            true => open.first(|o| o.calls.is_empty()).await,
            false => tokio::time::timeout(ROUND_PAUSE, open.first(|_| false)).await.unwrap_or(None),
        };
        match answer {
            Some(answer) => return Ok(answer),
            None if last => return Err(format!("{admin:?} not done: {}", open.refusal)),
            None => {}
        }
    }
}

/// Run a log step on whichever voter of `group` is leader, retrying over
/// all voters until one accepts or `deadline` passes ([`of_leader`]). Steps
/// must be idempotent in the engine: a repeat of a committed step succeeds. The
/// steps that end a move follow a group that was restored
/// (`Admin::for_group`).
pub async fn step<C: Cluster>(c: &C, group: GroupId, admin: &Admin, deadline: Instant) -> Result<(), String> {
    let voters = || c.voters(c.restored_as(group));
    of_leader(voters, admin, u32::MAX, deadline, |node| c.step_on(node, admin.clone().for_group(c.restored_as(group)))).await
}

/// Run `admin` on the leader among `nodes` until it is done (`None`), refused
/// with one of the texts `refusals` (its place there), or the deadline.
pub(crate) async fn ask<C: Cluster>(c: &C, nodes: &[NodeId], admin: &Admin, refusals: &[&str], deadline: Instant) -> Result<Option<usize>, String> {
    let call = |node| async move {
        match c.step_on(node, admin.clone()).await {
            Ok(()) => Ok(None),
            Err(e) => refusals.iter().position(|r| e.contains(r)).map(Some).ok_or(e),
        }
    };
    of_leader(|| nodes.to_vec(), admin, u32::MAX, deadline, call).await
}

/// Wait until `group`, which serves `unit` at `epoch`, has it for good
/// (`Admin::Kept`). Only then does the group that had it before let it go: a
/// move ends, or a restored group drops its old copy.
pub(crate) async fn kept<C: Cluster>(c: &C, group: GroupId, unit: MoveUnit, epoch: u64, deadline: Instant) -> Result<(), String> {
    let kept = step(c, group, &Admin::Kept { group, unit, epoch }, deadline).await;
    kept.map_err(|e| format!("group {} has {} and could still lose it, so its old group keeps a copy: {e}", group.0, unit_name(unit)))
}

/// How an engine answers `FreezeStray` at the epoch a move of a unit started from:
/// first, that it has the unit as of that move or later; then, what it has
/// otherwise (nothing, a note that the key left, or an older import).
pub(crate) const CAME: &[&str] = &["stale freeze", "unknown vshard", "WrongDc", "cannot be frozen"];

/// Whether `group`, restored in place of the target of a move that started
/// from `epoch`, has what that move brought: its import, or the unit served
/// since. It may be from before that, and have the unit as it was when it gave
/// it away once: this freezes such a copy.
pub(crate) async fn came<C: Cluster>(c: &C, nodes: &[NodeId], group: GroupId, unit: MoveUnit, epoch: u64, deadline: Instant) -> Result<bool, String> {
    Ok(ask(c, nodes, &Admin::FreezeStray { group, unit, epoch }, CAME, deadline).await? == Some(0))
}

/// The refusal of `DropImport` for a unit that is no import.
const NO_IMPORT: &str = "only an inactive import is dropped";

/// Outcome of [`drop_import`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dropped {
    /// The target dropped the import (or did not hold it).
    Done,
    /// The target has the unit, and not as an import (an older copy).
    Older,
    /// No voter of the target has a registered helper: skipped so the move can
    /// end; callers arrange cleanup once the target returns.
    Skipped,
}

/// The target of a move that was undone, `group` by now, drops the import.
/// `Dropped::Older` if it has the unit, and not as an import: one restored from
/// an older copy, for this move or long before it, may have the unit as it was
/// before it gave it away. It took no import then, and that copy is not this
/// move's.
pub(crate) async fn drop_import<C: Cluster>(c: &C, group: GroupId, unit: MoveUnit, epoch: u64, deadline: Instant) -> Result<Dropped, String> {
    match ask(c, &c.voters(group), &Admin::DropImport { group, unit, epoch }, &[NO_IMPORT], deadline).await {
        // Its engines may be gone for good, and the unit may not move while
        // this move is recorded. Callers record cleanup for when it returns.
        Err(e) if no_helper(c, group) => {
            eprintln!("admin: the end of a move of {} goes on without group {}: {e}", unit_name(unit), group.0);
            Ok(Dropped::Skipped)
        }
        Ok(None) => Ok(Dropped::Done),
        Ok(Some(_)) => Ok(Dropped::Older),
        Err(e) => Err(e),
    }
}

/// Whether no voter of `group` has a registered helper.
fn no_helper<C: Cluster>(c: &C, group: GroupId) -> bool {
    let (voters, nodes) = (c.voters(group), c.nodes());
    !voters.is_empty() && !voters.iter().any(|v| nodes.contains(v))
}

/// `group`, restored from an older copy, lets go what it has of a unit that
/// another serves, in DC `home` and at `epoch`: an import, or the unit as it was
/// before the old group gave it away.
pub(crate) async fn let_go<C: Cluster>(c: &C, group: GroupId, unit: MoveUnit, home: DcId, epoch: u64, deadline: Instant) -> Result<(), String> {
    if ask(c, &c.voters(group), &Admin::DropImport { group, unit, epoch }, &[NO_IMPORT], deadline).await?.is_none() {
        return Ok(());
    }
    step(c, group, &Admin::Freeze { group, unit, epoch }, deadline).await?;
    step(c, group, &Admin::Release { group, unit, home, epoch }, deadline).await
}

/// Rounds over the voters a delta export is tried for (one retry covers a
/// dropped connection to the leader that exported the base).
const DELTA_ROUNDS: u32 = 2;

/// How a leader refuses a delta if it did not export the base.
const NO_BASE: &str = "holds no open base";

/// Run the export step `admin` on `group`'s leader, like [`step`]. Only the
/// leader that exported a live move's base exports its delta, so
/// a delta fails if the leader changed in between, and waiting for a new
/// leader cannot help: a delta is tried for `DELTA_ROUNDS` rounds only, or
/// until the new leader says so while the old one does not answer,
/// and the mover aborts at once instead of holding the vshard frozen for
/// the whole step deadline.
pub async fn export<C: Cluster>(c: &C, group: GroupId, admin: &Admin, key: &str, deadline: Instant) -> Result<ObjectRef, String> {
    let rounds = if matches!(admin, Admin::ExportLive { base: Some(_), .. }) { DELTA_ROUNDS } else { u32::MAX };
    let call = |node| async move {
        match c.export_on(node, admin.clone(), key.to_string()).await {
            Err(e) if e.contains(NO_BASE) => Ok(Err(format!("{admin:?} not done: node {}: {e}", node.0))),
            other => other.map(Ok),
        }
    };
    of_leader(|| c.voters(group), admin, rounds, deadline, call).await?
}

/// Run a per-node step (e.g. `CreateGroup`) on every listed node.
pub async fn step_each<C: Cluster>(c: &C, nodes: &[NodeId], admin: &Admin, deadline: Instant) -> Result<(), String> {
    for node in nodes {
        loop {
            match c.step_on(*node, admin.clone()).await {
                Ok(()) => break,
                Err(e) if Instant::now() + ROUND_PAUSE > deadline => return Err(format!("node {}: {e}", node.0)),
                Err(_) => tokio::time::sleep(ROUND_PAUSE).await,
            }
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod fake {
    //! An in-memory cluster: a leader per group, a record of steps.
    use super::*;
    use crate::store::lock;
    use plinth_core::LogIndex;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    /// The bytes of every fake export (its len and CRC are the object's).
    pub const EXPORT_BYTES: &[u8] = b"0123456789";

    /// The object of a fake export under `key`.
    pub fn export_object(key: &str) -> ObjectRef {
        ObjectRef { key: key.into(), len: EXPORT_BYTES.len() as u64, crc: crc32c::crc32c(EXPORT_BYTES) }
    }

    /// Fake engines.
    #[derive(Default)]
    pub struct FakeCluster {
        pub voters: BTreeMap<GroupId, Vec<NodeId>>,
        pub leader: Mutex<BTreeMap<GroupId, NodeId>>,
        /// Every accepted step, in order.
        pub log: Mutex<Vec<Admin>>,
        /// Steps that fail (matched by equality) while listed.
        pub refuse: Mutex<Vec<Admin>>,
        pub statuses: BTreeMap<NodeId, Vec<GroupStatus>>,
        /// The newest snapshot index of each group in the fake S3, and the
        /// restored bases stored: (node, from, to).
        pub snapshots: BTreeMap<GroupId, LogIndex>,
        /// The last group with anything in the fake S3.
        pub last_stored: Option<GroupId>,
        /// The other DC's store does not answer.
        pub backup_away: bool,
        pub bases: Mutex<Vec<(NodeId, GroupId, GroupId)>>,
        /// Engines asked for their status, in order.
        pub asked: Mutex<Vec<NodeId>>,
        /// The replaced claims' new groups whose S3 objects were deleted.
        pub replaced: Mutex<Vec<GroupId>>,
        /// Groups restored as others.
        pub restored: BTreeMap<GroupId, GroupId>,
        /// Steps that fail with this text while listed.
        pub says: Vec<(Admin, String)>,
        /// Engines without a helper: every step on one fails.
        pub gone: Vec<NodeId>,
        /// Engines that do not answer: a call to one fails after a minute.
        pub silent: Vec<NodeId>,
        /// Engines that still have files of an earlier member of a group: no
        /// member of it starts there.
        pub left: Vec<(NodeId, GroupId)>,
        /// Engines that cannot store a base: they have no way to S3.
        pub no_base: Mutex<Vec<NodeId>>,
        /// Engines whose base takes longer than one ask waits, and how many
        /// asks more.
        pub slow: Mutex<BTreeMap<NodeId, u32>>,
        /// What else happens while a base is stored.
        pub meanwhile: Option<Box<dyn Fn() + Send + Sync>>,
    }

    impl FakeCluster {
        pub fn steps(&self) -> Vec<Admin> {
            lock(&self.log).clone()
        }
    }

    impl Cluster for FakeCluster {
        async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
            if self.gone.contains(&node) {
                return Err(format!("no helper registered for node {}", node.0));
            }
            if self.silent.contains(&node) {
                tokio::time::sleep(Duration::from_secs(60)).await;
                return Err("no answer".into());
            }
            if lock(&self.refuse).contains(&admin) {
                return Err("refused".into());
            }
            if let Some((_, why)) = self.says.iter().find(|(a, _)| *a == admin) {
                return Err(why.clone());
            }
            let per_node = matches!(admin, Admin::CreateGroup { .. } | Admin::JoinGroup { .. } | Admin::RestoreGroup { .. } | Admin::DropGroup { .. });
            let g = admin.group();
            if per_node && self.left.contains(&(node, g)) {
                return Err("files of an earlier member may still be here; retry".into());
            }
            if !per_node && lock(&self.leader).get(&g) != Some(&node) {
                return Err("not leader".into());
            }
            lock(&self.log).push(admin);
            Ok(())
        }

        /// Logged as a step.
        async fn export_on(&self, node: NodeId, step: Admin, key: String) -> Result<ObjectRef, String> {
            self.step_on(node, step).await?;
            Ok(export_object(&key))
        }

        async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<SnapEnd, String> {
            if lock(&self.no_base).contains(&node) {
                return Err("the store does not answer".into());
            }
            if let Some(more) = lock(&self.slow).get_mut(&node).filter(|more| **more > 0) {
                *more -= 1;
                return Err(format!("h:1: {} 60s", crate::proto::NO_ANSWER));
            }
            let index = *self.snapshots.get(&from).ok_or_else(|| format!("group {} {}", from.0, crate::restore::NO_SNAPSHOT))?;
            lock(&self.replaced).extend(replaces);
            lock(&self.bases).push((node, from, to));
            if let Some(happens) = &self.meanwhile {
                happens();
            }
            Ok((index, 4))
        }

        async fn free_group_on(&self, node: NodeId, ask: FreeId) -> Result<GroupId, String> {
            match self.gone.contains(&node) {
                true => Err(format!("no helper registered for node {}", node.0)),
                false if self.backup_away && !ask.restored => Err("the backup store does not answer".into()),
                false => Ok(self.last_stored.map_or(ask.from, |g| ask.from.max(GroupId(g.0 + 1)))),
            }
        }

        async fn status_of(&self, node: NodeId) -> Result<Vec<GroupStatus>, String> {
            lock(&self.asked).push(node);
            self.statuses.get(&node).cloned().ok_or_else(|| "down".into())
        }

        fn voters(&self, group: GroupId) -> Vec<NodeId> {
            self.voters.get(&group).cloned().unwrap_or_default()
        }

        fn restored_as(&self, group: GroupId) -> GroupId {
            self.restored.get(&group).copied().unwrap_or(group)
        }

        fn nodes(&self) -> Vec<NodeId> {
            let mut n: Vec<NodeId> = self.voters.values().flatten().copied().chain(self.statuses.keys().copied()).collect();
            n.retain(|n| !self.gone.contains(n));
            n.sort();
            n.dedup();
            n
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake::FakeCluster;
    use super::*;
    use crate::store::lock;
    use plinth_core::{MoveUnit, VShardId};

    /// Engines that are gone cost one wait, not one after another.
    #[tokio::test]
    async fn every_engine_is_asked_at_once() {
        let limit = Duration::from_millis(200);
        let ask = |n: u64| async move {
            if n % 2 == 0 {
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(limit / 4).await;
            n
        };
        let began = std::time::Instant::now();
        assert_eq!(each_within(limit, (1..=8).map(ask)).await, [Some(1), None, Some(3), None, Some(5), None, Some(7), None]);
        assert!(began.elapsed() < 2 * limit, "{:?}", began.elapsed());
    }

    fn cluster() -> FakeCluster {
        let mut c = FakeCluster::default();
        c.voters.insert(GroupId(1), vec![NodeId(1), NodeId(2), NodeId(3)]);
        lock(&c.leader).insert(GroupId(1), NodeId(3));
        c
    }

    const V: MoveUnit = MoveUnit::VShard(VShardId(1));

    #[tokio::test]
    async fn step_finds_the_leader() {
        let c = cluster();
        let a = Admin::Freeze { group: GroupId(1), unit: V, epoch: 1 };
        step(&c, GroupId(1), &a, Instant::now() + Duration::from_secs(1)).await.unwrap();
        assert_eq!(c.steps(), vec![a]);
    }

    #[tokio::test]
    async fn step_gives_up_at_the_deadline() {
        let c = cluster();
        let a = Admin::Freeze { group: GroupId(1), unit: V, epoch: 1 };
        lock(&c.refuse).push(a.clone());
        assert!(step(&c, GroupId(1), &a, Instant::now()).await.is_err());
        assert!(step(&c, GroupId(9), &a, Instant::now()).await.unwrap_err().contains("not done"));
    }

    /// Node 3 leads and needs long for the step: it is asked once, and its answer
    /// counts, also past the deadline. So does that of node 1, which never comes.
    #[tokio::test(start_paused = true)]
    async fn a_leader_that_needs_long_is_waited_for() {
        let a = Admin::Freeze { group: GroupId(1), unit: V, epoch: 1 };
        for (limit, leader_is_up) in [(60, true), (0, true), (60, false), (0, false)] {
            let asked = std::sync::Mutex::new(vec![]);
            let call = |node: NodeId| {
                lock(&asked).push(node.0);
                async move {
                    match node.0 {
                        3 if leader_is_up => tokio::time::sleep(Duration::from_secs(5)).await,
                        2 => return Err("not leader".to_string()),
                        _ => {
                            tokio::time::sleep(Duration::from_secs(70)).await;
                            return Err("no answer".into());
                        }
                    }
                    Ok(node)
                }
            };
            let began = Instant::now();
            let voters = || [1, 2, 3].map(NodeId).to_vec();
            let done = of_leader(voters, &a, u32::MAX, began + Duration::from_secs(limit), call).await;
            let took = began.elapsed().as_secs();
            match leader_is_up {
                true => assert_eq!((done, took), (Ok(NodeId(3)), 5)),
                false => assert!(done.unwrap_err().ends_with("no answer") && took == 70, "{took}"),
            }
            let times = |n| lock(&asked).iter().filter(|a| **a == n).count();
            assert_eq!((times(1), times(3)), (1, 1), "each has its call already");
            assert_eq!(times(2) > 1, limit > 0, "it may lead by now");
        }
    }

    /// Node 1 led and died. Those it leaves refuse until they have a leader.
    #[tokio::test(start_paused = true)]
    async fn a_step_does_not_wait_for_a_dead_leader() {
        let mut c = cluster();
        c.silent = vec![NodeId(1)];
        lock(&c.leader).insert(GroupId(1), NodeId(1));
        let a = Admin::Freeze { group: GroupId(1), unit: V, epoch: 1 };
        let began = Instant::now();
        let elected = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            lock(&c.leader).insert(GroupId(1), NodeId(2));
        };
        let (done, ()) = tokio::join!(step(&c, GroupId(1), &a, began + Duration::from_secs(60)), elected);
        assert_eq!((done, c.steps()), (Ok(()), vec![a]));
        assert!(began.elapsed() < Duration::from_secs(4), "{:?}", began.elapsed());
    }

    /// The target of an undone move is not waited for once none of its voters
    /// has a helper. One whose voters are not known may be there.
    #[tokio::test]
    async fn a_target_that_is_gone_drops_nothing() {
        let (g, unit) = (GroupId(1), MoveUnit::VShard(VShardId(3)));
        for (voters, ok) in [(vec![NodeId(5)], true), (vec![], false), (vec![NodeId(5), NodeId(6)], false)] {
            let mut c = FakeCluster::default();
            c.voters.insert(g, voters.clone());
            c.gone = vec![NodeId(5)];
            let dropped = drop_import(&c, g, unit, 4, Instant::now()).await;
            assert_eq!(dropped.ok(), ok.then_some(Dropped::Skipped), "{voters:?}");
        }
    }

    /// A target that says it has the unit, but no import of it, is done with
    /// the move, and is told to let that older copy go only by `let_go`.
    /// Anything else it says is tried again.
    #[tokio::test]
    async fn an_old_copy_is_no_import() {
        let (g, unit, home) = (GroupId(9), MoveUnit::VShard(VShardId(3)), DcId(1));
        let drop = Admin::DropImport { group: g, unit, epoch: 4 };
        let gone = vec![Admin::Freeze { group: g, unit, epoch: 4 }, Admin::Release { group: g, unit, home, epoch: 4 }];
        let old = "Invalid(\"only an inactive import is dropped\")";
        let same = "Invalid(\"stale drop: the import has the move's epoch already\")";
        let soon = Instant::now() + Duration::from_millis(50);
        for (says, older, dropped, let_go_too) in [(None, Ok(Dropped::Done), vec![drop.clone()], vec![drop.clone()]), (Some(old), Ok(Dropped::Older), vec![], gone)] {
            let mut c = FakeCluster::default();
            c.voters.insert(g, vec![NodeId(5)]);
            lock(&c.leader).insert(g, NodeId(5));
            c.says.extend(says.map(|s| (drop.clone(), s.to_string())));
            assert_eq!(drop_import(&c, g, unit, 4, soon).await, older);
            assert_eq!(c.steps(), dropped);
            lock(&c.log).clear();
            assert_eq!(let_go(&c, g, unit, home, 4, soon).await, Ok(()));
            assert_eq!(c.steps(), let_go_too);
            c.says = vec![(drop.clone(), same.into())];
            assert!(drop_import(&c, g, unit, 4, soon).await.is_err());
            assert!(let_go(&c, g, unit, home, 4, soon).await.is_err());
        }
    }

    /// Item 38: a refused delta is not retried until the deadline (a new
    /// leader can never answer it); a base is.
    #[tokio::test]
    async fn a_refused_delta_gives_up_after_two_rounds() {
        let c = cluster();
        let base = fake::export_object("b");
        let ask = |base| Admin::ExportLive { group: GroupId(1), unit: V, epoch: 3, base };
        lock(&c.refuse).push(ask(Some(base.clone())));
        let far = Instant::now() + Duration::from_secs(3_600);
        let started = Instant::now();
        assert!(export(&c, GroupId(1), &ask(Some(base)), "d", far).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(export(&c, GroupId(1), &ask(None), "b", far).await, Ok(fake::export_object("b")));
        assert_eq!(c.steps(), vec![ask(None)]);
    }

    #[tokio::test]
    async fn export_and_step_each() {
        let c = cluster();
        let ask = |group| Admin::Export { group, unit: V, epoch: 2 };
        let o = export(&c, GroupId(1), &ask(GroupId(1)), "move/v1/2", Instant::now() + Duration::from_secs(1)).await.unwrap();
        assert_eq!(o.key, "move/v1/2");
        assert!(export(&c, GroupId(7), &ask(GroupId(7)), "k", Instant::now()).await.is_err());
        let create = Admin::CreateGroup { group: GroupId(1), voters: vec![NodeId(1)], learners: vec![] };
        step_each(&c, &[NodeId(1), NodeId(2)], &create, Instant::now()).await.unwrap();
        assert_eq!(c.steps(), vec![ask(GroupId(1)), create.clone(), create.clone()]);
        lock(&c.refuse).push(create.clone());
        assert!(step_each(&c, &[NodeId(1)], &create, Instant::now()).await.is_err());
    }

    /// The helpers of a group's voters are asked for its files; one that is
    /// not registered or does not answer stops nothing.
    #[tokio::test]
    async fn every_voters_helper_is_asked_to_store_again() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<proto::AdminCall>(4);
        tokio::spawn(proto::serve(listener, tx));
        let mut view = ClusterView::default();
        let voters = vec![NodeId(1), NodeId(2), NodeId(3)];
        view.groups.insert(GroupId(1), plinth_directory::keys::GroupMembers { voters, learners: vec![], restored: None });
        view.helpers = [(NodeId(2), "127.0.0.1:1".to_string()), (NodeId(3), addr.clone()), (NodeId(4), addr)].into();
        let (_keep, view) = watch::channel(Arc::new(view));
        let c = HelperCluster::new(view, Duration::from_secs(2));
        let asked = tokio::spawn(async move { c.store_again(Gap::lost(GroupId(1))).await });
        let (request, reply) = rx.recv().await.unwrap();
        assert_eq!(request, AdminRequest::StoreAgain(Gap::lost(GroupId(1))));
        reply.send(AdminReply::Done(Ok(()))).unwrap();
        asked.await.unwrap();
        assert!(rx.try_recv().is_err(), "node 4 is no voter");
    }

    /// `cluster::came` must send `Admin::FreezeStray` so a restored target
    /// freezes a stray copy regardless of local etcd watch lag, and must never
    /// swallow `"still wait for an earlier move"` as `Ok(false)` without
    /// freezing the copy.
    #[tokio::test]
    async fn came_uses_freeze_stray_and_does_not_swallow_earlier_move_wait() {
        let (g, unit) = (GroupId(5), MoveUnit::VShard(VShardId(3)));
        let soon = Instant::now() + Duration::from_millis(50);
        let mut c = FakeCluster::default();
        c.voters.insert(g, vec![NodeId(5)]);
        lock(&c.leader).insert(g, NodeId(5));
        c.says.push((Admin::Freeze { group: g, unit, epoch: 5 }, "Invalid(\"entries of the unit still wait for an earlier move\")".into()));
        assert_eq!(came(&c, &[NodeId(5)], g, unit, 5, soon).await, Ok(false));
        assert_eq!(c.steps(), vec![Admin::FreezeStray { group: g, unit, epoch: 5 }]);

        lock(&c.log).clear();
        c.says = vec![(Admin::FreezeStray { group: g, unit, epoch: 5 }, "Invalid(\"entries of the unit still wait for an earlier move\")".into())];
        assert!(came(&c, &[NodeId(5)], g, unit, 5, Instant::now()).await.is_err());
    }
}
