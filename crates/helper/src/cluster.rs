//! How admin tools reach engines: through each node's helper (admin
//! protocol), behind a trait so movers and promotion are tested with fakes.

use crate::proto::{self, AdminReply, AdminRequest};
use plinth_directory::ClusterView;
use plinth_core::cmd::ObjectRef;
use plinth_core::control::{Admin, GroupStatus};
use plinth_core::{GroupId, LogIndex, MoveUnit, NodeId};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::Instant;

/// One DC's engines, as an admin tool sees them.
pub trait Cluster: Send + Sync {
    /// Run an admin step on one node's engine. A step for a group's log
    /// fails on a node that is not the group's leader.
    fn step_on(&self, node: NodeId, admin: Admin) -> impl Future<Output = Result<(), String>> + Send;
    /// Export a frozen unit on one node and upload it under `key`.
    fn export_on(&self, node: NodeId, group: GroupId, unit: MoveUnit, key: String) -> impl Future<Output = Result<ObjectRef, String>> + Send;
    // CONTRACT: added (item 38, live vshard moves).
    /// Export a live move's base (`base` none) or its delta against `base`
    /// on one node and upload it under `key` (`Admin::ExportLive`).
    fn export_live_on(
        &self,
        node: NodeId,
        group: GroupId,
        unit: MoveUnit,
        key: String,
        base: Option<ObjectRef>,
    ) -> impl Future<Output = Result<ObjectRef, String>> + Send;
    // CONTRACT: added (restore of 1-voter groups).
    /// On one node's helper: store the base of group `to` restored from
    /// group `from`'s newest snapshot in S3, after deleting the objects of
    /// the new group `replaces` of a replaced claim, and return its index
    /// (`restore::store_base`).
    fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> impl Future<Output = Result<LogIndex, String>> + Send;
    /// One node's group status.
    fn status_of(&self, node: NodeId) -> impl Future<Output = Result<Vec<GroupStatus>, String>> + Send;
    /// Voters of a group per the DC's etcd.
    fn voters(&self, group: GroupId) -> Vec<NodeId>;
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

    async fn export_on(&self, node: NodeId, group: GroupId, unit: MoveUnit, key: String) -> Result<ObjectRef, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::Export { group, unit, key }, self.timeout).await? {
            AdminReply::Exported(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn export_live_on(&self, node: NodeId, group: GroupId, unit: MoveUnit, key: String, base: Option<ObjectRef>) -> Result<ObjectRef, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::ExportLive { group, unit, key, base }, self.timeout).await? {
            AdminReply::Exported(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<LogIndex, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::RestoreBase { from, to, replaces }, self.timeout).await? {
            AdminReply::Restored(r) => r,
            AdminReply::Done(Err(e)) => Err(e),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    async fn status_of(&self, node: NodeId) -> Result<Vec<GroupStatus>, String> {
        match proto::call(&self.addr(node)?, &AdminRequest::Status, self.timeout).await? {
            AdminReply::Status(s) => Ok(s),
            other => Err(format!("unexpected reply {other:?}")),
        }
    }

    fn voters(&self, group: GroupId) -> Vec<NodeId> {
        self.view.borrow().voters(group).to_vec()
    }

    fn nodes(&self) -> Vec<NodeId> {
        self.view.borrow().helpers.keys().copied().collect()
    }
}

/// Pause between rounds over a group's voters.
pub(crate) const ROUND_PAUSE: Duration = Duration::from_millis(200);

/// Run a log step on whichever voter of `group` is leader, retrying over
/// all voters until one accepts or `deadline` passes. Steps must be
/// idempotent in the engine: a repeat of a committed step succeeds.
pub async fn step<C: Cluster>(c: &C, group: GroupId, admin: &Admin, deadline: Instant) -> Result<(), String> {
    let mut last = format!("group {} has no voters", group.0);
    loop {
        for node in c.voters(group) {
            match c.step_on(node, admin.clone()).await {
                Ok(()) => return Ok(()),
                Err(e) => last = format!("node {}: {e}", node.0),
            }
        }
        if Instant::now() + ROUND_PAUSE > deadline {
            return Err(format!("{admin:?} not done: {last}"));
        }
        tokio::time::sleep(ROUND_PAUSE).await;
    }
}

/// Export a unit from `group`'s leader, like [`step`].
pub async fn export<C: Cluster>(c: &C, group: GroupId, unit: MoveUnit, key: &str, deadline: Instant) -> Result<ObjectRef, String> {
    let mut last = format!("group {} has no voters", group.0);
    loop {
        for node in c.voters(group) {
            match c.export_on(node, group, unit, key.to_string()).await {
                Ok(o) => return Ok(o),
                Err(e) => last = format!("node {}: {e}", node.0),
            }
        }
        if Instant::now() + ROUND_PAUSE > deadline {
            return Err(format!("export of {unit:?} not done: {last}"));
        }
        tokio::time::sleep(ROUND_PAUSE).await;
    }
}

/// Rounds over the voters a delta export is tried for (one retry covers a
/// dropped connection to the leader that exported the base).
const DELTA_ROUNDS: u32 = 2;

/// Export a live move's base or delta from `group`'s leader, like
/// [`export`]. Only the leader that exported the base exports its delta, so
/// a delta fails if the leader changed in between, and waiting for a new
/// leader cannot help: a delta is tried for `DELTA_ROUNDS` rounds only,
/// and the mover aborts at once instead of holding the vshard frozen for
/// the whole step deadline.
pub async fn export_live<C: Cluster>(
    c: &C,
    group: GroupId,
    unit: MoveUnit,
    key: &str,
    base: Option<&ObjectRef>,
    deadline: Instant,
) -> Result<ObjectRef, String> {
    let mut last = format!("group {} has no voters", group.0);
    let mut rounds = 0;
    loop {
        for node in c.voters(group) {
            match c.export_live_on(node, group, unit, key.to_string(), base.cloned()).await {
                Ok(o) => return Ok(o),
                Err(e) => last = format!("node {}: {e}", node.0),
            }
        }
        rounds += 1;
        if Instant::now() + ROUND_PAUSE > deadline || (base.is_some() && rounds >= DELTA_ROUNDS) {
            return Err(format!("live export of {unit:?} not done: {last}"));
        }
        tokio::time::sleep(ROUND_PAUSE).await;
    }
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
        pub exports: Mutex<u32>,
        /// The newest snapshot index of each group in the fake S3, and the
        /// restored bases stored: (node, from, to).
        pub snapshots: BTreeMap<GroupId, LogIndex>,
        pub bases: Mutex<Vec<(NodeId, GroupId, GroupId)>>,
        /// Engines asked for their status, in order.
        pub asked: Mutex<Vec<NodeId>>,
        /// The replaced claims' new groups whose S3 objects were deleted.
        pub replaced: Mutex<Vec<GroupId>>,
    }

    impl FakeCluster {
        pub fn steps(&self) -> Vec<Admin> {
            lock(&self.log).clone()
        }

        fn group_of(a: &Admin) -> GroupId {
            match a {
                Admin::CreateGroup { group, .. }
                | Admin::JoinGroup { group }
                | Admin::ChangeMembers { group, .. }
                | Admin::TransferLeader { group, .. }
                | Admin::Freeze { group, .. }
                | Admin::Export { group, .. }
                | Admin::Import { group, .. }
                | Admin::Activate { group, .. }
                | Admin::Release { group, .. }
                | Admin::Unfreeze { group, .. }
                | Admin::DropImport { group, .. }
                | Admin::ExportLive { group, .. }
                | Admin::ImportDelta { group, .. }
                | Admin::IndexMerge { group, .. }
                | Admin::RestoreGroup { group, .. }
                | Admin::DropGroup { group, .. }
                | Admin::SetFollowers { group, .. }
                | Admin::SetReplicas { group, .. } => *group,
            }
        }
    }

    impl Cluster for FakeCluster {
        async fn step_on(&self, node: NodeId, admin: Admin) -> Result<(), String> {
            if lock(&self.refuse).contains(&admin) {
                return Err("refused".into());
            }
            let per_node = matches!(admin, Admin::CreateGroup { .. } | Admin::JoinGroup { .. } | Admin::RestoreGroup { .. } | Admin::DropGroup { .. });
            let g = Self::group_of(&admin);
            if !per_node && lock(&self.leader).get(&g) != Some(&node) {
                return Err("not leader".into());
            }
            lock(&self.log).push(admin);
            Ok(())
        }

        async fn export_on(&self, node: NodeId, group: GroupId, _unit: MoveUnit, key: String) -> Result<ObjectRef, String> {
            if lock(&self.leader).get(&group) != Some(&node) {
                return Err("not leader".into());
            }
            *lock(&self.exports) += 1;
            Ok(export_object(&key))
        }

        /// Logged as its `Admin::ExportLive` step (refused while listed).
        async fn export_live_on(&self, node: NodeId, group: GroupId, unit: MoveUnit, key: String, base: Option<ObjectRef>) -> Result<ObjectRef, String> {
            let admin = Admin::ExportLive { group, unit, base };
            if lock(&self.refuse).contains(&admin) {
                return Err("refused".into());
            }
            if lock(&self.leader).get(&group) != Some(&node) {
                return Err("not leader".into());
            }
            lock(&self.log).push(admin);
            Ok(export_object(&key))
        }

        async fn restore_base_on(&self, node: NodeId, from: GroupId, to: GroupId, replaces: Option<GroupId>) -> Result<LogIndex, String> {
            let index = *self.snapshots.get(&from).ok_or("no snapshot")?;
            lock(&self.replaced).extend(replaces);
            lock(&self.bases).push((node, from, to));
            Ok(index)
        }

        async fn status_of(&self, node: NodeId) -> Result<Vec<GroupStatus>, String> {
            lock(&self.asked).push(node);
            self.statuses.get(&node).cloned().ok_or_else(|| "down".into())
        }

        fn voters(&self, group: GroupId) -> Vec<NodeId> {
            self.voters.get(&group).cloned().unwrap_or_default()
        }

        fn nodes(&self) -> Vec<NodeId> {
            let mut n: Vec<NodeId> = self.voters.values().flatten().copied().chain(self.statuses.keys().copied()).collect();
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
    use plinth_core::VShardId;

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

    /// Item 38: a refused delta is not retried until the deadline (a new
    /// leader can never answer it); a base is.
    #[tokio::test]
    async fn a_refused_delta_gives_up_after_two_rounds() {
        let c = cluster();
        let base = fake::export_object("b");
        lock(&c.refuse).push(Admin::ExportLive { group: GroupId(1), unit: V, base: Some(base.clone()) });
        let far = Instant::now() + Duration::from_secs(3_600);
        let started = Instant::now();
        assert!(export_live(&c, GroupId(1), V, "d", Some(&base), far).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(export_live(&c, GroupId(1), V, "b", None, far).await, Ok(fake::export_object("b")));
        assert_eq!(c.steps(), vec![Admin::ExportLive { group: GroupId(1), unit: V, base: None }]);
    }

    #[tokio::test]
    async fn export_and_step_each() {
        let c = cluster();
        let o = export(&c, GroupId(1), V, "move/v1/2", Instant::now() + Duration::from_secs(1)).await.unwrap();
        assert_eq!(o.key, "move/v1/2");
        assert!(export(&c, GroupId(7), V, "k", Instant::now()).await.is_err());
        let create = Admin::CreateGroup { group: GroupId(1), voters: vec![NodeId(1)], learners: vec![] };
        step_each(&c, &[NodeId(1), NodeId(2)], &create, Instant::now()).await.unwrap();
        assert_eq!(c.steps().len(), 2);
        lock(&c.refuse).push(create.clone());
        assert!(step_each(&c, &[NodeId(1)], &create, Instant::now()).await.is_err());
    }
}
