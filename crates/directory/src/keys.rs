//! etcd key and value formats shared by the client and the helper.
//!
//! The one copy of these formats lives here so the client, the helper and
//! the admin tool can never disagree. Every key sits under one root
//! (`<root>`, [`DEFAULT_ROOT`] unless the engine names its own):
//!
//! DC etcd:
//! - `<root>map/<vshard, 5 digits>` -> `<group>:<epoch>` (see [`EtcdKeys::map_key`])
//! - `<root>peers/<node>` -> engine peer address
//! - `<root>clients/<node>` -> engine client address
//! - `<root>helpers/<node>` -> helper admin address
//! - `<root>leases/<node>` -> the etcd lease of the helper's last registration (it stays when that ends)
//! - `<root>readers/<node>` -> `` (the engine is read-only: read replicas only)
//! - `<root>space/<node>` -> `low` or `stop` (the engine's disk is filling up; no key: enough room)
//! - `<root>drains/<node>` -> `` (an operator empties the engine)
//! - `<root>disks/<node>` -> random id of the data directory the node started with
//! - `<root>fences/<node>` -> how long, in ms, the engine's groups of one voter wait for a missing helper before
//!   they are restored elsewhere: the engine serves them no longer by then (no key: it may for ever)
//! - `<root>voters/<node>` -> `1` or `3`: the voters per group the engine runs with
//! - `<root>groups/<group>` -> `voters=1,2,3;learners=7`, or `voters=;learners=;restored=9` once lost and restored as another
//! - `<root>restores/<group>` -> how far the restore of a lost group is (see [`restore_value`])
//! - `<root>rescues/<group>` -> `node=3`: an operator asks to start the group again there (see [`Rescue`])
//! - `<root>moves/<unit>` -> move intent (see [`MoveIntent`])
//! - `<root>left/<unit>` -> a key whose home left the DC (see [`left_value`])
//! - `<root>planner` -> the placement planner's lock
//!
//! Node ids and group ids hold their DC (`NodeId::in_dc`,
//! `GroupId::in_dc`), so no two DCs share one; vshard ids repeat in every
//! DC.
//!
//! A person may write some of these by hand. What cannot be read then is never
//! passed over in silence ([`EtcdKeys::expected`]).

use plinth_core::cmd::ObjectRef;
use plinth_core::config::Voters;
use plinth_core::{DcId, DirEpoch, GroupId, Key, LeftKey, LogIndex, MapEpoch, MoveUnit, NodeId, VShardId, VSHARDS};

pub use plinth_core::DEFAULT_ETCD_ROOT as DEFAULT_ROOT;

/// Most keys one map transaction writes: etcd's default `--max-txn-ops`.
pub const MAP_TXN_OPS: usize = 128;

/// The etcd keys of one deployment, all under one root: built once at
/// start-up, then only read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EtcdKeys {
    root: String,
    map: String,
    peers: String,
    clients: String,
    helpers: String,
    leases: String,
    readers: String,
    space: String,
    drains: String,
    disks: String,
    fences: String,
    voters: String,
    groups: String,
    moves: String,
    left: String,
    restores: String,
    rescues: String,
    planner_lock: String,
}

impl Default for EtcdKeys {
    fn default() -> Self {
        Self::new(DEFAULT_ROOT)
    }
}

impl EtcdKeys {
    /// The keys under `root` (`/name/`: it starts and ends with `/`).
    pub fn new(root: &str) -> Self {
        assert!(root.len() > 1 && root.starts_with('/') && root.ends_with('/'), "etcd root {root:?} is not /name/");
        let under = |name: &str| format!("{root}{name}");
        EtcdKeys {
            root: root.to_string(),
            map: under("map/"),
            peers: under("peers/"),
            clients: under("clients/"),
            helpers: under("helpers/"),
            leases: under("leases/"),
            readers: under("readers/"),
            space: under("space/"),
            drains: under("drains/"),
            disks: under("disks/"),
            fences: under("fences/"),
            voters: under("voters/"),
            groups: under("groups/"),
            moves: under("moves/"),
            left: under("left/"),
            restores: under("restores/"),
            rescues: under("rescues/"),
            planner_lock: under("planner"),
        }
    }

    /// Root of every key: a view reads and watches everything under it.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// The vshard map: one key per vshard (see [`Self::map_key`]), so a
    /// move's swap is a compare-and-swap of one small key and a watcher
    /// gets only that key.
    pub fn map_prefix(&self) -> &str {
        &self.map
    }

    /// Engine peer addresses.
    pub fn peers_prefix(&self) -> &str {
        &self.peers
    }

    /// Engine client addresses.
    pub fn clients_prefix(&self) -> &str {
        &self.clients
    }

    /// Helper admin addresses.
    pub fn helpers_prefix(&self) -> &str {
        &self.helpers
    }

    /// The etcd lease of each helper's last registration.
    pub fn leases_prefix(&self) -> &str {
        &self.leases
    }

    /// Read-only engines (`EngineConfig::read_only`).
    pub fn readers_prefix(&self) -> &str {
        &self.readers
    }

    /// Engines whose disk is filling up.
    pub fn space_prefix(&self) -> &str {
        &self.space
    }

    /// Engines an operator empties: their copies go to others.
    pub fn drains_prefix(&self) -> &str {
        &self.drains
    }

    /// The data directory each node started with.
    pub fn disks_prefix(&self) -> &str {
        &self.disks
    }

    /// How long the groups of each 1-voter engine wait for a missing helper.
    pub fn fences_prefix(&self) -> &str {
        &self.fences
    }

    /// The voters per group each engine runs with (`EngineConfig::voters`).
    pub fn voters_prefix(&self) -> &str {
        &self.voters
    }

    /// Group membership.
    pub fn groups_prefix(&self) -> &str {
        &self.groups
    }

    /// In-flight move intents.
    pub fn moves_prefix(&self) -> &str {
        &self.moves
    }

    /// Restores of groups that lost their voters, claimed or done (one key
    /// per old group).
    pub fn restores_prefix(&self) -> &str {
        &self.restores
    }

    /// Groups an operator asked to rescue (one key per group).
    pub fn rescues_prefix(&self) -> &str {
        &self.rescues
    }

    /// Key of the rescue an operator asked for `group`.
    pub fn rescue_key(&self, group: GroupId) -> String {
        format!("{}{}", self.rescues, group.0)
    }

    /// The group of a rescue key.
    pub fn parse_rescue_key(&self, key: &str) -> Option<GroupId> {
        key.strip_prefix(self.rescues.as_str())?.parse().ok().map(GroupId)
    }

    /// The rescue stored under `key`, and its group.
    pub fn parse_rescue(&self, key: &str, value: &str) -> Option<(GroupId, Rescue)> {
        Some((self.parse_rescue_key(key)?, parse_rescue_value(value)?))
    }

    /// Key of the restore of `group` (the group whose voters are gone).
    pub fn restore_key(&self, group: GroupId) -> String {
        format!("{}{}", self.restores, group.0)
    }

    /// The group of a restore key.
    pub fn parse_restore_key(&self, key: &str) -> Option<GroupId> {
        key.strip_prefix(self.restores.as_str())?.parse().ok().map(GroupId)
    }

    /// The restore record stored under `key`, and the group that was lost. The
    /// new group is a later one, as in [`Self::parse_group`].
    pub fn parse_restore(&self, key: &str, value: &str) -> Option<(GroupId, RestoreRecord)> {
        let (group, record) = (self.parse_restore_key(key)?, parse_restore_value(value)?);
        (record.to > group).then_some((group, record))
    }

    /// The placement planner's lock.
    pub fn planner_lock(&self) -> &str {
        &self.planner_lock
    }

    /// Key of `v`'s map entry: the vshard in 5 digits, so keys sort by vshard.
    pub fn map_key(&self, v: VShardId) -> String {
        format!("{}{:05}", self.map, v.0)
    }

    /// The vshard of a map key (only the 5-digit form [`Self::map_key`] writes).
    pub fn parse_map_key(&self, key: &str) -> Option<VShardId> {
        let digits = key.strip_prefix(self.map.as_str())?;
        if digits.len() != 5 || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        parse_vshard(digits)
    }

    /// Key of a group's membership entry.
    pub fn group_key(&self, group: GroupId) -> String {
        format!("{}{}", self.groups, group.0)
    }

    /// The group of a membership key.
    pub fn parse_group_key(&self, key: &str) -> Option<GroupId> {
        key.strip_prefix(self.groups.as_str())?.parse().ok().map(GroupId)
    }

    /// The members stored under `key`, and their group. A group is restored as
    /// one with a higher id, as every new one gets: a record that names another
    /// is refused, for whoever followed it would go round in a circle.
    pub fn parse_group(&self, key: &str, value: &str) -> Option<(GroupId, GroupMembers)> {
        let (group, members) = (self.parse_group_key(key)?, parse_group_value(value)?);
        members.restored.is_none_or(|to| to > group).then_some((group, members))
    }

    /// Key of a move intent.
    pub fn move_key(&self, unit: MoveUnit) -> String {
        format!("{}{}", self.moves, unit_name(unit))
    }

    /// Parse a move intent stored under `key`.
    pub fn parse_intent(&self, key: &str, value: &str) -> Option<MoveIntent> {
        parse_intent_value(parse_unit_name(key.strip_prefix(self.moves.as_str())?)?, value)
    }

    /// Keys whose home left this DC: each is noted before its group lets it
    /// go, until no snapshot from before that can be restored any more.
    pub fn left_prefix(&self) -> &str {
        &self.left
    }

    /// Key of the note that `key` left.
    pub fn left_key(&self, key: Key) -> String {
        format!("{}{}", self.left, unit_name(MoveUnit::Key(key)))
    }

    /// Parse the note stored under `key`.
    pub fn parse_left(&self, key: &str, value: &str) -> Option<LeftKey> {
        let MoveUnit::Key(key) = parse_unit_name(key.strip_prefix(self.left.as_str())?)? else { return None };
        let (dc, epoch) = value.strip_prefix("to=")?.split_once(";epoch=")?;
        Some(LeftKey { key, dc: DcId(dc.parse().ok()?), epoch: DirEpoch(epoch.parse().ok()?) })
    }

    /// What `key` should look like, with its value, if it cannot be read as it
    /// is. `None` for one that can, and for one that is none of these keys.
    pub fn expected(&self, key: &str, value: &str) -> Option<&'static str> {
        let under = |prefix: &str| key.starts_with(prefix);
        let (reads, form) = if under(&self.map) {
            (self.parse_map_key(key).is_some() && parse_map_value(value).is_some(), "map/<vshard, 5 digits> with '<group>:<epoch>'")
        } else if under(&self.groups) {
            (self.parse_group(key, value).is_some(), "groups/<group> with 'voters=<nodes>;learners=<nodes>', and ';restored=<group>' for a later group")
        } else if under(&self.restores) {
            (self.parse_restore(key, value).is_some(), "restores/<group> with 'to=<later group>;node=<node>;gone=<nodes>;at=<ms>;end=<index>,<term>'")
        } else if under(&self.rescues) {
            (self.parse_rescue(key, value).is_some(), "rescues/<group> with 'node=<node>'")
        } else if under(&self.moves) {
            (self.parse_intent(key, value).is_some(), "moves/<unit> with 'from=<group>;to=<group>;epoch=<epoch>'")
        } else if under(&self.left) {
            (self.parse_left(key, value).is_some(), "left/<unit of a key> with 'to=<dc>;epoch=<epoch>'")
        } else if under(&self.voters) {
            (parse_node_key(&self.voters, key).is_some() && parse_voters(value).is_some(), "voters/<node> with 1 or 3")
        } else {
            let prefix = self.per_node().into_iter().find(|p| under(p))?;
            (parse_node_key(prefix, key).is_some(), "a key that ends in the number of a node")
        };
        (!reads).then_some(form)
    }

    /// The prefixes of the keys that each node has.
    fn per_node(&self) -> [&str; 9] {
        [&self.peers, &self.clients, &self.helpers, &self.leases, &self.readers, &self.space, &self.drains, &self.disks, &self.fences]
    }
}

/// Value of an engine's voters per group: `1` or `3`.
pub fn parse_voters(value: &str) -> Option<Voters> {
    Voters::try_from(value.parse::<u64>().ok()?).ok()
}

fn parse_vshard(s: &str) -> Option<VShardId> {
    let v: u32 = s.parse().ok()?;
    if v < VSHARDS {
        u16::try_from(v).ok().map(VShardId)
    } else {
        None
    }
}

/// Value of a map entry: `<group>:<epoch>`.
pub fn map_value(group: GroupId, epoch: MapEpoch) -> String {
    format!("{}:{}", group.0, epoch.0)
}

/// Parse a map entry. Only the exact form [`map_value`] writes, with an
/// epoch above 0, is accepted: the move commit point compares the stored
/// text, so a value is readable only if it is the one a swap compares.
pub fn parse_map_value(value: &str) -> Option<(GroupId, MapEpoch)> {
    let (g, e) = value.split_once(':')?;
    let (group, epoch) = (GroupId(g.parse().ok()?), MapEpoch(e.parse().ok()?));
    (epoch.0 > 0 && map_value(group, epoch) == value).then_some((group, epoch))
}

/// Key of a per-node registry entry under `prefix`.
pub fn node_key(prefix: &str, node: NodeId) -> String {
    format!("{prefix}{}", node.0)
}

/// The node of a per-node registry key under `prefix`.
pub fn parse_node_key(prefix: &str, key: &str) -> Option<NodeId> {
    key.strip_prefix(prefix)?.parse().ok().map(NodeId)
}

/// Members of one group as stored in etcd.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GroupMembers {
    /// Voters in the home DC.
    pub voters: Vec<NodeId>,
    /// Learners in the backup DC.
    pub learners: Vec<NodeId>,
    /// A 1-voter group restored as this group on another engine: it has
    /// no members any more, and its old voter drops it.
    pub restored: Option<GroupId>,
}

/// Value of a membership entry (`;restored=<group>` once restored).
pub fn group_value(m: &GroupMembers) -> String {
    let mut s = format!("voters={};learners={}", join_nodes(&m.voters), join_nodes(&m.learners));
    if let Some(g) = m.restored {
        s.push_str(&format!(";restored={}", g.0));
    }
    s
}

/// `1,2,3`.
pub fn join_nodes(nodes: &[NodeId]) -> String {
    nodes.iter().map(|n| n.0.to_string()).collect::<Vec<_>>().join(",")
}

/// Parse a membership value. Unknown fields and values without `voters=` are
/// refused so a typo or empty string is not silently read as no voters/learners.
pub fn parse_group_value(value: &str) -> Option<GroupMembers> {
    let mut m = GroupMembers::default();
    let mut has_voters = false;
    for part in value.split(';').filter(|p| !p.is_empty()) {
        let (name, list) = part.split_once('=')?;
        match name {
            "voters" => {
                m.voters = parse_nodes(list)?;
                has_voters = true;
            }
            "learners" => m.learners = parse_nodes(list)?,
            "restored" => m.restored = Some(GroupId(list.parse().ok()?)),
            _ => return None,
        }
    }
    has_voters.then_some(m)
}

/// Parse `1,2,3` (empty = none).
pub fn parse_nodes(list: &str) -> Option<Vec<NodeId>> {
    list.split(',')
        .filter(|s| !s.is_empty())
        .map(|s| s.trim().parse().ok().map(NodeId))
        .collect()
}

/// Text name of a move unit, used in etcd and S3 keys: `v<vshard>` for a
/// vshard; for a key, `u<id>`, `c<id>` or `d<id>` for kinds 0, 1 and 2
/// (short names kept from the first engine: FROZEN, they are stored), and
/// `k<kind>.<id>` for any other kind.
pub fn unit_name(unit: MoveUnit) -> String {
    match unit {
        MoveUnit::VShard(v) => format!("v{}", v.0),
        MoveUnit::Key(b) => match b.kind {
            0 => format!("u{}", b.id),
            1 => format!("c{}", b.id),
            2 => format!("d{}", b.id),
            kind => format!("k{kind}.{}", b.id),
        },
    }
}

/// Parse a unit name.
pub fn parse_unit_name(s: &str) -> Option<MoveUnit> {
    let (kind, rest) = s.split_at_checked(1)?;
    match kind {
        "v" => parse_vshard(rest).map(MoveUnit::VShard),
        "u" => rest.parse().ok().map(|id| MoveUnit::Key(Key::new(0, id))),
        "c" => rest.parse().ok().map(|id| MoveUnit::Key(Key::new(1, id))),
        "d" => rest.parse().ok().map(|id| MoveUnit::Key(Key::new(2, id))),
        "k" => {
            let (kind, id) = rest.split_once('.')?;
            Some(MoveUnit::Key(Key { kind: kind.parse().ok()?, id: id.parse().ok()? }))
        }
        _ => None,
    }
}

/// The restore of a group whose voters are gone, under
/// [`EtcdKeys::restore_key`]: created by the planner that claims it, kept
/// once done (the alarm record).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreRecord {
    /// The new group.
    pub to: GroupId,
    /// Its engine: in a rescue the one with the old group's last copy.
    pub node: NodeId,
    /// The old group's voters that are gone.
    pub gone: Vec<NodeId>,
    /// Unix ms of the claim.
    pub at_ms: u64,
    /// Where the snapshot restored ends (its index and the term there),
    /// once its base is stored.
    pub end: Option<(LogIndex, u64)>,
    /// Every vshard is served by the new group.
    pub done: bool,
    /// The new group of a claim this one replaced (it stored a base, then
    /// stopped before its fence): its S3 objects are deleted and its id
    /// released with this claim's base.
    pub replaces: Option<GroupId>,
}

/// Value of a restore record: `to=5;node=4;gone=1,2;at=1700000000000[;end=42,7][;done=1]`.
pub fn restore_value(r: &RestoreRecord) -> String {
    let mut s = format!("to={};node={};gone={};at={}", r.to.0, r.node.0, join_nodes(&r.gone), r.at_ms);
    if let Some((index, term)) = r.end {
        s.push_str(&format!(";end={},{term}", index.0));
    }
    if r.done {
        s.push_str(";done=1");
    }
    if let Some(g) = r.replaces {
        s.push_str(&format!(";replaces={}", g.0));
    }
    s
}

/// Parse a restore record; unknown or missing fields refuse it.
pub fn parse_restore_value(value: &str) -> Option<RestoreRecord> {
    let (mut to, mut node, mut gone, mut at_ms) = (None, None, None, None);
    let (mut end, mut done, mut replaces) = (None, false, None);
    for part in value.split(';') {
        let (name, v) = part.split_once('=')?;
        match name {
            "to" => to = Some(GroupId(v.parse().ok()?)),
            "node" => node = Some(NodeId(v.parse().ok()?)),
            "gone" => gone = Some(parse_nodes(v)?),
            "at" => at_ms = Some(v.parse().ok()?),
            "end" => {
                let (index, term) = v.split_once(',')?;
                end = Some((LogIndex(index.parse().ok()?), term.parse().ok()?));
            }
            "done" if v == "1" => done = true,
            "replaces" => replaces = Some(GroupId(v.parse().ok()?)),
            _ => return None,
        }
    }
    Some(RestoreRecord { to: to?, node: node?, gone: gone?, at_ms: at_ms?, end, done, replaces })
}

/// A rescue an operator asked for, under [`EtcdKeys::rescue_key`]: start the
/// group again from the copy on one engine, its other voters being gone for
/// good. The planner deletes it once that is done.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rescue {
    /// The engine with the last copy. One that is no voter of the group: all
    /// its voters are gone, and it starts from its newest snapshot.
    pub node: NodeId,
    /// Why the planner did not do it yet (it goes on trying).
    pub waits: Option<String>,
}

/// Value of a rescue: `node=3[;waits=why]`.
pub fn rescue_value(r: &Rescue) -> String {
    match &r.waits {
        None => format!("node={}", r.node.0),
        Some(why) => format!("node={};waits={why}", r.node.0),
    }
}

/// Parse a rescue.
pub fn parse_rescue_value(value: &str) -> Option<Rescue> {
    let (node, waits) = match value.split_once(";waits=") {
        Some((node, why)) => (node, Some(why.to_string())),
        None => (value, None),
    };
    Some(Rescue { node: NodeId(node.strip_prefix("node=")?.parse().ok()?), waits })
}

/// A move in progress, written before the first step so a new mover can
/// finish or abort it after a crash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveIntent {
    /// What moves.
    pub unit: MoveUnit,
    /// Source group.
    pub from: GroupId,
    /// Target group.
    pub to: GroupId,
    /// Map (or directory) epoch the move starts from; the move swaps to `epoch + 1`.
    pub epoch: u64,
    /// Home moves only: the source and target DC.
    pub dcs: Option<(DcId, DcId)>,
    /// Home moves only: the name of the directory the move commits in
    /// ([`Directory::name`](crate::Directory::name)); only a mover with that
    /// one can tell how the move ends.
    pub dir: String,
    /// The uploaded export, once known.
    pub object: Option<ObjectRef>,
}

/// Value of a move intent:
/// `from=1;to=2;epoch=7[;fromdc=1;todc=2;dir=..][;key=..;len=..;crc=..]`.
pub fn intent_value(i: &MoveIntent) -> String {
    let mut s = format!("from={};to={};epoch={}", i.from.0, i.to.0, i.epoch);
    if let Some((a, b)) = i.dcs {
        s.push_str(&format!(";fromdc={};todc={};dir={}", a.0, b.0, i.dir));
    }
    if let Some(o) = &i.object {
        s.push_str(&format!(";key={};len={};crc={}", o.key, o.len, o.crc));
    }
    s
}

/// Value of the note that a key left: `to=2;epoch=8`.
pub fn left_value(l: &LeftKey) -> String {
    format!("to={};epoch={}", l.dc.0, l.epoch.0)
}

/// Parse the value of `unit`'s move intent.
fn parse_intent_value(unit: MoveUnit, value: &str) -> Option<MoveIntent> {
    let (mut from, mut to, mut epoch) = (None, None, None);
    let (mut okey, mut len, mut crc) = (None, None, None);
    let (mut fromdc, mut todc, mut dir) = (None, None, None);
    for part in value.split(';') {
        let (name, v) = part.split_once('=')?;
        match name {
            "from" => from = Some(GroupId(v.parse().ok()?)),
            "to" => to = Some(GroupId(v.parse().ok()?)),
            "epoch" => epoch = Some(v.parse().ok()?),
            "key" => okey = Some(v.to_string()),
            "len" => len = Some(v.parse().ok()?),
            "crc" => crc = Some(v.parse().ok()?),
            "fromdc" => fromdc = Some(DcId(v.parse().ok()?)),
            "todc" => todc = Some(DcId(v.parse().ok()?)),
            "dir" => dir = Some(v.to_string()),
            _ => return None,
        }
    }
    let object = match (okey, len, crc) {
        (Some(key), Some(len), Some(crc)) => Some(ObjectRef { key, len, crc }),
        (None, None, None) => None,
        _ => return None,
    };
    let (dcs, dir) = match (fromdc, todc, dir) {
        (Some(a), Some(b), Some(dir)) => (Some((a, b)), dir),
        (None, None, None) => (None, String::new()),
        _ => return None,
    };
    Some(MoveIntent { unit, from: from?, to: to?, epoch: epoch?, dcs, dir, object })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> EtcdKeys {
        EtcdKeys::default()
    }

    #[test]
    fn map_keys_and_values() {
        assert_eq!(keys().map_key(VShardId(42)), "/plinth/map/00042");
        assert_eq!(keys().map_key(VShardId(16383)), "/plinth/map/16383");
        assert!(keys().map_key(VShardId(9)) < keys().map_key(VShardId(10)), "keys sort by vshard");
        assert_eq!(keys().parse_map_key(&keys().map_key(VShardId(42))), Some(VShardId(42)));
        for bad in ["/plinth/map/42", "/plinth/map/16384", "/plinth/map/+0042", "/plinth/map/000042", "/plinth/groups/00001", "/plinth/map/"] {
            assert_eq!(keys().parse_map_key(bad), None, "{bad}");
        }
        let entry = (GroupId(u64::MAX), MapEpoch(u64::MAX));
        assert_eq!(parse_map_value(&map_value(entry.0, entry.1)), Some(entry));
        assert_eq!(map_value(GroupId(3), MapEpoch(9)), "3:9");
        for bad in ["3:0", "03:9", "3:09", "3:9:1", "3", ":9", "x:9", "3:-1", "", " 3:9"] {
            assert_eq!(parse_map_value(bad), None, "{bad}");
        }
    }

    #[test]
    fn node_keys() {
        let k = node_key(keys().peers_prefix(), NodeId(12));
        assert_eq!(parse_node_key(keys().peers_prefix(), &k), Some(NodeId(12)));
        assert_eq!(parse_node_key(keys().clients_prefix(), &k), None);
        assert_eq!(parse_node_key(keys().peers_prefix(), "/plinth/peers/z"), None);
    }

    #[test]
    fn group_value_round_trip_and_errors() {
        let m = GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(3)], learners: vec![NodeId(7)], restored: None };
        let v = group_value(&m);
        assert_eq!(v, "voters=1,2,3;learners=7");
        assert_eq!(parse_group_value(&v), Some(m));
        let empty = GroupMembers { voters: vec![NodeId(1)], learners: vec![], restored: None };
        assert_eq!(parse_group_value(&group_value(&empty)), Some(empty));
        assert_eq!(parse_group_value("voters=1;bogus=2"), None);
        assert_eq!(parse_group_value("voters=1,x"), None);
        assert_eq!(parse_group_value("voters"), None);
        assert_eq!(keys().parse_group_key(&keys().group_key(GroupId(4))), Some(GroupId(4)));
        assert_eq!(keys().parse_group_key("/plinth/groups/"), None);
    }

    #[test]
    fn a_restored_group_and_its_restore_record_round_trip() {
        let gone = GroupMembers { voters: vec![], learners: vec![], restored: Some(GroupId(5)) };
        assert_eq!(group_value(&gone), "voters=;learners=;restored=5");
        assert_eq!(parse_group_value(&group_value(&gone)), Some(gone));
        assert_eq!(parse_group_value("voters=;restored=x"), None);
        let mut r = RestoreRecord { to: GroupId(5), node: NodeId(4), gone: vec![NodeId(1), NodeId(2)], at_ms: 9, end: None, done: false, replaces: None };
        assert_eq!(restore_value(&r), "to=5;node=4;gone=1,2;at=9");
        assert_eq!(parse_restore_value(&restore_value(&r)), Some(r.clone()));
        r.end = Some((LogIndex(42), 7));
        r.done = true;
        assert_eq!(restore_value(&r), "to=5;node=4;gone=1,2;at=9;end=42,7;done=1");
        assert_eq!(parse_restore_value(&restore_value(&r)), Some(r));
        assert_eq!(parse_restore_value("to=5;node=4;gone=1"), None, "no claim time");
        assert_eq!(parse_restore_value("to=5;node=4;gone=1;at=9;done=2"), None);
        assert_eq!(parse_restore_value("to=5;node=4;gone=1;at=9;bogus=1"), None);
        assert_eq!(keys().parse_restore_key(&keys().restore_key(GroupId(3))), Some(GroupId(3)));
        assert_eq!(keys().parse_restore_key(&keys().group_key(GroupId(3))), None);
    }

    #[test]
    fn a_rescue_round_trips() {
        for (r, text) in [
            (Rescue { node: NodeId(3), waits: None }, "node=3"),
            (Rescue { node: NodeId(3), waits: Some("engine 1 is back; x=1".into()) }, "node=3;waits=engine 1 is back; x=1"),
        ] {
            assert_eq!(rescue_value(&r), text);
            assert_eq!(parse_rescue_value(text), Some(r));
        }
        for bad in ["", "3", "node=", "node=x", "waits=1"] {
            assert_eq!(parse_rescue_value(bad), None, "{bad}");
        }
        assert_eq!(keys().parse_rescue_key(&keys().rescue_key(GroupId(3))), Some(GroupId(3)));
        assert_eq!(keys().parse_rescue_key(&keys().restore_key(GroupId(3))), None);
    }

    #[test]
    fn unit_names_round_trip() {
        for u in [
            MoveUnit::VShard(VShardId(16383)),
            MoveUnit::Key(Key::new(0, 42)),
            MoveUnit::Key(Key::new(1, 9)),
            MoveUnit::Key(Key::new(2, u64::MAX)),
            MoveUnit::Key(Key { kind: 7, id: 3 }),
        ] {
            assert_eq!(parse_unit_name(&unit_name(u)), Some(u));
        }
        assert_eq!(parse_unit_name(""), None);
        assert_eq!(parse_unit_name("x1"), None);
        assert_eq!(parse_unit_name("v99999"), None);
        assert_eq!(parse_unit_name("uabc"), None);
        assert_eq!(unit_name(MoveUnit::Key(Key { kind: 7, id: 3 })), "k7.3");
        assert_eq!(parse_unit_name("k7"), None);
        assert_eq!(parse_unit_name("k300.1"), None);
    }

    #[test]
    fn intent_round_trip_and_errors() {
        let mut i = MoveIntent {
            unit: MoveUnit::VShard(VShardId(3)),
            from: GroupId(1),
            to: GroupId(2),
            epoch: 5,
            dcs: None,
            dir: String::new(),
            object: None,
        };
        let k = keys().move_key(i.unit);
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        i.object = Some(ObjectRef { key: "move/v3/5".into(), len: 10, crc: 99 });
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        i.dcs = Some((DcId(1), DcId(2)));
        i.dir = "app".into();
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;fromdc=1"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;fromdc=1;todc=2"), None, "no directory");
        assert_eq!(keys().parse_intent(&k, "from=1;to=2"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;key=a"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;zzz=1"), None);
        assert_eq!(keys().parse_intent("/plinth/moves/q1", &intent_value(&i)), None);
    }

    #[test]
    fn a_key_that_left_round_trips() {
        let l = LeftKey { key: Key::new(1, 9), dc: DcId(2), epoch: DirEpoch(8) };
        let k = keys().left_key(l.key);
        assert_eq!((k.as_str(), left_value(&l).as_str()), ("/plinth/left/c9", "to=2;epoch=8"));
        assert_eq!(keys().parse_left(&k, &left_value(&l)), Some(l));
        for bad in ["", "to=2", "epoch=8", "to=x;epoch=8", "to=2;epoch=", "to=2;epoch=8;more=1"] {
            assert_eq!(keys().parse_left(&k, bad), None, "{bad}");
        }
        assert_eq!(keys().parse_left("/plinth/left/v3", "to=2;epoch=8"), None, "a vshard has no home of its own");
        assert_eq!(keys().parse_left(&keys().move_key(MoveUnit::Key(l.key)), "to=2;epoch=8"), None);
    }

    #[test]
    fn every_key_sits_under_the_root() {
        let k = EtcdKeys::new("/engine/");
        assert_eq!(k.root(), "/engine/");
        assert_eq!(k.map_key(VShardId(1)), "/engine/map/00001");
        assert_eq!(k.parse_map_key("/plinth/map/00001"), None, "another root's key");
        assert_eq!(k.group_key(GroupId(2)), "/engine/groups/2");
        assert_eq!(k.move_key(MoveUnit::VShard(VShardId(3))), "/engine/moves/v3");
        assert_eq!(k.planner_lock(), "/engine/planner");
        for p in [k.peers_prefix(), k.clients_prefix(), k.helpers_prefix(), k.leases_prefix(), k.map_prefix(), k.groups_prefix(), k.moves_prefix(), k.left_prefix()] {
            assert!(p.starts_with("/engine/") && p.ends_with('/'), "{p}");
        }
        assert_eq!(EtcdKeys::default().root(), "/plinth/");
    }

    #[test]
    #[should_panic(expected = "is not /name/")]
    fn a_root_without_slashes_is_refused() {
        EtcdKeys::new("engine");
    }

    #[test]
    fn parse_group_value_rejects_empty_and_missing_voters() {
        for bad in ["", ";", ";;", "learners=7", "restored=5"] {
            assert_eq!(parse_group_value(bad), None, "{bad:?}");
            assert_eq!(keys().parse_group(&keys().group_key(GroupId(1)), bad), None, "{bad:?}");
            assert!(keys().expected(&keys().group_key(GroupId(1)), bad).is_some(), "{bad:?}");
        }
    }
}
