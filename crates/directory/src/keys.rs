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
//! - `<root>groups/<group>` -> `voters=1,2,3;learners=7`
//! - `<root>moves/<unit>` -> move intent (see [`MoveIntent`])
//! - `<root>planner` -> the placement planner's lock
//!
//! Group ids and node ids are unique across DCs; vshard ids repeat in
//! every DC.

use plinth_core::cmd::ObjectRef;
use plinth_core::{DcId, GroupId, Key, MapEpoch, MoveUnit, NodeId, VShardId, VSHARDS};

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
    groups: String,
    moves: String,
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
            groups: under("groups/"),
            moves: under("moves/"),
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

    /// Group membership.
    pub fn groups_prefix(&self) -> &str {
        &self.groups
    }

    /// In-flight move intents.
    pub fn moves_prefix(&self) -> &str {
        &self.moves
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

    /// Key of a move intent.
    pub fn move_key(&self, unit: MoveUnit) -> String {
        format!("{}{}", self.moves, unit_name(unit))
    }

    /// Parse a move intent stored under `key`.
    pub fn parse_intent(&self, key: &str, value: &str) -> Option<MoveIntent> {
        parse_intent_value(parse_unit_name(key.strip_prefix(self.moves.as_str())?)?, value)
    }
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
}

/// Value of a membership entry.
pub fn group_value(m: &GroupMembers) -> String {
    format!("voters={};learners={}", join_nodes(&m.voters), join_nodes(&m.learners))
}

fn join_nodes(nodes: &[NodeId]) -> String {
    nodes.iter().map(|n| n.0.to_string()).collect::<Vec<_>>().join(",")
}

/// Parse a membership value. Unknown fields are refused so a typo is not
/// silently read as "no learners".
pub fn parse_group_value(value: &str) -> Option<GroupMembers> {
    let mut m = GroupMembers::default();
    for part in value.split(';').filter(|p| !p.is_empty()) {
        let (name, list) = part.split_once('=')?;
        let nodes = parse_nodes(list)?;
        match name {
            "voters" => m.voters = nodes,
            "learners" => m.learners = nodes,
            _ => return None,
        }
    }
    Some(m)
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
    /// The uploaded export, once known.
    pub object: Option<ObjectRef>,
}

/// Value of a move intent: `from=1;to=2;epoch=7[;key=..;len=..;crc=..]`.
pub fn intent_value(i: &MoveIntent) -> String {
    let mut s = format!("from={};to={};epoch={}", i.from.0, i.to.0, i.epoch);
    if let Some((a, b)) = i.dcs {
        s.push_str(&format!(";fromdc={};todc={}", a.0, b.0));
    }
    if let Some(o) = &i.object {
        s.push_str(&format!(";key={};len={};crc={}", o.key, o.len, o.crc));
    }
    s
}

/// Parse the value of `unit`'s move intent.
fn parse_intent_value(unit: MoveUnit, value: &str) -> Option<MoveIntent> {
    let (mut from, mut to, mut epoch) = (None, None, None);
    let (mut okey, mut len, mut crc) = (None, None, None);
    let (mut fromdc, mut todc) = (None, None);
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
            _ => return None,
        }
    }
    let object = match (okey, len, crc) {
        (Some(key), Some(len), Some(crc)) => Some(ObjectRef { key, len, crc }),
        (None, None, None) => None,
        _ => return None,
    };
    let dcs = match (fromdc, todc) {
        (Some(a), Some(b)) => Some((a, b)),
        (None, None) => None,
        _ => return None,
    };
    Some(MoveIntent { unit, from: from?, to: to?, epoch: epoch?, dcs, object })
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
        let entry = (GroupId(u32::MAX), MapEpoch(u64::MAX));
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
        let m = GroupMembers { voters: vec![NodeId(1), NodeId(2), NodeId(3)], learners: vec![NodeId(7)] };
        let v = group_value(&m);
        assert_eq!(v, "voters=1,2,3;learners=7");
        assert_eq!(parse_group_value(&v), Some(m));
        let empty = GroupMembers { voters: vec![NodeId(1)], learners: vec![] };
        assert_eq!(parse_group_value(&group_value(&empty)), Some(empty));
        assert_eq!(parse_group_value("voters=1;bogus=2"), None);
        assert_eq!(parse_group_value("voters=1,x"), None);
        assert_eq!(parse_group_value("voters"), None);
        assert_eq!(keys().parse_group_key(&keys().group_key(GroupId(4))), Some(GroupId(4)));
        assert_eq!(keys().parse_group_key("/plinth/groups/"), None);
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
            object: None,
        };
        let k = keys().move_key(i.unit);
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        i.object = Some(ObjectRef { key: "move/v3/5".into(), len: 10, crc: 99 });
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        i.dcs = Some((DcId(1), DcId(2)));
        assert_eq!(keys().parse_intent(&k, &intent_value(&i)), Some(i.clone()));
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;fromdc=1"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;key=a"), None);
        assert_eq!(keys().parse_intent(&k, "from=1;to=2;epoch=5;zzz=1"), None);
        assert_eq!(keys().parse_intent("/plinth/moves/q1", &intent_value(&i)), None);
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
        for p in [k.peers_prefix(), k.clients_prefix(), k.helpers_prefix(), k.map_prefix(), k.groups_prefix(), k.moves_prefix()] {
            assert!(p.starts_with("/engine/") && p.ends_with('/'), "{p}");
        }
        assert_eq!(EtcdKeys::default().root(), "/plinth/");
    }

    #[test]
    #[should_panic(expected = "is not /name/")]
    fn a_root_without_slashes_is_refused() {
        EtcdKeys::new("engine");
    }
}
