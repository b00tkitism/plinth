//! Entry points for fuzzing and for the random-bytes
//! tests: what the helper reads from S3, etcd, the admin socket and config
//! files. Any input must come back: no panic, no hang, no allocation beyond
//! what the input justifies. Built only for tests and `cargo fuzz`
//! (`cfg(fuzzing)`).

use crate::config::{AdminConfig, HelperConfig, S3Config};
use crate::files::{parse_object_key, parse_side_key, parse_snap_name, parse_warm_name, resolve, safe_relative};
use crate::jobs::Floor;
use crate::proto::{AdminReply, AdminRequest};
use plinth_directory::keys::{
    parse_group_value, parse_map_value, parse_node_key, parse_nodes, parse_rescue_value, parse_restore_value, parse_unit_name,
    EtcdKeys,
};
use plinth_core::config::EngineConfig;
use plinth_core::control::{Admin, AdminError};
use plinth_core::cold::FileId;
use plinth_wire::from_bytes;

/// Small S3 objects and etcd values (floor, dead list, vshard map, move
/// intents, group members, restore records) and the object keys and file names the helper
/// lists, one per line.
pub fn objects(data: &[u8]) {
    let _ = Floor::decode(data);
    let text = String::from_utf8_lossy(data);
    let keys = EtcdKeys::default();
    for line in text.lines() {
        let _ = FileId::parse(line);
        let _ = parse_object_key("", line);
        let _ = parse_object_key("dc1/g1/snap/", line);
        let _ = parse_side_key("", line);
        let _ = parse_snap_name(line);
        let _ = parse_warm_name(line);
        if safe_relative(line) {
            let _ = resolve("/data", line);
        }
        let _ = parse_node_key("", line);
        let _ = keys.parse_group_key(line);
        let _ = keys.parse_map_key(line);
        let _ = parse_map_value(line);
        let _ = parse_group_value(line);
        let _ = parse_restore_value(line);
        let _ = parse_rescue_value(line);
        let _ = keys.parse_rescue_key(line);
        let _ = keys.parse_restore_key(line);
        let _ = parse_nodes(line);
        let _ = parse_unit_name(line);
        if let Some((key, value)) = line.split_once('=') {
            let _ = keys.parse_intent(key, value);
            let _ = keys.expected(key, value);
        }
    }
}

/// Admin socket frames, both ways.
pub fn admin(data: &[u8]) {
    let _ = from_bytes::<AdminRequest>(data);
    let _ = from_bytes::<AdminReply>(data);
    let _ = from_bytes::<Admin>(data);
    let _ = from_bytes::<AdminError>(data);
}

/// Configuration files: the helper's, the admin tool's and the engine's
/// (read by the engine binary with the same `toml::from_str`).
pub fn config(data: &[u8]) {
    let Ok(text) = std::str::from_utf8(data) else { return };
    let _ = HelperConfig::parse(text);
    let _ = AdminConfig::parse(text);
    let _ = toml::from_str::<S3Config>(text);
    let _ = toml::from_str::<EngineConfig>(text);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]

        #[test]
        fn readers_take_random_bytes(data in proptest::collection::vec(any::<u8>(), 0..256)) {
            objects(&data);
            admin(&data);
            config(&data);
        }

        /// Text close to the real shapes: digits, separators, key words.
        #[test]
        fn readers_take_random_text(data in "[0-9a-z/=.,:_\\-\\[\\] \"\n]{0,120}") {
            objects(data.as_bytes());
            config(data.as_bytes());
        }
    }
}
