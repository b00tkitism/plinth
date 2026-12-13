//! The core depends on no engine: every local (path) dependency of the
//! workspace is a plinth crate or vendored code, and no crate names a
//! path dependency of its own. Engines bring their own workspaces; the
//! core's own tests run the test-only kv engine (`plinth-kvtest`).

use std::fs;
use std::path::{Path, PathBuf};

/// Every crate of the workspace.
const CRATES: &[&str] = &["core", "wire", "log", "runtime", "state", "node", "helper", "sim", "simrun", "kvtest", "directory"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The `path = "..."` values of `manifest`.
fn paths(manifest: &str) -> Vec<String> {
    manifest
        .lines()
        .filter_map(|l| l.split_once("path = \"").and_then(|(_, rest)| rest.split_once('"')).map(|(p, _)| p.to_string()))
        .collect()
}

/// A workspace path dependency that is not one of ours.
fn foreign(path: &str) -> bool {
    !(path.starts_with("crates/") || path.starts_with("vendor/"))
}

#[test]
fn local_dependencies_are_plinth_crates_or_vendored() {
    let root_manifest = fs::read_to_string(root().join("Cargo.toml")).expect("root manifest");
    let bad: Vec<String> = paths(&root_manifest).into_iter().filter(|p| foreign(p)).collect();
    assert!(bad.is_empty(), "path dependencies outside the workspace: {bad:?}");
    for c in CRATES {
        let manifest = fs::read_to_string(root().join("crates").join(c).join("Cargo.toml")).expect("manifest");
        assert!(paths(&manifest).is_empty(), "{c}: dependencies come from the workspace table");
        for line in manifest.lines().filter(|l| l.contains(".workspace = true") && !l.starts_with("[")) {
            let name = line.split('.').next().unwrap_or("").trim();
            let ours = name.starts_with("plinth-");
            let listed = root_manifest.lines().any(|l| l.starts_with(&format!("{name} ")));
            assert!(ours || listed, "{c}: {name} is neither a plinth crate nor a listed dependency");
        }
    }
}

#[test]
fn the_check_tells_local_from_foreign_paths() {
    assert_eq!(paths("a = { path = \"crates/core\" }\nb = \"1\"\n"), vec!["crates/core".to_string()]);
    assert!(!foreign("crates/core") && !foreign("vendor/raft"));
    assert!(foreign("../other/crates/x"));
}
