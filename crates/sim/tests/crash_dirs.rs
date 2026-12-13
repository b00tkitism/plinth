//! The crash-point registry covers every directory the core writes.

use std::collections::BTreeSet;

/// Every directory the core names is one the crash-point registry knows: a
/// new kind of file fails here until its steps get points. `fetch` and
/// `runs` hold files only the helper writes (installed whole); the node
/// reads them.
#[test]
fn every_core_directory_is_registered() {
    const WITH_POINTS: [&str; 4] = ["log", "snap", "warm", "move"];
    const HELPER_WRITTEN: [&str; 2] = ["fetch", "runs"];
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut found = BTreeSet::new();
    for krate in ["node", "log", "state"] {
        for entry in std::fs::read_dir(root.join(krate).join("src")).expect("crate sources") {
            let path = entry.expect("dir entry").path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !name.ends_with(".rs") || name.contains("test") {
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("source");
            // Production code only: a file's unit tests are its last part.
            let code = text.split("#[cfg(test)]\nmod tests {").next().unwrap_or("");
            for (at, _) in code.match_indices('"') {
                let rest = &code[at + 1..];
                let word: String = rest.chars().take_while(|c| c.is_ascii_lowercase()).collect();
                if !word.is_empty() && rest[word.len()..].starts_with('/') {
                    found.insert(word);
                }
            }
        }
    }
    let unknown: Vec<&String> = found.iter().filter(|d| !WITH_POINTS.contains(&d.as_str()) && !HELPER_WRITTEN.contains(&d.as_str())).collect();
    assert!(unknown.is_empty(), "core directories without crash points: {unknown:?}");
    for d in WITH_POINTS {
        assert!(found.contains(d), "{d} no longer named by the core: update the registry");
    }
}
