//! Startup validation tests for `plinth-feedrelay`.

use std::process::Command;

/// Starting `plinth-feedrelay` with `etcd = []` must fail with a non-zero exit
/// status without touching `cache_dir`.
#[test]
fn empty_etcd_exits_nonzero_without_wiping_cache_dir() {
    let dir = std::env::temp_dir().join(format!("feedrelay-empty-etcd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cache_dir = dir.join("cache");
    std::fs::create_dir_all(&cache_dir).unwrap();
    let seg = cache_dir.join("4-00000000000000000003.seg");
    std::fs::write(&seg, b"keep").unwrap();
    let cfg = dir.join("relay.toml");
    std::fs::write(
        &cfg,
        format!(
            "listen = \"127.0.0.1:0\"\ncache_dir = {:?}\netcd = []\n\n[s3]\ndc = 1\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"test\"\naccess_key_env = \"PLINTH_TEST_S3_KEY\"\nsecret_key_env = \"PLINTH_TEST_S3_SECRET\"\n",
            cache_dir.to_str().unwrap()
        ),
    )
    .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_plinth-feedrelay"))
        .arg("--config")
        .arg(&cfg)
        .env("PLINTH_TEST_S3_KEY", "k")
        .env("PLINTH_TEST_S3_SECRET", "s")
        .output()
        .expect("spawn plinth-feedrelay");
    let kept = seg.exists();
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success(),
        "empty etcd must exit non-zero, stdout={}, stderr={stderr}",
        String::from_utf8_lossy(&out.stdout),
    );
    assert!(stderr.contains("at least one endpoint"), "empty etcd must fail config validation before starting etcd view, got: {stderr}");
    assert!(kept, "cache_dir must not be wiped when startup config is rejected");
}
