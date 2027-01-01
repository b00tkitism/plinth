//! Data directory format. Only the engine holding LOCK publishes a marker.
//! A crash before rename leaves the original directory usable.
use std::io::{self, Read, Write};
use std::path::Path;
use std::fs::{self, File};
use plinth_core::config::{DATA_FORMAT, FORMAT_FILE};

pub(super) fn open(dir: &Path, from: Option<&str>) -> Result<(), String> {
    check(dir, from).map_err(|e| format!("{}: {e}", dir.display()))
}

fn check(dir: &Path, from: Option<&str>) -> io::Result<()> {
    let path = dir.join(FORMAT_FILE);
    match File::open(&path) {
        Ok(f) => {
            let mut found = Vec::new();
            f.take(64).read_to_end(&mut found)?;
            if found == DATA_FORMAT {
                return Ok(());
            }
            return Err(io::Error::other("unknown or corrupt PLINTH-FORMAT, expected 1.8"));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    // A freshly enrolled helper may already have written its lock and disk id.
    // 1.7 had no format marker. Never guess the version of existing state.
    if from != Some("1.7") {
        for name in ["log", "snap", "warm", "runs"] {
            if dir.join(name).try_exists()? {
                return Err(io::Error::other("unversioned data: confirm a 1.7 backup and start with PLINTH_UPGRADE_FROM=1.7"));
            }
        }
    }
    let tmp = dir.join(".PLINTH-FORMAT.new");
    match fs::remove_file(&tmp) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut f = File::create_new(&tmp)?;
    f.write_all(DATA_FORMAT)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn adopt_only_a_known_predecessor_and_never_relabel_a_newer_format() {
        let d = std::env::temp_dir().join(format!("plinth-format-{}", std::process::id()));
        fs::create_dir(&d).unwrap();
        fs::create_dir(d.join("log")).unwrap();
        fs::write(d.join("log/entry"), b"keep").unwrap();
        assert!(open(&d, None).is_err());
        assert!(open(&d, Some("1.6")).is_err());
        fs::write(d.join(".PLINTH-FORMAT.new"), b"partial").unwrap();
        open(&d, Some("1.7")).unwrap();
        open(&d, None).unwrap();
        assert_eq!(fs::read(d.join("log/entry")).unwrap(), b"keep");
        fs::write(d.join(FORMAT_FILE), b"1.9\n").unwrap();
        assert!(open(&d, Some("1.7")).is_err());
        assert_eq!(fs::read(d.join(FORMAT_FILE)).unwrap(), b"1.9\n");
        fs::remove_dir_all(d).unwrap();
    }
}
