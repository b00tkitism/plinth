//! A small slog drain that writes one line per record to stderr.
//!
//! The engine has no async logger and must not block long; stderr lines are
//! short and rare (warnings, role changes, fatal errors). Raft itself gets
//! `slog::Discard`: its info-level chatter is not worth the cost.

use slog::{Drain, Level, Logger, OwnedKVList, Record, KV};
use std::fmt::{self, Write as _};

/// Writes records at or above `min` to stderr.
struct StderrDrain {
    min: Level,
}

/// Collects `key=value` pairs into one string.
struct Line(String);

impl slog::Serializer for Line {
    fn emit_arguments(&mut self, key: slog::Key, val: &fmt::Arguments<'_>) -> slog::Result {
        // Writing into a String cannot fail.
        let _ = write!(self.0, " {}={}", key, val);
        Ok(())
    }
}

impl Drain for StderrDrain {
    type Ok = ();
    type Err = slog::Never;

    fn log(&self, record: &Record<'_>, values: &OwnedKVList) -> Result<(), slog::Never> {
        if !record.level().is_at_least(self.min) {
            return Ok(());
        }
        let mut line = Line(format!("{} {}", record.level().as_short_str(), record.msg()));
        // Serialization into a String only fails if a value's Display fails;
        // the line is still useful without the pair.
        let _ = record.kv().serialize(record, &mut line);
        let _ = values.serialize(record, &mut line);
        eprintln!("{}", line.0);
        Ok(())
    }
}

/// The node's logger: what an operator should know, to stderr.
pub(crate) fn node_logger() -> Logger {
    Logger::root(StderrDrain { min: Level::Info }, slog::o!())
}

/// The logger handed to raft-rs: discards everything.
pub(crate) fn raft_logger() -> Logger {
    Logger::root(slog::Discard, slog::o!())
}
