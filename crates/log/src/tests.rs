//! End-to-end tests of `RaftLog` on the fake disk.

use crate::record::Record;
use crate::testkit::*;
use crate::{decode_marker, encode_marker, LogEvent, RaftLog, SnapshotMarker};
use plinth_core::config::Tune;
use plinth_core::io::{Input, IoError, Output};
use plinth_core::{LogIndex, Mono};
use raft::eraftpb::{ConfState, Entry, Snapshot, SnapshotMetadata};
use raft::{Error, GetEntriesContext, Storage, StorageError};

fn voters(ids: &[u64]) -> ConfState {
    ConfState { voters: ids.to_vec(), ..ConfState::default() }
}

fn store(e: StorageError) -> raft::Result<Vec<Entry>> {
    Err(Error::Store(e))
}

fn tick(log: &mut RaftLog, disk: &mut FakeDisk) -> Vec<LogEvent> {
    let mut out = Vec::new();
    log.tick(Mono(1), &mut out);
    drive(log, disk, out)
}

/// Write `n` single-entry records, one persist each, all committed.
fn fill(log: &mut RaftLog, disk: &mut FakeDisk, from: u64, to: u64, term: u64, len: usize) {
    for i in from..=to {
        let ev = persist(log, disk, i, vec![entry(i, term, len)], None);
        assert_eq!(persisted(&ev), vec![i], "persist {i}: {ev:?}");
    }
}

/// The engine's periodic sync reaches this log.
/// The engine's periodic syncfs: the log takes no part in it.
fn sync_now(disk: &mut FakeDisk) {
    disk.exec(Output::SyncFs { token: plinth_core::io::Token { tag: 0, group: 0, seq: 0 } });
}

/// How many `SyncWanted` are in `events`.
fn sync_wanted(events: &[LogEvent]) -> usize {
    events.iter().filter(|e| matches!(e, LogEvent::SyncWanted)).count()
}

fn reopen(disk: &mut FakeDisk, segment_bytes: u64) -> RaftLog {
    disk.crash();
    let (log, ev) = open(disk, segment_bytes, true);
    assert!(recovered(&ev), "{ev:?}");
    log
}

fn reopen_fatal(disk: &mut FakeDisk, segment_bytes: u64) -> String {
    disk.crash();
    let (_, ev) = open(disk, segment_bytes, true);
    assert!(!recovered(&ev), "{ev:?}");
    match ev.iter().find_map(|e| if let LogEvent::Fatal(s) = e { Some(s.clone()) } else { None }) {
        Some(s) => s,
        None => panic!("no fatal: {ev:?}"),
    }
}

fn all_entries(log: &RaftLog) -> Vec<Entry> {
    let first = log.first_index().unwrap();
    let last = log.last_index().unwrap();
    log.entries(first, last + 1, None, GetEntriesContext::empty(false)).unwrap()
}

fn evict_all(log: &mut RaftLog, disk: &mut FakeDisk, commit: u64) {
    let mut out = Vec::new();
    log.set_commit(commit, &mut out);
    drive(log, disk, out);
    log.ram_budget = 0;
    log.set_applied(LogIndex(commit));
    tick(log, disk);
}

fn last_file(disk: &FakeDisk) -> String {
    disk.segment_names().last().cloned().unwrap()
}

fn mutate(disk: &mut FakeDisk, name: &str, f: impl Fn(&mut Vec<u8>)) {
    for map in [&mut disk.files, &mut disk.durable] {
        if let Some(bytes) = map.get_mut(name) {
            f(bytes);
        }
    }
}

// ----- recovery -----------------------------------------------------------

#[test]
fn empty_dir_recovers_to_empty_log() {
    let mut disk = FakeDisk::default();
    let (log, ev) = open(&mut disk, 1 << 20, true);
    assert!(recovered(&ev));
    assert!(log.is_recovered());
    assert_eq!(log.first_index().unwrap(), 1);
    assert_eq!(log.last_index().unwrap(), 0);
    assert_eq!(log.term(0).unwrap(), 0);
    assert_eq!(log.initial_state().unwrap().hard_state, Default::default());
    assert!(disk.files.is_empty());
}

/// A member whose leader lacks entries it committed lowers its commit and
/// applied floor (`lower_floors`); the leader's entries then replace the
/// old ones, and recovery keeps the lowered floors under them.
#[test]
fn lowered_floors_survive_recovery_under_the_replacing_entries() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 2, entries(1, 6, 2, 50), Some(hard(2, 1, 6)));
    log.set_applied(LogIndex(6));
    let mut out = Vec::new();
    log.lower_floors(LogIndex(4), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!((log.initial_state().unwrap().hard_state.commit, log.applied()), (4, LogIndex(4)));
    let ev = persist(&mut log, &mut disk, 3, entries(5, 7, 3, 50), Some(hard(3, 2, 4)));
    assert_eq!(persisted(&ev), vec![3]);
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!((log.initial_state().unwrap().hard_state.commit, log.applied()), (4, LogIndex(4)));
    assert_eq!((log.last_index().unwrap(), log.term(5).unwrap()), (7, 3));
}

/// The configuration changes above the lowered floor go with it, in RAM and
/// after a crash that keeps the lowering or not; the changes below it, and
/// which one is the newest, stay.
#[test]
fn lowering_the_floors_takes_back_the_configuration_changes_above() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3, 4]), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 2, entries(1, 8, 2, 50), Some(hard(2, 1, 8)));
    for (index, v) in [(3, &[1, 2, 3][..]), (6, &[1, 2]), (7, &[1])] {
        let mut out = Vec::new();
        log.set_conf_state(LogIndex(index), voters(v), &mut out);
        drive(&mut log, &mut disk, out);
        log.set_applied(LogIndex(index));
    }
    persist(&mut log, &mut disk, 3, entries(9, 9, 2, 50), None);
    let mut log = reopen(&mut disk, 1 << 20);
    assert_eq!((log.initial_state().unwrap().conf_state, log.applied()), (voters(&[1]), LogIndex(7)));
    assert!(log.conf_change_above(LogIndex(5)));
    let mut out = Vec::new();
    log.lower_floors(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 4, entries(6, 7, 3, 50), Some(hard(3, 2, 5)));
    let reopened = reopen(&mut disk, 1 << 20);
    for log in [&log, &reopened] {
        assert_eq!((log.initial_state().unwrap().conf_state, log.applied()), (voters(&[1, 2, 3]), LogIndex(5)));
        assert!(!log.conf_change_above(LogIndex(5)));
        assert_eq!(log.newest_change(), Some((&voters(&[1, 2, 3, 4]), &voters(&[1, 2, 3]))));
    }
}

#[test]
fn list_error_is_fatal() {
    let mut disk = FakeDisk::default();
    disk.list_error = Some(IoError::Os(13));
    let (log, ev) = open(&mut disk, 1 << 20, true);
    assert!(fatal(&ev));
    assert!(!log.is_recovered());
}

#[test]
fn clean_recovery_restores_everything() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![1]);
    let ev = persist(&mut log, &mut disk, 2, entries(1, 10, 2, 50), Some(hard(2, 1, 7)));
    assert_eq!(persisted(&ev), vec![2]);
    log.set_applied(LogIndex(5));
    // Records without a persist number are durable with the next one.
    assert_eq!(persisted(&persist(&mut log, &mut disk, 3, Vec::new(), None)), vec![3]);
    let before = all_entries(&log);

    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 10);
    assert_eq!(all_entries(&log), before);
    let state = log.initial_state().unwrap();
    assert_eq!(state.hard_state, hard(2, 1, 7));
    assert_eq!(state.conf_state, voters(&[1, 2, 3]));
    assert_eq!(log.applied(), LogIndex(5));
    assert_eq!(log.term(10).unwrap(), 2);
}

#[test]
fn recovery_appends_at_the_record_boundary_before_a_zero_tail() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 22, true);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    let path = disk.segment_names().pop().unwrap();
    let file = disk.durable.get_mut(&path).unwrap();
    let end = file.len();
    file.resize(1 << 20, 0);
    let mut log = reopen(&mut disk, 1 << 22);
    assert_eq!(log.last_index().unwrap(), 10);
    fill(&mut log, &mut disk, 11, 12, 1, 100);
    assert_eq!(disk.files[&path].len(), 1 << 20);
    assert!(disk.files[&path][end..].iter().any(|b| *b != 0));
    let after = reopen(&mut disk, 1 << 22);
    assert_eq!(all_entries(&after), all_entries(&log));
}

#[test]
fn recovery_across_many_segments() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 40, 1, 100);
    fill(&mut log, &mut disk, 41, 60, 3, 100);
    assert!(disk.segment_names().len() > 5, "{:?}", disk.segment_names());
    let before = all_entries(&log);
    let log = reopen(&mut disk, 600);
    assert_eq!(all_entries(&log), before);
    assert_eq!(log.term(40).unwrap(), 1);
    assert_eq!(log.term(41).unwrap(), 3);
}

#[test]
fn unsynced_data_is_lost_on_crash() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 3, 1, 10);
    // Issue a persist but never complete its IO.
    let mut out = Vec::new();
    log.persist(4, None, vec![entry(4, 1, 10)], None, &mut out);
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 3);
}

#[test]
fn torn_tail_is_cut_and_zeroed() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 5, 1, 30);
    let name = last_file(&disk);
    let full = disk.files[&name].len();
    mutate(&mut disk, &name, |b| b.truncate(full - 3));

    let mut log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 4);
    // The rest of the file was overwritten with zeros and synced.
    let len = disk.durable[&name].len();
    assert_eq!(len, (full - 3).next_multiple_of(4096), "whole blocks");
    let cut = log.segments.last().unwrap().end as usize;
    assert!(disk.durable[&name][cut..].iter().all(|b| *b == 0));

    // Appending after the repair works and survives another restart.
    fill(&mut log, &mut disk, 5, 6, 2, 30);
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 6);
    assert_eq!(log.term(5).unwrap(), 2);
}

/// A last write of which the first sector is missing.
fn cut_short(file: &mut Vec<u8>, len: usize) {
    file.resize((file.len() + 9).next_multiple_of(512), 0);
    file.extend(std::iter::repeat_n(7, len));
}

#[test]
fn garbage_tail_in_last_segment_is_torn() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 3, 1, 30);
    let name = last_file(&disk);
    mutate(&mut disk, &name, |b| cut_short(b, 100));
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 3);
}

#[test]
fn zero_tail_reads_as_clean_end() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 20, 1, 100);
    let first = disk.segment_names()[0].clone();
    mutate(&mut disk, &first, |b| b.extend_from_slice(&[0u8; 50]));
    let log = reopen(&mut disk, 600);
    assert_eq!(log.last_index().unwrap(), 20);
}

#[test]
fn record_with_good_crc_but_bad_payload_is_fatal() {
    let mut disk = FakeDisk::default();
    let mut bytes = segment_bytes(&[Record::Begin { index: 1, term: 0 }]);
    let payload = [crate::record::ENTRIES, 1, 2, 3];
    bytes.extend_from_slice(&3u32.to_le_bytes());
    bytes.extend_from_slice(&crc32c::crc32c(&payload).to_le_bytes());
    bytes.extend_from_slice(&payload);
    put_file(&mut disk, 1, bytes);
    reopen_fatal(&mut disk, 1 << 20);
}

#[test]
fn segment_without_begin_is_fatal() {
    let mut disk = FakeDisk::default();
    put_file(&mut disk, 1, segment_bytes(&[Record::HardState(hard(1, 0, 0))]));
    let reason = reopen_fatal(&mut disk, 1 << 20);
    assert!(reason.contains("BEGIN"), "{reason}");
}

#[test]
fn begin_must_match_file_name() {
    let mut disk = FakeDisk::default();
    put_file(&mut disk, 5, segment_bytes(&[Record::Begin { index: 1, term: 0 }]));
    reopen_fatal(&mut disk, 1 << 20);
}

#[test]
fn empty_last_segment_is_removed() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 3, 1, 10);
    put_file(&mut disk, 4, Vec::new());
    let mut log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 3);
    assert_eq!(disk.segment_names().len(), 1);
    // A later roll can reuse the name.
    fill(&mut log, &mut disk, 4, 5, 1, 10);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 5);
}

/// Recover from `disk`, holding back every output `hold` matches (it is
/// returned instead of executed).
fn open_holding(disk: &mut FakeDisk, segment_bytes: u64, hold: impl Fn(&Output) -> bool) -> (RaftLog, Vec<LogEvent>, Vec<Output>) {
    let mut log = RaftLog::new(GROUP, &tune(segment_bytes), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    let mut held = Vec::new();
    let mut events = Vec::new();
    while let Some(o) = queue.pop_front() {
        if hold(&o) {
            held.push(o);
            continue;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    (log, events, held)
}

/// A crash right after creating the first segment leaves it empty.
/// Recovery removes it before it reports `Recovered`, so group creation
/// cannot bootstrap a segment of the same name while that removal still
/// runs (whose completion could drop the new segment).
#[test]
fn removal_of_empty_leftover_keeps_new_segment_of_same_name() {
    let mut disk = FakeDisk::default();
    put_file(&mut disk, 1, Vec::new());
    let (mut log, ev, held) = open_holding(&mut disk, 1 << 20, |o| matches!(o, Output::Remove { .. }));
    assert!(!recovered(&ev), "reported while the removal runs: {ev:?}");
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(recovered(&drive(&mut log, &mut disk, held)));
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev), "{ev:?}");
    assert_eq!(persisted(&ev), vec![1]);
    let mut log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]));
    fill(&mut log, &mut disk, 1, 3, 1, 10);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 3);
}

#[test]
fn commit_outside_log_is_fatal() {
    let mut disk = FakeDisk::default();
    put_file(
        &mut disk,
        1,
        segment_bytes(&[Record::Begin { index: 1, term: 0 }, Record::HardState(hard(1, 0, 5))]),
    );
    let reason = reopen_fatal(&mut disk, 1 << 20);
    assert!(reason.contains("commit"), "{reason}");
}

#[test]
fn unknown_files_are_ignored() {
    let mut disk = FakeDisk::default();
    disk.files.insert(format!("{DIR}/notes.txt"), vec![1, 2, 3]);
    disk.dir_durable.insert(format!("{DIR}/notes.txt"));
    let (log, ev) = open(&mut disk, 1 << 20, true);
    assert!(recovered(&ev));
    assert_eq!(log.last_index().unwrap(), 0);
}

#[test]
fn recovery_reads_big_segments_in_chunks() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 64 << 20, true);
    // ~9 MiB in one segment: more than two recovery chunks.
    for i in 0..9u64 {
        let es: Vec<Entry> = (0..16).map(|k| entry(i * 16 + k + 1, 1, 64 << 10)).collect();
        persist(&mut log, &mut disk, i + 1, es, None);
    }
    assert_eq!(disk.segment_names().len(), 1);
    disk.reads = 0;
    let log = reopen(&mut disk, 64 << 20);
    assert_eq!(log.last_index().unwrap(), 144);
    assert!(disk.reads >= 3, "{}", disk.reads);
}

#[test]
fn open_failure_during_recovery_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 2, 1, 10);
    disk.crash();
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    // Answer the list, then fail the open.
    let list = out.pop().unwrap();
    let mut out = Vec::new();
    let listed = disk.exec(list).unwrap();
    log.on_input(Mono(1), listed, &mut out);
    let Some(Output::Open { token, .. }) = out.pop() else { panic!("no open") };
    let ev = log.on_input(Mono(1), Input::Opened { token, result: Err(IoError::Os(5)) }, &mut Vec::new());
    assert!(fatal(&ev));
}

/// A new segment's open that found no descriptor was fatal; now the
/// node is told to shed cached handles and the open runs again at the
/// next tick.
#[test]
fn a_segment_open_without_descriptors_is_retried_at_the_next_tick() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4096, true);
    let (mut refused, mut n) = (false, 0);
    let mut events = Vec::new();
    while !refused && n < 20 {
        n += 1;
        let mut out = Vec::new();
        log.persist(n, None, vec![entry(n, 1, 3_000)], None, &mut out);
        let mut queue: std::collections::VecDeque<Output> = out.into();
        while let Some(o) = queue.pop_front() {
            let input = match o {
                Output::Open { token, create: true, .. } if !refused => {
                    refused = true;
                    Some(Input::Opened { token, result: Err(IoError::Os(24)) })
                }
                o => disk.exec(o),
            };
            if let Some(input) = input {
                let mut more = Vec::new();
                log.on_input_into(Mono(1), input, &mut more, &mut events);
                queue.extend(more);
            }
        }
    }
    assert!(refused, "the entries rolled to a new segment");
    assert!(!fatal(&events), "{events:?}");
    assert!(events.iter().any(|e| matches!(e, LogEvent::FdShortage)));
    assert!(!persisted(&events).contains(&n), "waits for the open");
    let mut out = Vec::new();
    log.tick(Mono(2), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev), "{ev:?}");
    assert!(persisted(&ev).contains(&n), "{ev:?}");
}

#[test]
fn a_segment_open_out_of_descriptors_for_too_long_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4096, true);
    let mut events = Vec::new();
    let mut tick = 1;
    for n in 1..=200 {
        let mut out = Vec::new();
        if fatal(&events) {
            break;
        }
        log.persist(n, None, vec![entry(n, 1, 3_000)], None, &mut out);
        tick += 1;
        log.tick(Mono(tick), &mut out);
        let mut queue: std::collections::VecDeque<Output> = out.into();
        while let Some(o) = queue.pop_front() {
            let input = match o {
                Output::Open { token, create: true, .. } => Some(Input::Opened { token, result: Err(IoError::Os(24)) }),
                o => disk.exec(o),
            };
            if let Some(input) = input {
                let mut more = Vec::new();
                log.on_input_into(Mono(tick), input, &mut more, &mut events);
                queue.extend(more);
            }
        }
    }
    assert!(fatal(&events), "gives up after OPEN_FD_RETRIES_MAX ticks");
    let shortages = events.iter().filter(|e| matches!(e, LogEvent::FdShortage)).count();
    assert_eq!(shortages, crate::writer::OPEN_FD_RETRIES_MAX as usize);
}

#[test]
fn sync_dir_out_of_descriptors_retries_at_the_next_tick_and_fails_past_cap() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut refused = false;
    let mut events = Vec::new();
    let mut out = Vec::new();
    log.persist(1, None, vec![entry(1, 1, 10)], None, &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        let input = match o {
            Output::SyncDir { token, .. } if !refused => {
                refused = true;
                Some(Input::Done { token, result: Err(IoError::Os(24)) })
            }
            o => disk.exec(o),
        };
        if let Some(input) = input {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    assert!(refused, "segment creation issued SyncDir");
    assert!(!fatal(&events), "{events:?}");
    assert!(events.iter().any(|e| matches!(e, LogEvent::FdShortage)));
    assert!(!persisted(&events).contains(&1), "waits for SyncDir retry");
    let mut out = Vec::new();
    log.tick(Mono(2), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev), "{ev:?}");
    assert!(persisted(&ev).contains(&1), "{ev:?}");

    // Persistent ENFILE on SyncDir fails fatally after OPEN_FD_RETRIES_MAX shortages.
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut events = Vec::new();
    let mut out = Vec::new();
    log.persist(1, None, vec![entry(1, 1, 10)], None, &mut out);
    for tick in 1..=(crate::writer::OPEN_FD_RETRIES_MAX + 5) {
        if fatal(&events) {
            break;
        }
        if tick > 1 {
            log.tick(Mono(u64::from(tick)), &mut out);
        }
        let mut queue: std::collections::VecDeque<Output> = std::mem::take(&mut out).into();
        while let Some(o) = queue.pop_front() {
            let input = match o {
                Output::SyncDir { token, .. } => Some(Input::Done { token, result: Err(IoError::Os(23)) }),
                o => disk.exec(o),
            };
            if let Some(input) = input {
                let mut more = Vec::new();
                log.on_input_into(Mono(u64::from(tick)), input, &mut more, &mut events);
                queue.extend(more);
            }
        }
    }
    assert!(fatal(&events), "gives up after OPEN_FD_RETRIES_MAX ticks");
    let shortages = events.iter().filter(|e| matches!(e, LogEvent::FdShortage)).count();
    assert_eq!(shortages, crate::writer::OPEN_FD_RETRIES_MAX as usize);
}

#[test]
fn recovery_list_and_open_out_of_descriptors_retry_at_the_next_tick_and_fail_past_cap() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 3, 1, 20);
    disk.crash();

    // Transient EMFILE on Output::List during recovery retries on the next tick.
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let mut refused = false;
    let mut events = Vec::new();
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        let input = match o {
            Output::List { token, .. } if !refused => {
                refused = true;
                Some(Input::Listed { token, result: Err(IoError::Os(24)) })
            }
            o => disk.exec(o),
        };
        if let Some(input) = input {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    assert!(refused, "recovery issued List");
    assert!(!fatal(&events), "{events:?}");
    assert!(events.iter().any(|e| matches!(e, LogEvent::FdShortage)));
    assert!(!recovered(&events) && log.is_reading());
    let mut out = Vec::new();
    log.tick(Mono(2), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev) && recovered(&ev), "{ev:?}");
    assert_eq!(log.last_index().unwrap(), 3);

    // Transient ENFILE on Output::Open during recovery retries on the next tick.
    disk.crash();
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let mut refused = false;
    let mut events = Vec::new();
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        let input = match o {
            Output::Open { token, create: false, .. } if !refused => {
                refused = true;
                Some(Input::Opened { token, result: Err(IoError::Os(23)) })
            }
            o => disk.exec(o),
        };
        if let Some(input) = input {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    assert!(refused, "recovery issued Open");
    assert!(!fatal(&events), "{events:?}");
    assert!(events.iter().any(|e| matches!(e, LogEvent::FdShortage)));
    assert!(!recovered(&events) && log.is_reading());
    let mut out = Vec::new();
    log.tick(Mono(2), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev) && recovered(&ev), "{ev:?}");
    assert_eq!(log.last_index().unwrap(), 3);

    // Persistent EMFILE on List or Open fails fatally after OPEN_FD_RETRIES_MAX shortages.
    for fail_list in [true, false] {
        disk.crash();
        let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        let mut events = Vec::new();
        for tick in 1..=(crate::writer::OPEN_FD_RETRIES_MAX + 5) {
            if fatal(&events) {
                break;
            }
            if tick > 1 {
                log.tick(Mono(u64::from(tick)), &mut out);
            }
            let mut queue: std::collections::VecDeque<Output> = std::mem::take(&mut out).into();
            while let Some(o) = queue.pop_front() {
                let input = match o {
                    Output::List { token, .. } if fail_list => {
                        Some(Input::Listed { token, result: Err(IoError::Os(24)) })
                    }
                    Output::Open { token, create: false, .. } if !fail_list => {
                        Some(Input::Opened { token, result: Err(IoError::Os(24)) })
                    }
                    o => disk.exec(o),
                };
                if let Some(input) = input {
                    let mut more = Vec::new();
                    log.on_input_into(Mono(u64::from(tick)), input, &mut more, &mut events);
                    queue.extend(more);
                }
            }
        }
        assert!(fatal(&events), "fail_list={fail_list}: gives up after OPEN_FD_RETRIES_MAX ticks");
        let shortages = events.iter().filter(|e| matches!(e, LogEvent::FdShortage)).count();
        assert_eq!(shortages, crate::writer::OPEN_FD_RETRIES_MAX as usize, "fail_list={fail_list}");
    }
}

#[test]
fn read_failure_during_recovery_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 2, 1, 10);
    disk.fail_reads = true;
    reopen_fatal(&mut disk, 1 << 20);
}

// ----- writes ---------------------------------------------------------------

#[test]
fn calls_before_recovery_are_fatal() {
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    let mut out = Vec::new();
    log.persist(1, None, vec![entry(1, 1, 1)], None, &mut out);
    let mut disk = FakeDisk::default();
    let ev = drive(&mut log, &mut disk, out);
    assert!(fatal(&ev), "{ev:?}");
    // After a fatal error nothing more happens.
    let mut out = Vec::new();
    log.persist(2, None, vec![entry(1, 1, 1)], None, &mut out);
    assert!(drive(&mut log, &mut disk, out).is_empty());
}

#[test]
fn start_twice_does_nothing() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.start(Mono(2), &mut out);
    assert!(out.is_empty());
}

#[test]
fn foreign_tokens_are_ignored() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let token = plinth_core::io::Token { tag: plinth_core::io::tag::LOG, group: 99, seq: 1 };
    let ev = log.on_input(Mono(1), Input::Synced { token, result: Err(IoError::Os(5)) }, &mut Vec::new());
    assert!(ev.is_empty());
    let mine = plinth_core::io::Token { tag: plinth_core::io::tag::LOG, group: GROUP.0, seq: 9999 };
    let ev = log.on_input(Mono(1), Input::Synced { token: mine, result: Err(IoError::Os(5)) }, &mut Vec::new());
    assert!(ev.is_empty(), "stale token must be ignored: {ev:?}");
}

#[test]
fn persist_is_visible_at_once_and_durable_on_event() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, None, entries(1, 3, 1, 10), Some(hard(1, 1, 0)), &mut out);
    // raft-rs reads what it just persisted before the IO completes.
    assert_eq!(log.last_index().unwrap(), 3);
    assert_eq!(log.term(3).unwrap(), 1);
    assert_eq!(log.initial_state().unwrap().hard_state, hard(1, 1, 0));
    let ev = drive(&mut log, &mut disk, out);
    assert_eq!(persisted(&ev), vec![1]);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 3);
}

/// Entries raft reads back (one append per follower) share the bytes the
/// log was given: no copy of an entry's data, however often it is read.
#[test]
fn entries_read_back_share_the_persisted_bytes() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let given = entries(1, 3, 1, 300);
    let at: Vec<*const u8> = given.iter().map(|e| e.data.as_ptr()).collect();
    let mut out = Vec::new();
    log.persist(1, None, given, Some(hard(1, 1, 0)), &mut out);
    for _ in 0..2 {
        let got = log.entries(1, 4, None, GetEntriesContext::empty(false)).unwrap();
        assert_eq!(got.iter().map(|e| e.data.as_ptr()).collect::<Vec<_>>(), at);
    }
}

/// Every `Persisted` must follow a sync that came after the last write.
#[test]
fn persisted_strictly_in_order_and_after_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 700, true);
    let mut trace = Vec::new();
    let mut queue: std::collections::VecDeque<Output> = Default::default();
    let mut next = 1u64;
    let mut seen = Vec::new();
    // Interleave persists with single IO completions.
    for round in 0..200u64 {
        if round % 3 != 2 && next <= 60 {
            let mut out = Vec::new();
            log.persist(next, None, vec![entry(next, 1, 40)], None, &mut out);
            queue.extend(out);
            next += 1;
        }
        if let Some(o) = queue.pop_front() {
            let is_write = matches!(o, Output::Write { .. });
            let is_sync = matches!(o, Output::Sync { .. });
            if let Some(input) = disk.exec(o) {
                if is_write {
                    trace.push("write");
                }
                if is_sync {
                    trace.push("sync");
                }
                let mut out = Vec::new();
                for e in log.on_input(Mono(1), input, &mut out) {
                    if let LogEvent::Persisted(n) = e {
                        trace.push("persisted");
                        seen.push(n);
                    }
                }
                queue.extend(out);
            }
        }
    }
    seen.extend(persisted(&drive(&mut log, &mut disk, queue.into())));
    assert!(seen.windows(2).all(|w| w[0] < w[1]), "{seen:?}");
    assert_eq!(seen.last(), Some(&60));
    let mut dirty = false;
    for t in trace {
        match t {
            "write" => dirty = true,
            "sync" => dirty = false,
            _ => assert!(!dirty, "Persisted before sync"),
        }
    }
    assert_eq!(reopen(&mut disk, 700).last_index().unwrap(), 60);
}

#[test]
fn group_commit_shares_one_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 1, 1, 10);
    let syncs = disk.syncs;
    let mut out = Vec::new();
    log.persist(2, None, vec![entry(2, 1, 10)], None, &mut out);
    // While the first write runs, more persists only buffer.
    let mut more = Vec::new();
    log.persist(3, None, vec![entry(3, 1, 10)], None, &mut more);
    log.persist(4, None, vec![entry(4, 1, 10)], None, &mut more);
    assert!(more.iter().all(|o| matches!(o, Output::SetTimer { .. })), "{more:?}");
    out.extend(more);
    let ev = drive(&mut log, &mut disk, out);
    assert_eq!(persisted(&ev), vec![2, 4]);
    assert_eq!(disk.syncs - syncs, 2);
}

#[test]
fn write_failure_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    disk.fail_writes = true;
    let ev = persist(&mut log, &mut disk, 1, vec![entry(1, 1, 1)], None);
    assert!(fatal(&ev));
    assert!(persisted(&ev).is_empty());
}

#[test]
fn sync_failure_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    disk.fail_syncs = true;
    let ev = persist(&mut log, &mut disk, 1, vec![entry(1, 1, 1)], None);
    assert!(fatal(&ev));
    assert!(persisted(&ev).is_empty());
}

#[test]
fn existing_file_at_new_segment_name_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    // Something left a file where the first segment goes (not visible at
    // recovery, e.g. created after the listing).
    disk.files.insert(format!("{DIR}/{:020}.log", 1), vec![1]);
    let ev = persist(&mut log, &mut disk, 1, vec![entry(1, 1, 1)], None);
    assert!(fatal(&ev), "{ev:?}");
}

#[test]
fn non_consecutive_entries_are_fatal_via_wake_timer() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, None, vec![entry(1, 1, 1), entry(3, 1, 1)], None, &mut out);
    assert!(out.iter().any(|o| matches!(o, Output::SetTimer { at: Mono(0), .. })));
    assert!(fatal(&drive(&mut log, &mut disk, out)));
}

#[test]
fn entries_after_a_gap_are_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let ev = persist(&mut log, &mut disk, 1, vec![entry(5, 1, 1)], None);
    assert!(fatal(&ev));
}

#[test]
fn divergent_tail_is_overwritten() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 1, 20), Some(hard(1, 0, 3)));
    persist(&mut log, &mut disk, 2, entries(6, 8, 2, 21), Some(hard(2, 0, 3)));
    assert_eq!(log.last_index().unwrap(), 8);
    assert_eq!(log.term(5).unwrap(), 1);
    assert_eq!(log.term(6).unwrap(), 2);
    assert_eq!(log.entries(1, 10, None, GetEntriesContext::empty(false)), store(StorageError::Unavailable));
    let before = all_entries(&log);
    let mut log = reopen(&mut disk, 1 << 20);
    assert_eq!(all_entries(&log), before);
    // The disk index never sends a read to the replaced entries.
    evict_all(&mut log, &mut disk, 8);
    assert_eq!(log.ram.first_index(), None);
    let mut out = Vec::new();
    log.read_committed(7, LogIndex(1), LogIndex(9), usize::MAX, &mut out);
    let ev = drive(&mut log, &mut disk, out);
    let got = ev.iter().find_map(|e| match e {
        LogEvent::ReadDone { request: 7, entries } => Some(entries.clone()),
        _ => None,
    });
    assert_eq!(got, Some(before));
}

#[test]
fn overwrite_across_segments() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 20, 1, 100);
    assert!(disk.segment_names().len() > 2);
    // Replace 4.. which lives in an older segment.
    persist(&mut log, &mut disk, 21, entries(4, 6, 2, 100), None);
    assert_eq!(log.last_index().unwrap(), 6);
    let before = all_entries(&log);
    let mut log = reopen(&mut disk, 600);
    assert_eq!(all_entries(&log), before);
    fill(&mut log, &mut disk, 7, 30, 2, 100);
    let mut log = reopen(&mut disk, 600);
    assert_eq!(log.term(10).unwrap(), 2);
    assert_eq!(log.term(3).unwrap(), 1);
    evict_all(&mut log, &mut disk, 30);
    let mut out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(31), usize::MAX, &mut out);
    let ev = drive(&mut log, &mut disk, out);
    let Some(LogEvent::ReadDone { entries, .. }) = ev.into_iter().find(|e| matches!(e, LogEvent::ReadDone { .. }))
    else {
        panic!("no read")
    };
    assert_eq!(entries.len(), 30);
    for (i, e) in entries.iter().enumerate() {
        assert_eq!(e.index, i as u64 + 1);
        assert_eq!(e.term, if e.index < 4 { 1 } else { 2 });
    }
}

/// A divergent overwrite can land in a segment whose name is above
/// the record's first index (the segment rolled before the overwrite). If a
/// compaction then removes the older segments, recovery starts at that
/// segment's BEGIN, whose term for `name - 1` predates the overwrite. The
/// overwrite record, read later in the same segment, must still replace the
/// old tail and give the term of `first - 1`.
#[test]
fn overwrite_below_segment_name_survives_compaction_and_restart() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 1, 100), Some(hard(1, 1, 3)));
    // The first segment is full: 11.. starts segment 11 with BEGIN(11, term 1).
    persist(&mut log, &mut disk, 2, entries(11, 15, 1, 100), None);
    assert_eq!(disk.segment_names().len(), 2);
    // A term-2 leader replaces 4..; its record goes into segment 11.
    persist(&mut log, &mut disk, 3, entries(4, 10, 2, 100), Some(hard(2, 2, 3)));
    let mut out = Vec::new();
    log.set_commit(10, &mut out);
    log.compact(LogIndex(11), &mut out);
    assert!(!fatal(&drive(&mut log, &mut disk, out)));
    assert_eq!(disk.segment_names().len(), 1, "segment 1 is removed");
    assert_eq!((log.first_index().unwrap(), log.last_index().unwrap()), (11, 10));
    assert_eq!(log.term(10).unwrap(), 2);

    let mut log = reopen(&mut disk, 600);
    assert_eq!((log.first_index().unwrap(), log.last_index().unwrap()), (11, 10), "replaced entries came back");
    assert_eq!(log.term(10).unwrap(), 2);

    // New entries after the compaction, then another restart.
    persist(&mut log, &mut disk, 4, entries(11, 12, 2, 100), Some(hard(2, 2, 12)));
    let log = reopen(&mut disk, 600);
    assert_eq!(log.last_index().unwrap(), 12);
    assert_eq!(log.term(10).unwrap(), 2);
    assert_eq!(all_entries(&log), entries(11, 12, 2, 100));
}

#[test]
fn segments_roll_at_size() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    let names = disk.segment_names();
    assert!(names.len() >= 5, "{names:?}");
    // Names are the first index each segment starts with, ascending.
    let parsed = crate::recovery::parse_names(
        &names.iter().map(|n| n.trim_start_matches(&format!("{DIR}/")).to_string()).collect::<Vec<_>>(),
    );
    assert!(parsed.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(parsed[0], 1);
}

thread_local! {
    pub(super) static VOTER_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static REMOVAL_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[test]
fn an_idle_writer_needs_no_voter_lookup() {
    for members in [&[1][..], &[1, 2, 3][..]] {
        let mut disk = FakeDisk::default();
        let (mut log, _) = open(&mut disk, 1 << 20, false);
        let mut out = Vec::new();
        log.bootstrap(1, voters(members), &mut out);
        drive(&mut log, &mut disk, out);
        let syncs = disk.syncs;
        VOTER_READS.set(0);
        let ev = persist(&mut log, &mut disk, 2, entries(1, 3, 1, 10), None);
        assert_eq!(persisted(&ev), vec![2]);
        assert!(VOTER_READS.get() > 0);
        assert_eq!(disk.syncs > syncs, members.len() == 1);
        VOTER_READS.set(0);
        let syncs = disk.syncs;
        assert!(tick(&mut log, &mut disk).is_empty());
        assert_eq!(disk.syncs, syncs);
        assert_eq!(VOTER_READS.get(), 0, "voter lookups on idle tick");
    }
}

#[test]
fn the_only_segment_needs_no_removal_check() {
    for safe in [false, true] {
        let mut disk = FakeDisk::default();
        let (mut log, _) = open(&mut disk, 600, safe);
        fill(&mut log, &mut disk, 1, 1, 1, 100);
        assert_eq!(disk.segment_names().len(), 1);
        REMOVAL_CHECKS.set(0);
        assert!(tick(&mut log, &mut disk).is_empty());
        let idle = REMOVAL_CHECKS.get();
        fill(&mut log, &mut disk, 2, 30, 1, 100);
        let before = disk.segment_names().len();
        assert!(before > 1);
        REMOVAL_CHECKS.set(0);
        let mut out = Vec::new();
        log.set_commit(30, &mut out);
        log.compact(LogIndex(26), &mut out);
        drive(&mut log, &mut disk, out);
        assert!(REMOVAL_CHECKS.get() > 0);
        assert!(disk.segment_names().len() < before);
        assert_eq!(reopen(&mut disk, 600).last_index().unwrap(), 30);
        assert_eq!(idle, 0, "removal checks on idle tick");
    }
}

#[test]
fn periodic_mode_reports_before_sync_and_asks_the_engine_for_one() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    let ev = persist(&mut log, &mut disk, 1, entries(1, 3, 1, 10), None);
    assert_eq!(persisted(&ev), vec![1]);
    assert_eq!(sync_wanted(&ev), 1);
    assert_eq!(disk.syncs, 0);
    assert!(disk.timers.is_empty(), "no timer of its own: the engine has one");
    sync_now(&mut disk);
    assert_eq!(disk.syncs, 1);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 3);
}

#[test]
fn periodic_mode_asks_for_each_written_batch_and_never_syncs_on_a_tick() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    assert_eq!(sync_wanted(&persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), None)), 1);
    // The engine keeps one flag: asking again costs it nothing.
    assert_eq!(sync_wanted(&persist(&mut log, &mut disk, 2, entries(3, 3, 1, 10), None)), 1);
    let mut out = Vec::new();
    log.tick(Mono(1).plus_ms(1000), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(disk.syncs, 0, "the engine's timer syncs, not the tick");
    sync_now(&mut disk);
    assert_eq!(disk.syncs, 1);
    assert_eq!(sync_wanted(&persist(&mut log, &mut disk, 3, entries(4, 4, 1, 10), None)), 1, "new data asks again");
}

#[test]
fn safe_mode_tick_never_syncs_on_its_own() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 3, 1, 10), None);
    let syncs = disk.syncs;
    let mut out = Vec::new();
    log.tick(Mono(1).plus_ms(1000), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(disk.syncs, syncs);
}

#[test]
fn set_commit_only_moves_forward() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 5, 1, 10), Some(hard(1, 0, 2)));
    let mut out = Vec::new();
    log.set_commit(4, &mut out);
    log.set_commit(3, &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.initial_state().unwrap().hard_state.commit, 4);
    assert_eq!(persisted(&persist(&mut log, &mut disk, 2, Vec::new(), None)), vec![2]);
    assert_eq!(reopen(&mut disk, 1 << 20).initial_state().unwrap().hard_state.commit, 4);
}

#[test]
fn conf_history_answers_snapshot_metadata() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1]), &mut out);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    assert_eq!(log.newest_change(), None, "one configuration: no change yet");
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(5), voters(&[1, 2]), &mut out);
    log.set_conf_state(LogIndex(9), voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.newest_change(), Some((&voters(&[1, 2]), &voters(&[1, 2, 3]))));
    log.set_marker(SnapshotMarker { index: LogIndex(7), term: 1 });
    let snap = log.snapshot(0, 2).unwrap();
    let meta = snap.metadata.clone().unwrap();
    assert_eq!((meta.index, meta.term), (7, 1));
    assert_eq!(meta.conf_state, Some(voters(&[1, 2])));
    assert_eq!(decode_marker(&snap.data).unwrap(), SnapshotMarker { index: LogIndex(7), term: 1 });
    assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]));
    assert_eq!(persisted(&persist(&mut log, &mut disk, 11, Vec::new(), None)), vec![11]);
    let log = reopen(&mut disk, 600);
    assert_eq!(log.snapshot(7, 2).unwrap(), snap);
    assert_eq!(log.newest_change(), Some((&voters(&[1, 2]), &voters(&[1, 2, 3]))), "recovered");
    assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]));
}

/// A committed trim past the change is enough, though it cannot be done yet.
#[test]
fn the_newest_change_is_kept_until_an_owed_trim_passes_it() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(5), voters(&[2, 3]), &mut out);
    log.set_commit(10, &mut out);
    let marker = |index| SnapshotMarker { index: LogIndex(index), term: 1 };
    log.owe_trim(LogIndex(5), marker(4));
    assert_eq!(log.newest_change(), Some((&voters(&[1, 2, 3]), &voters(&[2, 3]))), "entry 5 stays");
    log.owe_trim(LogIndex(6), marker(5));
    drive(&mut log, &mut disk, out);
    assert_eq!((log.newest_change(), log.first_index().unwrap()), (None, 1));
    persist(&mut log, &mut disk, 11, Vec::new(), None);
    assert_eq!(reopen(&mut disk, 1 << 20).newest_change(), None, "recovered");
}

#[test]
fn the_newest_change_is_kept_until_a_compaction_passes_it() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(5), voters(&[2, 3]), &mut out);
    log.set_commit(10, &mut out);
    log.compact(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.newest_change(), Some((&voters(&[1, 2, 3]), &voters(&[2, 3]))), "entry 5 is still served");
    let mut out = Vec::new();
    log.compact(LogIndex(6), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.newest_change(), None);
}

/// Sim seeds 5000000, 5000128 and others (member changes): a voter removed
/// while the log was trimmed and then added back needs the marker, but the
/// configuration at the marker does not list it. raft refuses a snapshot
/// that does not list its receiver, so it never caught up. Such a receiver
/// gets the configuration at the marker with itself as a learner (it
/// applies its own addition from the log after the marker); every other
/// receiver gets that configuration unchanged.
#[test]
fn a_member_added_after_the_marker_receives_itself_as_a_learner() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    let mut out = Vec::new();
    // Node 2 leaves at 4 and comes back at 9; the marker is between.
    log.set_conf_state(LogIndex(4), voters(&[1, 3]), &mut out);
    log.set_conf_state(LogIndex(9), voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    log.set_marker(SnapshotMarker { index: LogIndex(7), term: 1 });
    let conf_to = |to: u64| log.snapshot(0, to).unwrap().metadata.unwrap().conf_state.unwrap();
    assert_eq!(conf_to(2), ConfState { voters: vec![1, 3], learners: vec![2], ..ConfState::default() });
    assert_eq!(conf_to(3), voters(&[1, 3]));
    // Not a member now: nothing to add.
    assert_eq!(conf_to(4), voters(&[1, 3]));
}

#[test]
fn snapshot_without_marker_is_temporarily_unavailable() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let unavailable: raft::Result<Snapshot> = Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable));
    assert_eq!(log.snapshot(0, 2), unavailable);
    log.set_marker(SnapshotMarker { index: LogIndex(3), term: 1 });
    // No configuration known at that index.
    assert_eq!(log.snapshot(0, 2), unavailable);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1]), &mut out);
    drive(&mut log, &mut disk, out);
    // Marker above `last_index` has no matching entry in the log yet.
    assert_eq!(log.snapshot(3, 2), unavailable);
    fill(&mut log, &mut disk, 1, 3, 1, 100);
    assert!(log.snapshot(3, 2).is_ok());
    // A follower asked for a newer one than we have.
    assert_eq!(log.snapshot(4, 2), unavailable);
}

#[test]
fn received_snapshot_resets_the_log() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 20, 1, 100);
    let segments = disk.segment_names().len();
    let meta = SnapshotMetadata { index: 50, term: 3, conf_state: Some(voters(&[1, 2, 3])) };
    let snap = Snapshot {
        data: encode_marker(&SnapshotMarker { index: LogIndex(50), term: 3 }),
        metadata: Some(meta),
    };
    let ev = persist(&mut log, &mut disk, 21, Vec::new(), None);
    assert_eq!(persisted(&ev), vec![21]);
    let mut out = Vec::new();
    log.persist(22, Some(snap.clone()), Vec::new(), Some(hard(3, 0, 50)), &mut out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![22]);
    assert_eq!(log.first_index().unwrap(), 51);
    assert_eq!(log.last_index().unwrap(), 50);
    assert_eq!(log.term(50).unwrap(), 3);
    assert_eq!(log.snapshot(50, 2).unwrap(), snap);
    assert!(disk.segment_names().len() < segments, "old segments removed");
    fill(&mut log, &mut disk, 51, 53, 3, 100);
    let log = reopen(&mut disk, 600);
    assert_eq!((log.first_index().unwrap(), log.last_index().unwrap()), (51, 53));
    assert_eq!(log.term(50).unwrap(), 3);
    assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]));
}

#[test]
fn snapshot_with_zero_index_is_ignored() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, Some(Snapshot::default()), Vec::new(), None, &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.first_index().unwrap(), 1);
}

#[test]
fn bootstrap_is_synced() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![1]);
    assert_eq!(disk.syncs, 1, "bootstrap must be durable even in periodic mode");
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]));
}

// ----- compaction -----------------------------------------------------------

#[test]
fn compaction_removes_whole_segments() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 40, 1, 100);
    fill(&mut log, &mut disk, 41, 60, 2, 100);
    let mut out = Vec::new();
    log.set_commit(60, &mut out);
    drive(&mut log, &mut disk, out);
    let before = disk.segment_names().len();
    let mut out = Vec::new();
    log.compact(LogIndex(45), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.first_index().unwrap(), 45);
    assert_eq!(log.term(44).unwrap(), 2);
    assert_eq!(log.term(43), Err(Error::Store(StorageError::Compacted)));
    assert_eq!(log.entries(44, 46, None, GetEntriesContext::empty(false)), store(StorageError::Compacted));
    let after = disk.segment_names().len();
    assert!(after < before, "{before} -> {after}");
    // The first remaining segment still holds index 45.
    let log = reopen(&mut disk, 600);
    assert!(log.first_index().unwrap() <= 45);
    assert_eq!(log.last_index().unwrap(), 60);
    assert_eq!(log.term(45).unwrap(), 2);
    assert_eq!(log.initial_state().unwrap().hard_state.commit, 60);
}

#[test]
fn compaction_is_clamped_to_commit() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 1, 10), Some(hard(1, 0, 4)));
    let mut out = Vec::new();
    log.compact(LogIndex(100), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.first_index().unwrap(), 5);
    // Compacting below first changes nothing.
    let mut out = Vec::new();
    log.compact(LogIndex(2), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.first_index().unwrap(), 5);
}

#[test]
fn compaction_waits_for_reads_on_old_segments() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    let mut out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(3), usize::MAX, &mut out);
    let read = out.into_iter().find(|o| matches!(o, Output::Read { .. })).unwrap();
    let names = disk.segment_names();
    let mut out = Vec::new();
    log.compact(LogIndex(25), &mut out);
    drive(&mut log, &mut disk, out);
    // The segment being read is still there, and so is every later one: a
    // process that dies now finds a log without a gap.
    assert!(names.len() > 3);
    assert_eq!(disk.segment_names(), names);
    for only_copy in [false, true] {
        let mut killed = FakeDisk::default();
        killed.files = disk.files.clone();
        settle(&mut killed);
        let mut log = RaftLog::new(GROUP, &tune(600), true);
        if only_copy {
            log.set_only_copy();
        }
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        let events = drive(&mut log, &mut killed, out);
        assert!(recovered(&events) && log.damage().is_none(), "{events:?} {:?}", log.damage());
        assert_eq!((log.first_index(), log.last_index()), (Ok(25), Ok(30)));
    }
    let input = disk.exec(read).unwrap();
    let mut out = Vec::new();
    let ev = log.on_input(Mono(1), input, &mut out);
    // Compacted meanwhile: the read reports nothing.
    assert!(ev.iter().any(|e| matches!(e, LogEvent::ReadDone { request: 1, entries } if entries.is_empty())), "{ev:?}");
    drive(&mut log, &mut disk, out);
    assert!(!disk.files.contains_key(&names[0]) && disk.segment_names().len() < names.len() - 2);
}

#[test]
fn crash_after_compaction_before_removal_cleans_up() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    let mut out = Vec::new();
    log.set_commit(30, &mut out);
    log.compact(LogIndex(25), &mut out);
    // Run only until the compaction record is synced, then crash.
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        if matches!(o, Output::Remove { .. }) {
            break;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input(Mono(1), input, &mut more);
            queue.extend(more);
        }
    }
    let before = disk.segment_names().len();
    let log = reopen(&mut disk, 600);
    assert_eq!(log.first_index().unwrap(), 25);
    tick_until_idle(log, &mut disk);
    assert!(disk.segment_names().len() < before);
}

/// A process crash keeps a compaction record that was written but
/// not yet synced (it is in the page cache). Recovery reads it and dooms the
/// older segments; they must not be removed before a sync makes that record
/// durable, or a power loss right after would lose both.
#[test]
fn recovery_syncs_before_removing_segments_it_dooms() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    let mut out = Vec::new();
    log.set_commit(30, &mut out);
    log.compact(LogIndex(25), &mut out);
    // Every write runs; the sync never completes. The process then dies.
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        if is_sync(&o) {
            continue;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input(Mono(1), input, &mut more);
            queue.extend(more);
        }
    }
    let before = disk.segment_names();
    assert!(before.len() > 2, "{before:?}");
    // Restart without a power loss: recovery sees the page cache.
    let mut log = RaftLog::new(GROUP, &tune(600), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    let mut trace = Vec::new();
    let mut events = Vec::new();
    while let Some(o) = queue.pop_front() {
        match &o {
            Output::Sync { .. } => trace.push("sync"),
            Output::Remove { .. } => trace.push("remove"),
            _ => {}
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, &mut events);
            queue.extend(more);
        }
    }
    assert!(recovered(&events), "{events:?}");
    assert!(!fatal(&events), "{events:?}");
    assert_eq!(log.first_index().unwrap(), 25);
    assert!(trace.contains(&"remove"), "{trace:?}");
    assert_eq!(trace.first(), Some(&"sync"), "segment removed before the record dooming it was synced: {trace:?}");
    assert!(disk.segment_names().len() < before.len());
    // A power loss now keeps the compaction.
    let log = reopen(&mut disk, 600);
    assert_eq!(log.first_index().unwrap(), 25);
    assert_eq!(log.last_index().unwrap(), 30);
}

/// Found by the crash-point sweep (sim seed 74, raft panicked with
/// "to_commit 105 is out of range [last_index 104]"): a process crash
/// keeps entries written but not yet synced (the page cache). Recovery
/// read them and raft counted them as stored, so the node acknowledged
/// them; a power loss before their next sync then lost entries it had
/// acknowledged. Recovery now reports `Recovered` only once the last
/// segment is synced.
#[test]
fn recovery_makes_what_it_read_durable_before_it_reports() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    // Entries 11..=20 are written and never synced; the process dies.
    let mut out = Vec::new();
    log.persist(11, None, entries(11, 20, 1, 100), None, &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        if is_sync(&o) {
            continue;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input(Mono(1), input, &mut more);
            queue.extend(more);
        }
    }
    // Restart without a power loss: recovery reads them from the page cache.
    let (log, ev) = open(&mut disk, 1 << 20, true);
    assert!(recovered(&ev), "{ev:?}");
    assert_eq!(log.last_index().unwrap(), 20);
    // What it reported is durable: a power loss now keeps it.
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 20, "recovery reported entries a power loss then lost");
}

fn tick_until_idle(mut log: RaftLog, disk: &mut FakeDisk) {
    for _ in 0..4 {
        tick(&mut log, disk);
    }
}

// ----- reads ----------------------------------------------------------------

#[test]
fn ram_tail_is_bounded_and_respects_applied_floor() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    log.ram_budget = 1000;
    fill(&mut log, &mut disk, 1, 50, 1, 100);
    let mut out = Vec::new();
    log.set_commit(50, &mut out);
    drive(&mut log, &mut disk, out);
    // Nothing applied: everything stays in RAM (raft may read it).
    assert_eq!(log.ram.first_index(), Some(1));
    log.set_applied(LogIndex(40));
    assert!(log.ram.first_index().unwrap() > 1);
    assert!(log.ram.first_index().unwrap() <= 41);
    assert!(log.committed_in_ram(LogIndex(1), LogIndex(3), usize::MAX).is_none());
    assert_eq!(log.committed_in_ram(LogIndex(45), LogIndex(48), usize::MAX).unwrap().len(), 3);
    assert_eq!(log.committed_in_ram(LogIndex(45), LogIndex(45), usize::MAX), Some(Vec::new()));
    assert!(log.ram_bytes() > 0);
}

/// Term of entry `i` in the budget tests: changes twice, so term checks
/// cross evicted and held entries.
fn budget_term(i: u64) -> u64 {
    1 + u64::from(i > 80) + u64::from(i > 150)
}

/// Entry `i` of the budget tests: varied sizes, a context, and the term
/// above, so a read-back must match every field.
fn budget_entry(i: u64) -> Entry {
    let len = 60 + usize::try_from(i % 7).unwrap() * 20;
    let mut e = entry(i, budget_term(i), len);
    e.context = vec![(i % 13) as u8; usize::try_from(i % 3).unwrap()];
    e
}

/// Raft's async `entries` path: answer from RAM or cache, or fetch from disk
/// (one `Fetched` notification) and retry.
fn fetch(log: &mut RaftLog, disk: &mut FakeDisk, low: u64, high: u64, max: u64) -> Vec<Entry> {
    match log.entries(low, high, Some(max), GetEntriesContext::empty(true)) {
        Ok(got) => got,
        Err(e) => {
            assert_eq!(Err(e), store(StorageError::LogTemporarilyUnavailable));
            let ev = tick(log, disk);
            assert_eq!(ev.iter().filter(|e| matches!(e, LogEvent::Fetched(_))).count(), 1, "{ev:?}");
            log.entries(low, high, Some(max), GetEntriesContext::empty(true)).unwrap()
        }
    }
}

#[test]
fn ram_budget_comes_from_tune() {
    let t = Tune { log_ram_bytes: 12_345, ..tune(1 << 20) };
    assert_eq!(RaftLog::new(GROUP, &t, true).ram_budget, 12_345);
    assert_eq!(RaftLog::new(GROUP, &tune(1 << 20), true).ram_budget, 8 << 20);
}

/// A member that nobody reads the log from needs little of it in RAM. The
/// rest goes a step at a time, and a new leader may fill it again at once.
#[test]
fn a_short_tail_goes_a_step_at_a_time_and_grows_back_at_once() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let most = (1..=180).map(|i| crate::ram::entry_bytes(&budget_entry(i))).max().unwrap();
    let step = 4 * most;
    let whole = crate::SHORT_TAIL_SHARE * step;
    (log.ram_max, log.ram_budget) = (whole, whole);
    let mut last = 0;
    let mut write = |log: &mut RaftLog, count: u64| {
        for i in last + 1..=last + count {
            persist(log, &mut disk, i, vec![budget_entry(i)], Some(hard(budget_term(i), 1, i)));
            log.set_applied(LogIndex(i));
        }
        last += count;
    };
    // As full as a budget lets it be: one more entry would be too much.
    let full = |log: &RaftLog, budget: usize| log.ram_bytes() <= budget && log.ram_bytes() + most > budget;
    log.short_tail(false);
    write(&mut log, 80);
    assert!(full(&log, whole), "{} of {whole}", log.ram_bytes());
    for left in (1..crate::SHORT_TAIL_SHARE).rev() {
        log.short_tail(true);
        assert!(full(&log, left * step), "one step: {} of {}", log.ram_bytes(), left * step);
    }
    log.short_tail(true);
    write(&mut log, 20);
    assert!(full(&log, step), "the newest entries stay: {} of {step}", log.ram_bytes());
    log.short_tail(false);
    write(&mut log, 80);
    assert!(full(&log, whole), "{} of {whole}", log.ram_bytes());
}

/// Many logs may start at once, and most of them will not lead: each keeps
/// a short tail.
#[test]
fn a_log_starts_with_a_short_tail() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    for i in 1..=80 {
        persist(&mut log, &mut disk, i, vec![budget_entry(i)], Some(hard(budget_term(i), 1, i)));
        log.set_applied(LogIndex(i));
    }
    let whole = log.ram_bytes();
    persist(&mut log, &mut disk, 81, vec![], Some(hard(budget_term(80), 2, 80)));
    let mut log = RaftLog::new(GROUP, &Tune { log_ram_bytes: whole, ..tune(1 << 20) }, true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut disk, out)));
    assert!(log.ram_bytes() > 0 && log.ram_bytes() <= whole / crate::SHORT_TAIL_SHARE, "{} of {whole}", log.ram_bytes());
}

#[test]
fn ram_budget_holds_under_a_slow_follower() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 2000, true);
    let per = crate::ram::entry_bytes(&budget_entry(1));
    log.ram_budget = 20 * per;
    let mut written = Vec::new();
    // The follower's next index: it asks for at most ~4 entries every 4th
    // write, so it falls ever further behind the leader.
    let mut next = 1;
    let reads = disk.reads;
    for i in 1..=200 {
        let e = budget_entry(i);
        written.push(e.clone());
        let ev = persist(&mut log, &mut disk, i, vec![e], Some(hard(budget_term(i), 1, i)));
        assert_eq!(persisted(&ev), vec![i]);
        log.set_applied(LogIndex(i));
        assert!(log.ram_bytes() <= log.ram_budget, "after write {i}: {}", log.ram_bytes());
        // The newest entries stay in RAM: replication of the head never
        // needs the disk.
        let newest = written[usize::try_from(i - 1).unwrap()].clone();
        assert_eq!(log.committed_in_ram(LogIndex(i), LogIndex(i + 1), usize::MAX), Some(vec![newest]));
        if i % 4 == 0 {
            let got = fetch(&mut log, &mut disk, next, i + 1, 250);
            assert!(!got.is_empty());
            let from = usize::try_from(next - 1).unwrap();
            assert_eq!(got, written[from..from + got.len()], "follower read from {next}");
            next += u64::try_from(got.len()).unwrap();
            assert!(log.ram_bytes() <= log.ram_budget, "after fetch at {i}: {}", log.ram_bytes());
        }
    }
    // The follower is far behind the RAM tail: its reads came from disk.
    assert!(log.ram.first_index().unwrap() > next, "{next}");
    assert!(disk.reads > reads);
    // Term checks answer the same for evicted and held entries.
    for i in 1..=200 {
        assert_eq!(log.term(i).unwrap(), budget_term(i), "term of {i}");
    }
    assert_eq!(log.term(201), Err(Error::Store(StorageError::Unavailable)));
}

#[test]
fn evicted_entries_read_back_identically() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 2000, true);
    let written: Vec<Entry> = (1..=200).map(budget_entry).collect();
    for e in &written {
        let ev = persist(&mut log, &mut disk, e.index, vec![e.clone()], Some(hard(e.term, 1, e.index)));
        assert_eq!(persisted(&ev), vec![e.index]);
    }
    evict_all(&mut log, &mut disk, 200);
    assert_eq!(log.ram.first_index(), None);
    // Raft's async path, in follower-sized pieces across segments.
    let mut got = Vec::new();
    while got.len() < written.len() {
        let low = u64::try_from(got.len()).unwrap() + 1;
        got.extend(fetch(&mut log, &mut disk, low, 201, 1000));
    }
    assert_eq!(got, written);
    // The node's committed read path.
    let mut out = Vec::new();
    log.read_committed(3, LogIndex(1), LogIndex(201), usize::MAX, &mut out);
    let ev = drive(&mut log, &mut disk, out);
    let read = ev.iter().find_map(|e| match e {
        LogEvent::ReadDone { request: 3, entries } => Some(entries.clone()),
        _ => None,
    });
    assert_eq!(read, Some(written));
    // With a zero budget only the newest fetch run is held (raft's retry
    // needs it); the tail stays empty.
    assert_eq!(log.ram.bytes(), 0);
    assert_eq!(log.ram_bytes(), log.fetched.bytes());
}

#[test]
fn budget_keeps_unapplied_entries_and_overwrite_order() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 2000, true);
    persist(&mut log, &mut disk, 1, entries(1, 30, 1, 50), Some(hard(1, 1, 25)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(20));
    tick(&mut log, &mut disk);
    // Committed but unapplied (21..=25) and uncommitted (26..=30) entries
    // stay in RAM past the budget: raft reads them synchronously.
    assert_eq!(log.ram.first_index(), Some(21));
    assert_eq!(log.entries(21, 31, None, GetEntriesContext::empty(false)).unwrap(), entries(21, 30, 1, 50));
    assert_eq!(log.entries(20, 21, None, GetEntriesContext::empty(false)), store(StorageError::LogTemporarilyUnavailable));
    // A new leader's entries replace the uncommitted tail, in order.
    persist(&mut log, &mut disk, 2, entries(27, 28, 2, 51), Some(hard(2, 2, 25)));
    assert_eq!(log.last_index().unwrap(), 28);
    let mut want = entries(21, 26, 1, 50);
    want.extend(entries(27, 28, 2, 51));
    assert_eq!(log.entries(21, 29, None, GetEntriesContext::empty(false)).unwrap(), want);
    assert_eq!((log.term(26).unwrap(), log.term(27).unwrap()), (1, 2));
    // A gap is still refused.
    let ev = persist(&mut log, &mut disk, 3, entries(31, 31, 2, 1), None);
    assert!(fatal(&ev), "{ev:?}");
}

#[test]
fn committed_in_ram_stops_at_commit() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 1, 10), Some(hard(1, 0, 5)));
    let got = log.committed_in_ram(LogIndex(1), LogIndex(100), usize::MAX).unwrap();
    assert_eq!(got.len(), 5);
    assert_eq!(log.committed_in_ram(LogIndex(1), LogIndex(10), 1).unwrap().len(), 1);
}

#[test]
fn async_fetch_from_disk() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    assert_eq!(log.entries(3, 9, None, GetEntriesContext::empty(false)), store(StorageError::LogTemporarilyUnavailable));
    // A sync-only context does not start a fetch.
    assert!(tick(&mut log, &mut disk).is_empty());
    assert_eq!(log.entries(3, 9, None, GetEntriesContext::empty(true)), store(StorageError::LogTemporarilyUnavailable));
    // Same start: one disk fetch, two notifications.
    assert_eq!(log.entries(3, 9, None, GetEntriesContext::empty(true)), store(StorageError::LogTemporarilyUnavailable));
    let reads = disk.reads;
    let ev = tick(&mut log, &mut disk);
    let fetched = ev.iter().filter(|e| matches!(e, LogEvent::Fetched(c) if c.can_async())).count();
    assert_eq!(fetched, 2, "{ev:?}");
    assert!(disk.reads > reads);
    let got = log.entries(3, 9, None, GetEntriesContext::empty(false)).unwrap();
    assert_eq!(got, entries(3, 8, 1, 100));
    // Size limit applies to cached entries too (at least one entry).
    assert_eq!(log.entries(3, 9, Some(1), GetEntriesContext::empty(false)).unwrap().len(), 1);
}

#[test]
fn fetch_of_compacted_range_still_notifies() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    assert!(log.entries(2, 4, None, GetEntriesContext::empty(true)).is_err());
    let mut out = Vec::new();
    log.compact(LogIndex(20), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(ev.iter().any(|e| matches!(e, LogEvent::Fetched(_))), "{ev:?}");
    assert_eq!(log.entries(2, 4, None, GetEntriesContext::empty(true)), store(StorageError::Compacted));
}

/// Log 1..=10 (term 1, commit 5) with 1..=5 evicted, and a follower's
/// async fetch of 2..=10 whose disk read is issued but not completed: the
/// read covers the region that also holds the uncommitted 6..=10.
fn fetch_in_flight(disk: &mut FakeDisk) -> (RaftLog, Output) {
    let (mut log, _) = open(disk, 1 << 20, true);
    persist(&mut log, disk, 1, entries(1, 10, 1, 50), Some(hard(1, 1, 5)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(5));
    tick(&mut log, disk);
    assert_eq!(log.ram.first_index(), Some(6));
    assert_eq!(log.entries(2, 11, None, GetEntriesContext::empty(true)), store(StorageError::LogTemporarilyUnavailable));
    let mut out = Vec::new();
    log.tick(Mono(1), &mut out);
    let mut reads: Vec<Output> = out.into_iter().filter(|o| matches!(o, Output::Read { .. })).collect();
    assert_eq!(reads.len(), 1, "{reads:?}");
    let read = reads.pop().unwrap();
    (log, read)
}

/// A disk read started before a divergent tail overwrite completes
/// after it. Its entries must not refill the fetch cache: raft would send
/// the replaced entries to followers.
#[test]
fn fetch_read_before_a_tail_overwrite_is_not_cached() {
    let mut disk = FakeDisk::default();
    let (mut log, read) = fetch_in_flight(&mut disk);
    // A new leader replaces 8..=10.
    let ev = persist(&mut log, &mut disk, 2, entries(8, 9, 2, 50), Some(hard(2, 2, 5)));
    assert_eq!(persisted(&ev), vec![2]);
    let input = disk.exec(read).unwrap();
    let mut out = Vec::new();
    let ev = log.on_input(Mono(1), input, &mut out);
    // Raft is still told, so it asks again.
    assert_eq!(ev.iter().filter(|e| matches!(e, LogEvent::Fetched(_))).count(), 1, "{ev:?}");
    drive(&mut log, &mut disk, out);
    match log.entries(2, 10, None, GetEntriesContext::empty(false)) {
        Ok(got) => {
            for e in &got {
                assert_eq!(e.term, log.term(e.index).unwrap(), "replaced entry {} served: {got:?}", e.index);
            }
        }
        Err(e) => assert_eq!(Err(e), store(StorageError::LogTemporarilyUnavailable)),
    }
    // The retry reads the current log.
    let mut want = entries(2, 7, 1, 50);
    want.extend(entries(8, 9, 2, 50));
    assert_eq!(fetch(&mut log, &mut disk, 2, 10, u64::MAX), want);
}

/// Snapshot case: a received snapshot replaces the whole log, so a
/// fetch read started before it is not cached either.
#[test]
fn fetch_read_before_a_snapshot_is_not_cached() {
    let mut disk = FakeDisk::default();
    let (mut log, read) = fetch_in_flight(&mut disk);
    let meta = SnapshotMetadata { index: 1, term: 1, conf_state: Some(voters(&[1, 2, 3])) };
    let snap = Snapshot { data: encode_marker(&SnapshotMarker { index: LogIndex(1), term: 1 }), metadata: Some(meta) };
    let mut out = Vec::new();
    log.persist(2, Some(snap), Vec::new(), None, &mut out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![2]);
    assert_eq!(log.first_index().unwrap(), 2);
    let input = disk.exec(read).unwrap();
    let mut out = Vec::new();
    let ev = log.on_input(Mono(1), input, &mut out);
    assert!(ev.iter().any(|e| matches!(e, LogEvent::Fetched(_))), "{ev:?}");
    assert_eq!(log.fetched.bytes(), 0);
    assert!(!fatal(&drive(&mut log, &mut disk, out)));
}

/// A fetch that completes with no overwrite in between is still cached.
#[test]
fn fetch_read_without_a_truncation_is_cached() {
    let mut disk = FakeDisk::default();
    let (mut log, read) = fetch_in_flight(&mut disk);
    let input = disk.exec(read).unwrap();
    let mut out = Vec::new();
    log.on_input(Mono(1), input, &mut out);
    assert!(log.fetched.bytes() > 0);
    assert_eq!(log.entries(2, 11, None, GetEntriesContext::empty(false)).unwrap(), entries(2, 10, 1, 50));
}

#[test]
fn disk_read_failure_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    disk.fail_reads = true;
    let mut out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(5), usize::MAX, &mut out);
    assert!(fatal(&drive(&mut log, &mut disk, out)));
}

#[test]
fn short_disk_read_is_fatal() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    let mut out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(5), usize::MAX, &mut out);
    let Some(Output::Read { token, .. }) = out.into_iter().find(|o| matches!(o, Output::Read { .. })) else {
        panic!("no read")
    };
    let ev = log.on_input(Mono(1), Input::Read { token, result: Ok(vec![1, 2]) }, &mut Vec::new());
    assert!(fatal(&ev));
}

#[test]
fn read_committed_respects_budget_and_commit() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 20);
    let read = |log: &mut RaftLog, disk: &mut FakeDisk, from, to, max| {
        let mut out = Vec::new();
        log.read_committed(9, LogIndex(from), LogIndex(to), max, &mut out);
        drive(log, disk, out)
            .into_iter()
            .find_map(|e| if let LogEvent::ReadDone { entries, .. } = e { Some(entries) } else { None })
            .unwrap()
    };
    // Mixed: disk then RAM, clamped to commit.
    assert_eq!(read(&mut log, &mut disk, 1, 100, usize::MAX), entries(1, 20, 1, 100));
    assert_eq!(read(&mut log, &mut disk, 1, 100, 1).len(), 1);
    assert_eq!(read(&mut log, &mut disk, 25, 30, usize::MAX), Vec::new());
    let mut out = Vec::new();
    log.compact(LogIndex(10), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(read(&mut log, &mut disk, 5, 15, usize::MAX), Vec::new());
}

#[test]
fn many_reads_are_bounded() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    evict_all(&mut log, &mut disk, 30);
    let mut out = Vec::new();
    for r in 0..20 {
        log.read_committed(r, LogIndex(1), LogIndex(3), usize::MAX, &mut out);
    }
    let reads = out.iter().filter(|o| matches!(o, Output::Read { .. })).count();
    assert_eq!(reads, crate::reads::MAX_READS);
    let ev = drive(&mut log, &mut disk, out);
    assert_eq!(ev.iter().filter(|e| matches!(e, LogEvent::ReadDone { .. })).count(), 20);
}

/// A disk read of an older region in the open segment clamps its end to
/// `seg.written`: a new index point buffered past `seg.written` (e.g. after
/// an unnumbered `Record::Applied`) must not make the read pass EOF.
#[test]
fn disk_read_clamps_next_point_to_written_end() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4 << 20, true);
    // One chunk >= INDEX_STRIDE (1 MiB) in segment 1 so Point 0 is the only
    // point and the next append adds Point 1.
    let ev = persist(&mut log, &mut disk, 1, entries(1, 16, 1, 64 << 10), Some(hard(1, 0, 16)));
    assert_eq!(persisted(&ev), vec![1]);
    assert_eq!(log.state.points.len(), 1);
    // Buffer Record::Applied(15) (unwritten) and evict 1..=15 from RAM.
    log.ram_budget = 0;
    log.set_applied(LogIndex(15));
    // Persist entry 17: Point 1 lands past seg.written while its Write is
    // still in flight.
    let mut write_out = Vec::new();
    log.persist(2, None, vec![entry(17, 1, 64)], None, &mut write_out);
    assert_eq!(log.state.points.len(), 2);
    assert!(log.state.points[1].offset > log.segments[0].written);
    // Start and complete a disk read of entry 1 before the Write completes.
    let mut read_out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(2), usize::MAX, &mut read_out);
    let read_ev = drive(&mut log, &mut disk, read_out);
    assert!(!fatal(&read_ev), "short read past seg.written: {read_ev:?}");
    let got = read_ev.iter().find_map(|e| match e {
        LogEvent::ReadDone { request: 1, entries } => Some(entries.clone()),
        _ => None,
    });
    assert_eq!(got, Some(vec![entry(1, 1, 64 << 10)]));
    assert_eq!(persisted(&drive(&mut log, &mut disk, write_out)), vec![2]);
}

/// An in-flight or waiting `read_committed` whose range is taken back by
/// `lower_floors` (or replaced by a divergent tail overwrite) returns empty
/// rather than rolled-back or mixed-term entries; an uncommitted overwrite
/// above its range leaves it intact.
#[test]
fn read_committed_drops_entries_when_lower_floors_or_overwrite_runs_mid_read() {
    let read_done = |ev: &[LogEvent], req| {
        ev.iter()
            .find_map(|e| match e {
                LogEvent::ReadDone { request, entries } if *request == req => Some(entries.clone()),
                _ => None,
            })
            .expect("ReadDone")
    };

    // In-flight disk read across a lower_floors + divergent overwrite.
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 15, 2, 100), Some(hard(2, 1, 15)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(10));
    let mut read_out = Vec::new();
    log.read_committed(1, LogIndex(1), LogIndex(16), usize::MAX, &mut read_out);
    let mut out = Vec::new();
    log.lower_floors(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 2, entries(6, 15, 3, 100), Some(hard(3, 2, 15)));
    let ev = drive(&mut log, &mut disk, read_out);
    assert!(read_done(&ev, 1).is_empty(), "returned rolled-back or mixed entries: {ev:?}");

    // In-flight disk read across lower_floors alone (no overwrite yet).
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 2, 100), Some(hard(2, 1, 10)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(5));
    let mut read_out = Vec::new();
    log.read_committed(2, LogIndex(1), LogIndex(11), usize::MAX, &mut read_out);
    let mut out = Vec::new();
    log.lower_floors(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    let ev = drive(&mut log, &mut disk, read_out);
    assert!(read_done(&ev, 2).is_empty(), "returned un-committed entries: {ev:?}");

    // Waiting read_committed (queued behind MAX_READS) across lower_floors.
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 2, 100), Some(hard(2, 1, 10)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(5));
    let mut fill_out = Vec::new();
    for r in 10..10 + crate::reads::MAX_READS as u64 {
        log.read_committed(r, LogIndex(1), LogIndex(3), usize::MAX, &mut fill_out);
    }
    log.read_committed(99, LogIndex(1), LogIndex(11), usize::MAX, &mut fill_out);
    let mut out = Vec::new();
    log.lower_floors(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    let ev = drive(&mut log, &mut disk, fill_out);
    assert!(read_done(&ev, 99).is_empty(), "waiting read returned un-committed entries: {ev:?}");

    // Uncommitted tail overwrite above the read's range does not cancel it.
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 4 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 12, 2, 100), Some(hard(2, 1, 10)));
    log.ram_budget = 0;
    log.set_applied(LogIndex(5));
    let mut read_out = Vec::new();
    log.read_committed(3, LogIndex(1), LogIndex(6), usize::MAX, &mut read_out);
    persist(&mut log, &mut disk, 2, entries(11, 12, 3, 100), Some(hard(3, 2, 10)));
    let ev = drive(&mut log, &mut disk, read_out);
    assert_eq!(read_done(&ev, 3), entries(1, 5, 2, 100));
}

#[test]
fn storage_term_and_entries_errors() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 10, 1, 10), Some(hard(1, 0, 10)));
    let mut out = Vec::new();
    log.compact(LogIndex(5), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.term(4).unwrap(), 1);
    assert_eq!(log.term(3), Err(Error::Store(StorageError::Compacted)));
    assert_eq!(log.term(11), Err(Error::Store(StorageError::Unavailable)));
    assert_eq!(log.entries(4, 6, None, GetEntriesContext::empty(false)), store(StorageError::Compacted));
    assert_eq!(log.entries(5, 12, None, GetEntriesContext::empty(false)), store(StorageError::Unavailable));
    assert_eq!(log.entries(6, 6, None, GetEntriesContext::empty(false)), Ok(Vec::new()));
    assert_eq!(log.entries(5, 11, None, GetEntriesContext::empty(false)).unwrap(), entries(5, 10, 1, 10));
}

#[test]
fn marker_round_trip_and_errors() {
    let m = SnapshotMarker { index: LogIndex(9), term: 4 };
    assert_eq!(decode_marker(&encode_marker(&m)).unwrap(), m);
    let mut bad = encode_marker(&m);
    bad[0] ^= 1;
    assert!(decode_marker(&bad).is_err());
    let mut long = encode_marker(&m);
    long.push(0);
    assert!(decode_marker(&long).is_err());
    assert!(decode_marker(&[]).is_err());
}


/// `set_commit`, `set_applied` and `owe_trim`
/// promise durability only with the next `Persisted` (see their docs): a
/// crash before it may lose them, and the log stays consistent.
#[test]
fn unnumbered_records_may_be_lost_before_next_persist() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 5, 1, 10), Some(hard(1, 0, 2)));
    let mut out = Vec::new();
    log.set_commit(5, &mut out);
    drive(&mut log, &mut disk, out);
    log.owe_trim(LogIndex(4), SnapshotMarker { index: LogIndex(4), term: 1 });
    log.set_applied(LogIndex(4));
    tick(&mut log, &mut disk);
    // Recovery still succeeds, with either the old or the new value of each.
    let log = reopen(&mut disk, 1 << 20);
    assert!([2, 5].contains(&log.initial_state().unwrap().hard_state.commit));
    assert!([LogIndex(0), LogIndex(4)].contains(&log.applied()));
    assert!(log.applied() == LogIndex(0) || log.owed_trim() == Some(LogIndex(4)), "written before the floor");
    assert_eq!(log.last_index().unwrap(), 5);
}

/// Sim seed 721706176: a configuration is synced as soon as it is set, with
/// the commit index before it, in both sync modes and without a write after it.
/// Voters that all lose power then know who may vote; the leader that knew
/// what was committed may be the one that never comes back.
#[test]
fn a_configuration_is_synced_at_once_with_the_commit_before_it() {
    for sync_on_commit in [true, false] {
        let mut disk = FakeDisk::default();
        let (mut log, _) = open(&mut disk, 1 << 20, sync_on_commit);
        let mut out = Vec::new();
        log.bootstrap(1, voters(&[1, 2]), &mut out);
        drive(&mut log, &mut disk, out);
        persist(&mut log, &mut disk, 2, entries(1, 5, 1, 10), Some(hard(1, 1, 2)));
        sync_now(&mut disk);
        let mut out = Vec::new();
        log.set_commit(5, &mut out);
        log.set_conf_state(LogIndex(5), voters(&[1, 2, 3]), &mut out);
        assert!(out.iter().any(is_write), "{out:?}");
        drive(&mut log, &mut disk, out);
        let log = reopen(&mut disk, 1 << 20);
        assert_eq!(log.initial_state().unwrap().conf_state, voters(&[1, 2, 3]), "sync_on_commit={sync_on_commit}");
        assert_eq!(log.initial_state().unwrap().hard_state.commit, 5);
    }
}

/// The commit index and applied floor cost no write of their own;
/// they ride with the next persist and are durable with it.
#[test]
fn commit_and_applied_ride_with_the_next_persist() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 5, 1, 10), Some(hard(1, 1, 2)));
    let writes = disk.writes;
    let mut out = Vec::new();
    log.set_commit(5, &mut out);
    log.set_applied(LogIndex(4));
    log.tick(Mono(1), &mut out);
    assert!(!out.iter().any(is_write), "{out:?}");
    drive(&mut log, &mut disk, out);
    assert_eq!(disk.writes, writes);
    assert_eq!(persisted(&persist(&mut log, &mut disk, 2, entries(6, 6, 1, 10), None)), vec![2]);
    assert_eq!(disk.writes, writes + 1, "one write carries them all");
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().hard_state.commit, 5);
    assert_eq!(log.applied(), LogIndex(4));
}

/// On an idle log they are written once they are
/// `UNNUMBERED_HOLD_MS` old, so a process crash (page cache kept) keeps them.
#[test]
fn idle_unnumbered_records_are_written_after_the_hold() {
    use crate::writer::UNNUMBERED_HOLD_MS;
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 5, 1, 10), Some(hard(1, 1, 2)));
    let mut out = Vec::new();
    log.set_commit(5, &mut out);
    log.set_applied(LogIndex(5));
    log.tick(Mono(1).plus_ms(UNNUMBERED_HOLD_MS - 1), &mut out);
    assert!(!out.iter().any(is_write), "{out:?}");
    log.tick(Mono(1).plus_ms(UNNUMBERED_HOLD_MS), &mut out);
    assert_eq!(out.iter().filter(|o| is_write(o)).count(), 1, "{out:?}");
    assert!(!out.iter().any(is_sync), "nothing asked for a sync: {out:?}");
    drive(&mut log, &mut disk, out);
    // Process crash: a new log on the same files.
    let (log, ev) = open(&mut disk, 1 << 20, true);
    assert!(recovered(&ev));
    assert_eq!(log.initial_state().unwrap().hard_state.commit, 5);
    assert_eq!(log.applied(), LogIndex(5));
}

/// A big pile of such records is written without waiting.
#[test]
fn unnumbered_records_are_written_once_the_buffer_is_big() {
    use crate::writer::UNNUMBERED_HOLD_BYTES;
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 500, 1, 1), Some(hard(1, 1, 0)));
    let mut out = Vec::new();
    let mut calls = 0;
    while !out.iter().any(is_write) {
        calls += 1;
        assert!(calls <= 500, "never written");
        log.set_commit(calls, &mut out);
    }
    assert!(log.buffer.is_empty());
    let written: usize = out.iter().map(|o| if let Output::Write { data, .. } = o { data.len() } else { 0 }).sum();
    assert!(written >= UNNUMBERED_HOLD_BYTES, "{written}");
    assert!(!fatal(&drive(&mut log, &mut disk, out)));
}

fn is_sync(o: &Output) -> bool {
    matches!(o, Output::Sync { .. })
}

fn is_write(o: &Output) -> bool {
    matches!(o, Output::Write { .. })
}

/// In periodic mode a term or vote change is synced
/// before its `Persisted` (a node must never forget a vote it gave, nor
/// fall back to an older term); entries and commit-only changes still wait
/// for the periodic sync, so a power loss may take them.
#[test]
fn periodic_mode_syncs_a_term_or_vote_before_reporting_it() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
    let synced = disk.syncs;
    // Commit only: not synced, lost to a power loss.
    persist(&mut log, &mut disk, 2, entries(3, 3, 1, 10), Some(hard(1, 2, 2)));
    assert_eq!(disk.syncs, synced, "a commit-only change waits for the periodic sync");
    // A vote in a new term: synced before it is reported.
    assert_eq!(persisted(&persist(&mut log, &mut disk, 3, Vec::new(), Some(hard(2, 3, 2)))), vec![3]);
    assert!(disk.syncs > synced);
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().hard_state, hard(2, 3, 2));
    assert_eq!(log.last_index().unwrap(), 3, "the vote's sync covered the writes before it");
    // A term change without a vote is synced too.
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    persist(&mut log, &mut disk, 4, entries(4, 4, 2, 10), None);
    persist(&mut log, &mut disk, 5, Vec::new(), Some(hard(3, 0, 2)));
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().hard_state, hard(3, 0, 2));
}

#[test]
fn periodic_mode_recovery_syncs_what_a_crashed_process_left_unsynced() {
    // The page cache keeps what a killed process wrote; nothing syncs it
    // until the new process writes again. A power loss then took writes
    // acked long before (not only the last `periodic_sync_ms`).
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
    assert_eq!(persisted(&persist(&mut log, &mut disk, 2, entries(3, 5, 1, 10), None)), vec![2]);
    drop(log);
    let (_log, events) = open(&mut disk, 1 << 20, false);
    assert!(recovered(&events));
    disk.crash();
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.last_index().unwrap(), 5);
}

/// Open the log in periodic mode in machine boot `boot` (without losing
/// anything first: a process restart, unless the caller crashed the disk).
fn open_in_boot(disk: &mut FakeDisk, boot: u64) -> RaftLog {
    open_synced(disk, boot, false)
}

/// `open_in_boot`, in either mode.
fn open_synced(disk: &mut FakeDisk, boot: u64, sync_on_commit: bool) -> RaftLog {
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), sync_on_commit);
    log.set_boot(boot);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let ev = drive(&mut log, disk, out);
    assert!(recovered(&ev), "{ev:?}");
    log
}

fn whole(log: &mut RaftLog, disk: &mut FakeDisk) {
    let mut out = Vec::new();
    log.boot_whole(&mut out);
    drive(log, disk, out);
}

#[test]
fn a_new_boot_stays_rebooted_until_the_log_is_whole() {
    let mut disk = FakeDisk::default();
    let mut log = open_in_boot(&mut disk, 7);
    assert!(log.may_lack_writes(), "a log that never recorded a boot");
    whole(&mut log, &mut disk);
    assert!(!log.may_lack_writes());
    persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
    // A process restart in the same boot: nothing was lost.
    assert!(!open_in_boot(&mut disk, 7).may_lack_writes(), "the segment header holds the boot");
    // The machine restarts: rebooted, and still so after a process crash
    // before the node said the log is whole.
    disk.crash();
    let log = open_in_boot(&mut disk, 8);
    assert!(log.may_lack_writes());
    drop(log);
    let mut log = open_in_boot(&mut disk, 8);
    assert!(log.may_lack_writes(), "a process crash must not clear the guard");
    // Whole again: the record needs no sync; it is written with the next
    // records (until then a process crash only makes the guard wait again),
    // and a process restart keeps it.
    let synced = disk.syncs;
    whole(&mut log, &mut disk);
    assert!(!log.may_lack_writes());
    whole(&mut log, &mut disk);
    persist(&mut log, &mut disk, 2, entries(3, 3, 1, 10), None);
    assert_eq!(disk.syncs, synced, "no sync for the boot record");
    drop(log);
    assert!(!open_in_boot(&mut disk, 8).may_lack_writes());
    // Unsynced, a power loss may take it; the next boot differs anyway.
    disk.crash();
    assert!(open_in_boot(&mut disk, 9).may_lack_writes());
}

/// Whether a power loss may have taken writes the log reported is a matter
/// of how it was synced then, not of how it is opened now. It is on record
/// before the first write that is not synced.
#[test]
fn a_log_says_whether_a_power_loss_could_take_reported_writes() {
    for (before, after) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut disk = FakeDisk::default();
        let mut log = open_synced(&mut disk, 7, before);
        whole(&mut log, &mut disk);
        persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
        assert_eq!(open_synced(&mut disk, 8, after).may_lack_writes(), !before, "{before} then {after}");
        // Opened in the other mode in the same boot: nothing is lost.
        let mut log = open_synced(&mut disk, 7, after);
        assert!(!log.may_lack_writes());
        whole(&mut log, &mut disk);
        persist(&mut log, &mut disk, 2, entries(3, 3, 1, 10), None);
        disk.crash();
        let log = open_synced(&mut disk, 8, before);
        assert_eq!(log.may_lack_writes(), !after, "{before} then {after}, a write and a power loss");
        assert_eq!(log.last_index().unwrap(), if after { 3 } else { 2 });
        // Nor does another process say otherwise before it is whole.
        assert_eq!(open_synced(&mut disk, 8, true).may_lack_writes(), !after);
    }
}

#[test]
fn a_member_that_joined_empty_is_joining_until_it_caught_up() {
    for made_before in [false, true] {
        let mut disk = FakeDisk::default();
        let mut log = open_in_boot(&mut disk, 7);
        assert!(!log.is_joining());
        if made_before {
            // The join ended half done before: a segment without a record.
            whole(&mut log, &mut disk);
            persist(&mut log, &mut disk, 1, Vec::new(), Some(hard(0, 0, 0)));
        }
        let mut out = Vec::new();
        log.bootstrap(1, ConfState::default(), &mut out);
        drive(&mut log, &mut disk, out);
        assert!(log.is_joining() && log.may_lack_writes());
        // Durable with the join; restarts and new boots keep it.
        disk.crash();
        assert!(open_in_boot(&mut disk, 7).is_joining());
        let mut log = open_in_boot(&mut disk, 8);
        assert!(log.is_joining() && !log.is_blank());
        persist(&mut log, &mut disk, 2, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
        assert!(log.is_joining());
        // Caught up: over for good, whatever happens next.
        whole(&mut log, &mut disk);
        assert!(!log.is_joining() && !log.may_lack_writes());
        disk.crash();
        let log = open_in_boot(&mut disk, 9);
        assert!(!log.is_joining() && log.may_lack_writes(), "made before: {made_before}");
    }
}

#[test]
fn a_closed_log_has_no_open_file_and_does_nothing_more() {
    let mut disk = FakeDisk::default();
    let mut log = open_in_boot(&mut disk, 7);
    persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), Some(hard(1, 2, 0)));
    let mut out = Vec::new();
    log.persist(2, None, entries(3, 3, 1, 10), None, &mut out);
    let writes = out.len();
    assert!(writes > 0 && !log.close(&mut out) && out.len() == writes, "a write is under way: {out:?}");
    drive(&mut log, &mut disk, out);
    let mut out = Vec::new();
    assert!(log.close(&mut out));
    assert!(matches!(out[..], [Output::CloseFile { .. }]), "{out:?}");
    log.persist(3, None, entries(4, 4, 1, 10), None, &mut out);
    log.tick(Mono(u64::MAX / 2), &mut out);
    assert!(log.close(&mut out) && out.len() == 1, "{out:?}");
}

#[test]
fn a_boot_recorded_before_the_first_segment_is_in_its_header() {
    let mut disk = FakeDisk::default();
    let mut log = open_in_boot(&mut disk, 3);
    whole(&mut log, &mut disk);
    persist(&mut log, &mut disk, 1, entries(1, 1, 1, 10), Some(hard(1, 0, 0)));
    drop(log);
    assert!(!open_in_boot(&mut disk, 3).may_lack_writes());
}

/// Safe mode: a persist made while a sync step runs is written beside it
///, and its `Persisted` still follows a sync issued after that write
/// completed: one more sync, never the one that was running.
#[test]
fn sync_on_commit_reports_after_the_covering_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 1, 1, 10), None);
    let sync = hold_sync_of(&mut log, &mut disk, 2);
    let mut out = Vec::new();
    log.persist(3, None, entries(3, 3, 1, 10), None, &mut out);
    assert_eq!(out.iter().filter(|o| is_write(o)).count(), 1, "safe mode writes beside the running sync: {out:?}");
    assert!(!out.iter().any(is_sync), "{out:?}");
    let syncs = disk.syncs;
    let mut queue = vec![sync];
    queue.extend(out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, queue)), vec![2, 3]);
    assert_eq!(disk.syncs, syncs + 2, "batch 3 got its own sync");
}

/// Persist entry `n` as batch `n` on an idle log, run its write and return
/// its sync, issued but not executed.
fn hold_sync_of(log: &mut RaftLog, disk: &mut FakeDisk, n: u64) -> Output {
    let mut out = Vec::new();
    log.persist(n, None, entries(n, n, 1, 10), None, &mut out);
    let write = out.into_iter().find(is_write).expect("write");
    let mut out = Vec::new();
    let ev = log.on_input(Mono(1), disk.exec(write).unwrap(), &mut out);
    assert!(persisted(&ev).is_empty(), "reported before its sync");
    out.into_iter().find(is_sync).expect("sync")
}

/// A slow disk may have one write beside the running sync. Even a full
/// batch arriving after that write completes must wait for its turn.
#[test]
fn queued_sync_precedes_additional_writes() {
    for size in [10, 1_024, 65_536] {
        let mut disk = FakeDisk::default();
        let (mut log, _) = open(&mut disk, 1 << 20, true);
        persist(&mut log, &mut disk, 1, entries(1, 1, 1, 10), None);
        let sync = hold_sync_of(&mut log, &mut disk, 2);
        let mut out = Vec::new();
        log.persist(3, None, entries(3, 3, 1, size), None, &mut out);
        let written = disk.exec(out.pop().unwrap()).unwrap();
        assert!(persisted(&log.on_input(Mono(1), written, &mut out)).is_empty());
        log.persist(4, None, entries(4, 4, 1, size), None, &mut out);
        assert!(out.is_empty(), "another write started before the queued sync");
        let now = Mono(1).plus_ms(50);
        log.tick(now, &mut out);
        assert!(out.is_empty());
        assert_eq!(persisted(&drive_at(&mut log, &mut disk, vec![sync], now)), vec![2, 3, 4]);
        assert_eq!(reopen(&mut disk.crashed_copy(), 1 << 20).last_index().unwrap(), 4);
    }
}

/// While a sync runs, the next batch is written beside it. If that
/// sync completes on disk before the write does (so it cannot cover it), the
/// batch is not reported, nothing else starts until the write completes,
/// and a power loss loses only unreported data.
#[test]
fn next_write_runs_beside_the_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 1, 1, 10), None);
    let sync2 = hold_sync_of(&mut log, &mut disk, 2);
    let mut out = Vec::new();
    log.persist(3, None, entries(3, 3, 1, 10), None, &mut out);
    assert_eq!(out.iter().filter(|o| is_write(o)).count(), 1, "{out:?}");
    let write3 = out.into_iter().find(is_write).unwrap();
    // Only one write runs beside a sync: batch 4 waits in the buffer.
    let mut out = Vec::new();
    log.persist(4, None, entries(4, 4, 1, 10), None, &mut out);
    assert!(!out.iter().any(|o| is_write(o) || is_sync(o)), "{out:?}");
    // The sync completes on disk first, then the write.
    let synced2 = disk.exec(sync2).unwrap();
    let written3 = disk.exec(write3).unwrap();
    let mut out = Vec::new();
    let ev = log.on_input(Mono(1), synced2, &mut out);
    assert_eq!(persisted(&ev), vec![2]);
    assert!(!out.iter().any(|o| is_write(o) || is_sync(o)), "batch 3's sync waits for its write: {out:?}");
    // A power loss now loses batch 3, which was never reported.
    let mut lost = disk.crashed_copy();
    let (after, ev) = open(&mut lost, 1 << 20, true);
    assert!(recovered(&ev), "{ev:?}");
    assert_eq!(after.last_index().unwrap(), 2);
    // The write completes: its own sync starts (and batch 4 is written
    // beside that one).
    let mut more = Vec::new();
    let ev = log.on_input(Mono(1), written3, &mut more);
    assert!(persisted(&ev).is_empty(), "{ev:?}");
    assert!(more.iter().any(is_sync), "{more:?}");
    out.extend(more);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![3, 4]);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 4);
}

/// A torn-tail repair must be durable before anything is appended
/// after the cut. Recovery reports `Recovered` only after the repair's
/// sync, so nothing can be written beside it.
#[test]
fn no_write_beside_a_torn_tail_repair_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 3, 1, 30);
    let name = last_file(&disk);
    mutate(&mut disk, &name, |b| cut_short(b, 100));
    disk.crash();
    let (mut log, ev, held) = open_holding(&mut disk, 1 << 20, is_sync);
    assert!(!recovered(&ev), "reported before the repair's sync: {ev:?}");
    assert_eq!(held.len(), 1, "the repair's sync: {held:?}");
    assert!(recovered(&drive(&mut log, &mut disk, held)));
    let mut out = Vec::new();
    log.persist(4, None, entries(4, 4, 1, 30), None, &mut out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, out)), vec![4]);
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 4);
}

/// A batch that orders other work (here a received snapshot, which
/// makes older data obsolete) keeps the serial queue.
#[test]
fn no_write_beside_a_sync_when_a_snapshot_waits() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    persist(&mut log, &mut disk, 1, entries(1, 1, 1, 10), None);
    let sync = hold_sync_of(&mut log, &mut disk, 2);
    let meta = SnapshotMetadata { index: 9, term: 2, conf_state: Some(voters(&[1])) };
    let snap = Snapshot { data: encode_marker(&SnapshotMarker { index: LogIndex(9), term: 2 }), metadata: Some(meta) };
    let mut out = Vec::new();
    log.persist(3, Some(snap), Vec::new(), Some(hard(2, 0, 9)), &mut out);
    assert!(!out.iter().any(is_write), "{out:?}");
    let mut queue = vec![sync];
    queue.extend(out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, queue)), vec![2, 3]);
    assert_eq!(reopen(&mut disk, 1 << 20).first_index().unwrap(), 10);
}

/// Writing beside a running sync is safe mode only: in periodic mode a sync in the queue (here
/// bootstrap's) still holds back the next write.
#[test]
fn periodic_mode_writes_nothing_beside_a_queued_sync() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1]), &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    let mut held = None;
    while let Some(o) = queue.pop_front() {
        if is_sync(&o) {
            held = Some(o);
            break;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input(Mono(1), input, &mut more);
            queue.extend(more);
        }
    }
    let sync = held.expect("bootstrap's sync");
    let mut out = Vec::new();
    log.persist(2, None, entries(1, 1, 1, 10), None, &mut out);
    assert!(!out.iter().any(is_write), "{out:?}");
    let mut queue = vec![sync];
    queue.extend(out);
    assert_eq!(persisted(&drive(&mut log, &mut disk, queue)), vec![1, 2]);
}

/// A vote that comes while the engine's syncfs may be running gets a
/// sync of its own and is reported only after it ended, never on the
/// engine's.
#[test]
fn periodic_mode_a_vote_waits_for_its_own_sync_beside_the_engines() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, false);
    assert_eq!(sync_wanted(&persist(&mut log, &mut disk, 1, entries(1, 2, 1, 10), None)), 1);
    let mut out = Vec::new();
    log.persist(2, None, Vec::new(), Some(hard(2, 3, 0)), &mut out);
    let mut queue: std::collections::VecDeque<Output> = out.into();
    let (mut own_syncs, mut reported_after) = (0, None);
    while let Some(o) = queue.pop_front() {
        if is_sync(&o) {
            own_syncs += 1;
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            if persisted(&log.on_input(Mono(1), input, &mut more)).contains(&2) {
                reported_after = Some(own_syncs);
            }
            queue.extend(more);
        }
    }
    assert_eq!(reported_after, Some(1), "reported once its own sync ended");
    // Durable without the engine's syncfs.
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(log.initial_state().unwrap().hard_state, hard(2, 3, 0));
}

// ----- preallocation --------------------------------------------------------

/// Every new segment gets one `Allocate` of `segment_bytes`, and nothing
/// waits for it: here no `Allocate` is answered until the end.
#[test]
fn allocate_once_per_segment_without_waiting() {
    let mut disk = FakeDisk::with_allocates(true, false);
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 20, 1, 100);
    let names = disk.segment_names();
    assert!(names.len() > 2);
    assert_eq!(disk.held.len(), names.len());
    assert!(disk.held.iter().all(|o| matches!(o, Output::Allocate { len: 600, .. })));
    disk.hold_allocates = false;
    let held = std::mem::take(&mut disk.held);
    assert!(!fatal(&drive(&mut log, &mut disk, held)));
    let mut paths: Vec<String> = disk.allocates.iter().map(|(p, _)| p.clone()).collect();
    paths.sort();
    assert_eq!(paths, names);
    assert_eq!(disk.allocate_on_closed, 0);
}

#[test]
fn allocate_error_is_harmless() {
    let mut disk = FakeDisk::with_allocates(false, true);
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 5, 1, 10);
    assert_eq!(log.allocate_failures, 1);
    // A completion for nothing in flight (file gone) is ignored.
    let stale = plinth_core::io::Token { tag: plinth_core::io::tag::LOG, group: GROUP.0, seq: 9999 };
    let ev = log.on_input(Mono(1), Input::Allocated { token: stale, result: Ok(()) }, &mut Vec::new());
    assert!(ev.is_empty());
    assert_eq!(reopen(&mut disk, 1 << 20).last_index().unwrap(), 5);
}

/// An obsolete segment is closed and removed only after its `Allocate`
/// completed: the runtime may still be using the descriptor.
#[test]
fn removal_waits_for_allocate() {
    let mut disk = FakeDisk::with_allocates(true, false);
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 30, 1, 100);
    let first = disk.segment_names()[0].clone();
    let mut out = Vec::new();
    log.set_commit(30, &mut out);
    log.compact(LogIndex(25), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&ev));
    assert_eq!(log.first_index().unwrap(), 25);
    assert!(disk.files.contains_key(&first), "removed with an Allocate in flight");
    disk.hold_allocates = false;
    let held = std::mem::take(&mut disk.held);
    assert!(!fatal(&drive(&mut log, &mut disk, held)));
    assert!(!disk.files.contains_key(&first));
    assert_eq!(disk.allocate_on_closed, 0);
}

/// Run outputs to completion like `drive`, through `on_input_into` with
/// `events` as the caller's vector; returns (len, capacity) of each write.
fn drive_into(log: &mut RaftLog, disk: &mut FakeDisk, out: Vec<Output>, events: &mut Vec<LogEvent>) -> Vec<(usize, usize)> {
    let mut writes = Vec::new();
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        if let Output::Write { data, .. } = &o {
            writes.push((data.len(), data.capacity()));
        }
        if let Some(input) = disk.exec(o) {
            let mut more = Vec::new();
            log.on_input_into(Mono(1), input, &mut more, events);
            queue.extend(more);
        }
    }
    writes
}

#[test]
fn on_input_into_appends_to_the_callers_events() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, None, entries(1, 2, 1, 10), Some(hard(1, 1, 0)), &mut out);
    let mut events = vec![LogEvent::Recovered];
    drive_into(&mut log, &mut disk, out, &mut events);
    assert!(matches!(events[0], LogEvent::Recovered));
    assert_eq!(persisted(&events), vec![1]);
    // Nothing is left behind in the log for a later call.
    assert!(log.events.is_empty());
}

/// Each flush's buffer is allocated once at its final size: the entries
/// record is reserved at once (plus the slack the small records use, rounded
/// up to the pool's power of two), and a commit-only flush starts at
/// the slack instead of growing from nothing.
#[test]
fn write_buffers_are_sized_once() {
    use crate::writer::BUFFER_SLACK;
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let es = entries(1, 4, 1, 5_000);
    let record = crate::record::entries_len(&es);
    let mut out = Vec::new();
    log.persist(1, None, es, Some(hard(1, 1, 0)), &mut out);
    let mut events = Vec::new();
    let writes = drive_into(&mut log, &mut disk, out, &mut events);
    assert_eq!(writes.len(), 1, "{writes:?}");
    let (len, capacity) = writes[0];
    // One pooled buffer for the whole flush: growing while records were
    // added would have made a bigger or a non-pooled size.
    assert!(len > record && capacity >= len && capacity == (record + BUFFER_SLACK).next_power_of_two(), "{writes:?}");
    let mut out = Vec::new();
    log.set_commit(3, &mut out);
    // A commit-only record is written alone once it waited.
    log.tick(Mono(1).plus_ms(crate::writer::UNNUMBERED_HOLD_MS), &mut out);
    let writes = drive_into(&mut log, &mut disk, out, &mut events);
    assert_eq!(writes.len(), 1, "{writes:?}");
    let (len, capacity) = writes[0];
    assert!(len < BUFFER_SLACK && capacity >= BUFFER_SLACK, "{writes:?}");
    assert!(!fatal(&events), "{events:?}");
}

/// Run outputs like `drive`, but hand each write's buffer back to the pool
/// after executing it, as the runtime does; returns (address, capacity) of
/// each write's buffer.
fn drive_recycling(log: &mut RaftLog, disk: &mut FakeDisk, out: Vec<Output>) -> Vec<(usize, usize)> {
    let mut writes = Vec::new();
    let mut queue: std::collections::VecDeque<Output> = out.into();
    while let Some(o) = queue.pop_front() {
        let input = match o {
            Output::Write { token, file, offset, data } => {
                writes.push((data.as_ptr() as usize, data.capacity()));
                let input = disk.exec(Output::Write { token, file, offset, data: data.clone() });
                plinth_core::buf::recycle(data);
                input
            }
            o => disk.exec(o),
        };
        if let Some(input) = input {
            let mut more = Vec::new();
            assert!(!fatal(&log.on_input(Mono(1), input, &mut more)));
            queue.extend(more);
        }
    }
    writes
}

/// Write buffers come from the pool in its power-of-two sizes, so the
/// runtime's recycle keeps them; the next flush reuses the same buffer.
#[test]
fn write_buffers_come_from_the_pool() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, None, entries(1, 2, 1, 10), Some(hard(1, 1, 0)), &mut out);
    let first = drive_recycling(&mut log, &mut disk, out);
    assert_eq!(first.len(), 1, "{first:?}");
    let (_, capacity) = first[0];
    assert!(capacity.is_power_of_two() && capacity >= plinth_core::buf::MIN_BYTES, "{first:?}");
    let mut out = Vec::new();
    log.persist(2, None, entries(3, 4, 1, 10), None, &mut out);
    assert_eq!(drive_recycling(&mut log, &mut disk, out), first, "the recycled buffer is reused");
    // Zero-fill writes of a torn-tail repair are pooled too.
    let name = last_file(&disk);
    mutate(&mut disk, &name, |b| cut_short(b, 3000));
    disk.crash();
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let zeros = drive_recycling(&mut log, &mut disk, out);
    assert_eq!(zeros.len(), 1, "{zeros:?}");
    assert!(zeros[0].1.is_power_of_two(), "{zeros:?}");
    assert_eq!(log.last_index().unwrap(), 4);
}

/// A buffer that already holds records grows into a bigger pooled buffer,
/// keeping them in order.
#[test]
fn write_buffer_grows_into_a_pooled_buffer() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.persist(1, None, entries(1, 1, 1, 10), None, &mut out);
    // While that write runs, a small and then a big persist share a buffer.
    log.persist(2, None, entries(2, 2, 1, 10), None, &mut out);
    log.persist(3, None, entries(3, 4, 1, 20_000), Some(hard(1, 1, 0)), &mut out);
    let writes = drive_recycling(&mut log, &mut disk, out);
    // The small persists may share the big one's write (they wait while the
    // segment opens); either way every buffer is a pooled size and the last
    // one grew to hold the big persist.
    assert!(!writes.is_empty(), "{writes:?}");
    assert!(writes.iter().all(|(_, c)| c.is_power_of_two()), "{writes:?}");
    assert!(writes.last().is_some_and(|w| w.1 >= 40_000), "{writes:?}");
    let log = reopen(&mut disk, 1 << 20);
    assert_eq!(all_entries(&log), [entries(1, 2, 1, 10), entries(3, 4, 1, 20_000)].concat());
}

#[test]
fn big_persist_is_split_into_records() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 64 << 20, true);
    // 600 KiB each: two reach the 1 MiB record target, so records hold
    // entries 1-2, 3-4 and 5.
    let es = entries(1, 5, 1, 600 << 10);
    let ev = persist(&mut log, &mut disk, 1, es.clone(), Some(hard(1, 1, 5)));
    assert_eq!(persisted(&ev), vec![1]);
    let firsts: Vec<u64> = crate::record::decode_all(&disk.files[&last_file(&disk)])
        .unwrap()
        .into_iter()
        .filter_map(|(_, r)| if let Record::Entries { first, .. } = r { Some(first) } else { None })
        .collect();
    assert_eq!(firsts, vec![1, 3, 5]);
    assert_eq!(all_entries(&log), es);
    assert_eq!(all_entries(&reopen(&mut disk, 64 << 20)), es);
}

#[test]
fn on_entries_refuses_a_count_past_the_entries() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let loc = crate::state::Location { seg: 1, offset: 0, len: 0 };
    let mut source = entries(1, 2, 1, 10).into_iter();
    assert!(log.on_entries(1, &mut source, 3, loc).is_err());
    // Nothing was taken or recorded.
    assert_eq!(source.len(), 2);
    assert_eq!(log.last_index().unwrap(), 0);
}

// ----- fuzz inputs ------------------------------------

/// Real segments: entries over two terms, a commit, an eviction (applied
/// and compact records) and a rotation (`segment_bytes` 600).
fn real_segments() -> Vec<Vec<u8>> {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    fill(&mut log, &mut disk, 1, 8, 1, 40);
    fill(&mut log, &mut disk, 9, 12, 2, 40);
    evict_all(&mut log, &mut disk, 10);
    disk.segment_names().iter().map(|n| disk.files[n].clone()).collect()
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig { cases: 64, ..proptest::prelude::ProptestConfig::default() })]

    /// `crate::fuzz::segments` on a real segment with a byte changed and
    /// maybe cut, so the suite covers what `cargo fuzz` covers.
    #[test]
    fn damaged_segments_are_refused_or_read(which in 0usize..64, at in 0usize..4096, byte in 0u8..=255, keep in proptest::option::of(0usize..4096)) {
        let segs = real_segments();
        let mut seg = segs[which % segs.len()].clone();
        let i = at % seg.len();
        seg[i] = byte;
        if let Some(k) = keep {
            seg.truncate(k % (seg.len() + 1));
        }
        crate::fuzz::segments(&seg);
    }
}

/// What the log holds: (index, term, data) of every entry it can serve.
fn served(log: &RaftLog) -> Vec<(u64, u64, Vec<u8>)> {
    let (Ok(first), Ok(last)) = (log.first_index(), log.last_index()) else { return Vec::new() };
    (first..=last)
        .filter_map(|i| log.entries(i, i + 1, None, GetEntriesContext::empty(false)).ok())
        .flatten()
        .map(|e| (e.index, e.term, e.data.to_vec()))
        .collect()
}

/// A changed byte anywhere in any segment is never read as different
/// entries: recovery either stops before it (a torn last segment), fails,
/// or serves exactly the entries written (no silent
/// misread).
#[test]
fn a_changed_byte_never_reads_as_other_entries() {
    let segs = real_segments();
    let names = segment_numbers(&segs);
    let disk_of = |segs: &[Vec<u8>]| {
        let mut disk = FakeDisk::default();
        for (seg, n) in segs.iter().zip(&names) {
            put_file(&mut disk, *n, seg.clone());
        }
        disk
    };
    let good = served(&reopen(&mut disk_of(&segs), 600));
    assert!(!good.is_empty());
    let mut recovered_some = 0;
    for (s, seg) in segs.iter().enumerate() {
        for at in 0..seg.len() {
            let mut damaged = segs.clone();
            damaged[s][at] ^= 0x10;
            let (log, ev) = open(&mut disk_of(&damaged), 600, true);
            if !recovered(&ev) {
                continue;
            }
            recovered_some += 1;
            let got = served(&log);
            assert!(got.iter().all(|e| good.contains(e)), "segment {s} byte {at}: entries differ");
        }
    }
    assert!(recovered_some > 0, "some damage is a torn tail that recovers");
}

/// The first index of each segment (its file name).
fn segment_numbers(segs: &[Vec<u8>]) -> Vec<u64> {
    segs.iter()
        .map(|seg| match crate::record::decode_all(seg).unwrap().first() {
            Some((_, Record::Begin { index, .. })) => *index,
            other => panic!("segment starts with {other:?}"),
        })
        .collect()
}

#[test]
fn real_segments_recover() {
    let segs = real_segments();
    assert!(segs.len() >= 2, "a rotation");
    for seg in &segs {
        crate::record::decode_all(seg).unwrap();
    }
}

/// With `PLINTH_FUZZ_SEEDS=<dir>`: the real segments as the fuzzer's
/// starting corpus (`<dir>/log/<n>`).
#[test]
fn write_fuzz_seeds() {
    let Ok(dir) = std::env::var("PLINTH_FUZZ_SEEDS") else { return };
    let d = std::path::Path::new(&dir).join("log");
    std::fs::create_dir_all(&d).unwrap();
    for (i, seg) in real_segments().iter().enumerate() {
        std::fs::write(d.join(i.to_string()), seg).unwrap();
    }
}

/// A committed trim whose work waits (`owe_trim`) is still owed after a
/// restart, also from a later segment's header, until it is done or a
/// lowered commit takes it back.
#[test]
fn an_owed_trim_outlives_a_restart() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 600, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 1, 10, 1, 100);
    let marker = SnapshotMarker { index: LogIndex(7), term: 1 };
    assert_eq!(log.owed_trim(), None);
    log.owe_trim(LogIndex(1), marker.clone());
    assert_eq!(log.owed_trim(), None, "nothing lies below the first entry");
    log.owe_trim(LogIndex(6), marker.clone());
    log.set_applied(LogIndex(9));
    // More segments: the last one's header carries it too.
    fill(&mut log, &mut disk, 11, 29, 1, 100);
    assert_eq!(persisted(&persist(&mut log, &mut disk, 30, vec![entry(30, 1, 100)], Some(hard(1, 0, 30)))), vec![30]);
    let mut log = reopen(&mut disk, 600);
    assert_eq!((log.owed_trim(), log.first_index().unwrap()), (Some(LogIndex(6)), 1));
    assert!(log.snapshot(0, 2).is_err(), "the marker comes with the trim");

    let mut out = Vec::new();
    log.trim_owed(&mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!((log.owed_trim(), log.first_index().unwrap()), (None, 6));
    assert_eq!(log.snapshot(0, 2).unwrap().metadata.unwrap().index, 7);
    let mut log = reopen(&mut disk, 600);
    assert_eq!((log.owed_trim(), log.first_index().unwrap()), (None, 6));
    assert_eq!(log.snapshot(0, 2).unwrap().metadata.unwrap().index, 7);

    // Periodic sync: the leader lacks entries the trim's snapshot holds.
    log.owe_trim(LogIndex(12), SnapshotMarker { index: LogIndex(19), term: 1 });
    let mut out = Vec::new();
    log.lower_floors(LogIndex(19), &mut out);
    assert_eq!(log.owed_trim(), Some(LogIndex(12)), "all of it is still committed");
    log.lower_floors(LogIndex(18), &mut out);
    assert_eq!(log.owed_trim(), None);
    drive(&mut log, &mut disk, out);
    fill(&mut log, &mut disk, 31, 32, 1, 100);
    let log = reopen(&mut disk, 600);
    assert_eq!((log.owed_trim(), log.first_index().unwrap()), (None, 6));
}

/// A leader's snapshot replaces the log: a trim of the old one is over.
#[test]
fn a_received_snapshot_ends_an_owed_trim() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    fill(&mut log, &mut disk, 1, 20, 1, 100);
    log.owe_trim(LogIndex(15), SnapshotMarker { index: LogIndex(14), term: 1 });
    let snap = Snapshot {
        data: encode_marker(&SnapshotMarker { index: LogIndex(50), term: 3 }),
        metadata: Some(SnapshotMetadata { index: 50, term: 3, conf_state: Some(voters(&[1, 2, 3])) }),
    };
    let mut out = Vec::new();
    log.persist(21, Some(snap), Vec::new(), None, &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.owed_trim(), None);
    assert_eq!(reopen(&mut disk, 1 << 20).owed_trim(), None);
}

/// Recovery that replays `Record::Lower` after earlier `Entries` were evicted
/// from `RamTail` (e.g. a torn write landed `Record::Lower` without the
/// replacing entries) must reload `(applied, ram_first())` from disk before
/// `LogEvent::Recovered`, so synchronous `Storage::entries` calls never fail
/// with `LogTemporarilyUnavailable`.
#[test]
fn recovery_reloads_entries_above_lowered_applied_floor() {
    let mut disk = FakeDisk::default();
    let small = Tune { log_segment_bytes: 1 << 20, log_ram_bytes: 1024, ..Tune::default() };
    let mut log = RaftLog::new(GROUP, &small, true);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut disk, out)));
    let mut out = Vec::new();
    log.bootstrap(0, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    // Persist in two batches with `Applied(45)` in between so recovery evicts
    // 1..=45 when replaying the second `Entries` record, before `Record::Lower(10)`.
    persist(&mut log, &mut disk, 1, entries(1, 45, 2, 100), Some(hard(2, 1, 45)));
    log.set_applied(LogIndex(45));
    persist(&mut log, &mut disk, 2, entries(46, 50, 2, 100), Some(hard(2, 1, 50)));
    log.set_applied(LogIndex(50));
    assert!(log.committed_in_ram(LogIndex(10), LogIndex(11), usize::MAX).is_none());
    let mut out = Vec::new();
    log.lower_floors(LogIndex(10), &mut out);
    drive(&mut log, &mut disk, out);
    // Flush `Record::Lower(10)` without replacing entries 11..=50.
    persist(&mut log, &mut disk, 3, Vec::new(), Some(hard(2, 1, 10)));
    settle(&mut disk);

    let mut reopened = RaftLog::new(GROUP, &small, true);
    let mut out = Vec::new();
    reopened.start(Mono(1), &mut out);
    let ev = drive(&mut reopened, &mut disk, out);
    assert!(recovered(&ev), "{ev:?}");
    assert_eq!(reopened.applied(), LogIndex(10));
    assert_eq!(reopened.last_index().unwrap(), 50);
    // Non-async Storage::entries over (applied, last] must succeed from RAM.
    let got = reopened.entries(11, 51, None, GetEntriesContext::empty(false)).expect("reloaded into RamTail");
    assert_eq!(got, entries(11, 50, 2, 100));
}

/// Periodic sync: when `lower_floors` rolls back committed metadata below an
/// already-installed snapshot marker (e.g. from an earlier `trim_owed` whose
/// `below <= marker.index`), the marker above the lowered floor must be
/// cleared in RAM and across recovery so a later leader never serves a
/// snapshot from the discarded branch. A marker at or below the lowered floor
/// stays intact.
#[test]
fn lowering_the_floors_clears_a_snapshot_marker_above() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 2, entries(1, 10, 2, 50), Some(hard(2, 1, 10)));
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(9), voters(&[1, 2, 3, 4]), &mut out);
    drive(&mut log, &mut disk, out);
    log.set_applied(LogIndex(10));

    // Lagging learner/cursor holds `below` (5) behind snapshot index (9).
    log.owe_trim(LogIndex(5), SnapshotMarker { index: LogIndex(9), term: 2 });
    let mut out = Vec::new();
    log.trim_owed(&mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.first_index().unwrap(), 5);
    assert_eq!(log.snapshot(0, 2).unwrap().metadata.unwrap().index, 9);

    // Lowering to the marker's own index keeps it.
    let mut out = Vec::new();
    log.lower_floors(LogIndex(9), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.snapshot(0, 2).unwrap().metadata.unwrap().index, 9);

    // Lowering below the marker's index must clear it immediately (even before
    // divergent entries overwrite index 9), and after overwrite + recovery.
    let unavailable: raft::Result<Snapshot> = Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable));
    let mut out = Vec::new();
    log.lower_floors(LogIndex(7), &mut out);
    drive(&mut log, &mut disk, out);
    assert_eq!(log.snapshot(0, 2), unavailable, "lower_floors must clear marker above lowered index");

    persist(&mut log, &mut disk, 3, entries(8, 10, 3, 50), Some(hard(3, 2, 7)));
    assert_eq!(log.snapshot(0, 2), unavailable, "stale term-2 marker must stay cleared after term-3 overwrite");
    let reopened = reopen(&mut disk, 1 << 20);
    assert_eq!(reopened.snapshot(0, 2), unavailable, "Record::Lower must clear marker on recovery");
}

/// `Storage::snapshot` must refuse a marker whose `(index, term)` does not
/// match the log's own term at `index` (e.g. a stale marker from a discarded
/// branch or beyond `last_index`).
#[test]
fn snapshot_refuses_marker_whose_term_or_index_mismatches_log() {
    let mut disk = FakeDisk::default();
    let (mut log, _) = open(&mut disk, 1 << 20, true);
    let mut out = Vec::new();
    log.bootstrap(1, voters(&[1, 2, 3]), &mut out);
    drive(&mut log, &mut disk, out);
    persist(&mut log, &mut disk, 2, entries(1, 10, 3, 50), Some(hard(3, 1, 10)));
    let unavailable: raft::Result<Snapshot> = Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable));

    // Term mismatch at an existing index (discarded branch).
    log.set_marker(SnapshotMarker { index: LogIndex(9), term: 2 });
    assert_eq!(log.snapshot(0, 2), unavailable);

    // Marker beyond `last_index`.
    log.set_marker(SnapshotMarker { index: LogIndex(11), term: 3 });
    assert_eq!(log.snapshot(0, 2), unavailable);

    // Matching `(index, term)` is still served.
    log.set_marker(SnapshotMarker { index: LogIndex(9), term: 3 });
    let snap = log.snapshot(0, 2).unwrap();
    let meta = snap.metadata.unwrap();
    assert_eq!((meta.index, meta.term), (9, 3));
}
