//! A damaged log (`RaftLog::cut`): it goes on from in front of the damage,
//! says so until it is whole again, and never forgets its newest vote.

use crate::record::{self, Record};
use crate::recovery::parse_names;
use crate::testkit::*;
use crate::{LogEvent, RaftLog};
use plinth_core::{LogIndex, Mono};
use raft::eraftpb::{ConfState, HardState};
use raft::Storage;

const SEGMENT: u64 = 600;
/// The last entry, the newest term and the vote in it of `voted`.
const LAST: u64 = 15;
const TERM: u64 = 5;
const VOTE: u64 = 3;

fn start(disk: &mut FakeDisk, boot: u64, only_copy: bool) -> (RaftLog, Vec<LogEvent>) {
    let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
    log.set_boot(boot);
    if only_copy {
        log.set_only_copy();
    }
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let events = drive(&mut log, disk, out);
    (log, events)
}

/// Start in boot 1 with what is on disk; it must recover.
fn reopen(disk: &mut FakeDisk) -> RaftLog {
    let (log, events) = start(disk, 1, false);
    assert!(recovered(&events), "{events:?}");
    log
}

fn whole(log: &mut RaftLog, disk: &mut FakeDisk) {
    let mut out = Vec::new();
    log.boot_whole(&mut out);
    drive(log, disk, out);
}

/// The voters from entry `i` on.
fn voters(i: u64) -> Vec<u64> {
    match i {
        0..=2 => vec![1, 2, 3],
        3..=5 => vec![1, 2, 3, 4],
        6..=11 => vec![1, 2, 4],
        _ => vec![1, 4, 5],
    }
}

fn known(log: &RaftLog) -> Vec<u64> {
    log.initial_state().unwrap().conf_state.voters
}

/// A log of several segments: terms 1, 3 and 5, each entry with a commit
/// behind it. With `trimmed`, its first segments are gone.
fn voted(trimmed: bool) -> FakeDisk {
    let mut disk = FakeDisk::default();
    let mut log = reopen(&mut disk);
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);
    whole(&mut log, &mut disk);
    for i in 1..=LAST {
        let (term, vote) = if i < 6 { (1, 2) } else if i < LAST { (3, 1) } else { (TERM, VOTE) };
        // The vote is on disk before anything of its term is.
        persist(&mut log, &mut disk, 2 * i, Vec::new(), Some(hard(term, vote, i - 1)));
        persist(&mut log, &mut disk, 2 * i + 1, vec![entry(i, term, 60)], Some(hard(term, vote, i)));
        if voters(i) != voters(i - 1) {
            let mut out = Vec::new();
            log.set_conf_state(LogIndex(i), ConfState { voters: voters(i), ..ConfState::default() }, &mut out);
            drive(&mut log, &mut disk, out);
        }
    }
    if trimmed {
        let mut out = Vec::new();
        log.set_applied(LogIndex(LAST));
        log.compact(LogIndex(9), &mut out);
        drive(&mut log, &mut disk, out);
        persist(&mut log, &mut disk, 99, Vec::new(), Some(hard(TERM, VOTE, LAST)));
    }
    assert!(disk.segment_names().len() >= 3);
    settle(&mut disk);
    disk
}

fn hard_state(log: &RaftLog) -> HardState {
    log.initial_state().unwrap().hard_state
}

/// (index, term) of every entry.
fn held(log: &RaftLog) -> Vec<(u64, u64)> {
    (log.first_index().unwrap()..=log.last_index().unwrap()).map(|i| (i, log.term(i).unwrap())).collect()
}

/// Where the last record of `seg` starts.
fn last_record(seg: &[u8]) -> usize {
    record::decode_all(seg).unwrap().last().unwrap().0
}

/// What must hold of a log cut at damage, now and after more writes, trims
/// and restarts: no other entries than before, the newest term, no other
/// vote in it, the voters, and the mark until the log is whole.
fn check_cut(log: RaftLog, disk: &mut FakeDisk, before: &[(u64, u64)], at: &str) {
    let hs = hard_state(&log);
    assert_eq!(hs.term, TERM, "{at}");
    assert!(hs.vote == VOTE || hs.vote == u64::MAX, "{at}: voted for {}", hs.vote);
    let kept = held(&log);
    assert!(kept.iter().all(|e| before.contains(e)), "{at}: {kept:?}");
    let blank = log.is_blank();
    assert!(blank || (hs.commit <= log.last_index().unwrap() && hs.commit + 1 >= log.first_index().unwrap()), "{at}: {hs:?}");
    let members = known(&log);
    let (first, last) = (log.first_index().unwrap(), log.last_index().unwrap());
    assert!(if blank { members.is_empty() } else { (first - 1..=last).any(|i| voters(i) == members) }, "{at}: [{first}, {last}] with {members:?}");
    // A power loss right after the start changes nothing.
    disk.crash();
    let mut log = reopen(disk);
    assert!(log.is_cut() && log.may_lack_writes(), "{at}: the mark is durable");
    assert!(log.damage().is_none(), "{at}: found again: {:?}", log.damage());
    assert_eq!((hard_state(&log), held(&log), log.is_blank()), (hs.clone(), kept.clone(), blank), "{at}");
    // The leader sends what is missing.
    let next = log.last_index().unwrap() + 1;
    for i in next..next + 12 {
        persist(&mut log, disk, i, vec![entry(i, TERM, 60)], None);
    }
    disk.crash();
    let mut log = reopen(disk);
    assert!(log.is_cut() && log.damage().is_none(), "{at}: {:?}", log.damage());
    assert_eq!(log.last_index().unwrap(), next + 11, "{at}");
    assert_eq!(held(&log)[..kept.len()], kept[..], "{at}");
    // The files in front of the cut go: the others say all there is to know.
    let hs = HardState { commit: next, ..hs };
    persist(&mut log, disk, 998, Vec::new(), Some(hs.clone()));
    let mut out = Vec::new();
    log.set_applied(LogIndex(next));
    log.compact(LogIndex(next), &mut out);
    drive(&mut log, disk, out);
    persist(&mut log, disk, 999, Vec::new(), Some(hs.clone()));
    disk.crash();
    let mut log = reopen(disk);
    assert_eq!((known(&log), log.is_cut(), log.first_index().unwrap()), (members, true, next), "{at}: trimmed");
    whole(&mut log, disk);
    persist(&mut log, disk, 1_000, Vec::new(), Some(hs));
    assert!(!reopen(disk).is_cut(), "{at}: whole again");
}

/// A changed byte anywhere cuts the log. Only a changed length of the very
/// last record may look like a write that was cut short.
#[test]
fn a_changed_byte_anywhere_cuts_the_log_and_keeps_the_vote() {
    for trimmed in [false, true] {
        let good = voted(trimmed);
        let before = held(&reopen(&mut voted(false)));
        let names = good.segment_names();
        let mut empty = 0;
        for (s, name) in names.iter().enumerate() {
            let last = s + 1 == names.len();
            for i in 0..good.files[name].len() {
                let mut disk = good.crashed_copy();
                disk.files.get_mut(name).unwrap()[i] ^= 0x10;
                settle(&mut disk);
                let at = format!("trimmed {trimmed}, segment {s} of {}, byte {i}", names.len());
                let log = reopen(&mut disk);
                let end = last_record(&good.files[name]);
                if last && (end..end + 4).contains(&i) && !log.is_cut() {
                    assert_eq!(log.last_index().unwrap(), LAST, "{at}");
                    continue;
                }
                assert!(log.is_cut(), "{at}");
                empty += usize::from(log.is_blank());
                check_cut(log, &mut disk, &before, &at);
            }
        }
        assert!(empty > 0, "damage in the first header starts the log empty");
    }
}

/// A page of zeros, as a lost write leaves it, is damage when whole records
/// follow it or the next segment goes on past it.
#[test]
fn zeros_inside_the_log_cut_it() {
    let good = voted(false);
    let before = held(&reopen(&mut voted(false)));
    let names = good.segment_names();
    let (first, last) = (&names[0], names.last().unwrap());
    let end = good.files[first].len();
    for (name, range) in [(first, 300..400), (first, 300..end), (first, 0..end), (last, 0..200)] {
        let mut disk = good.crashed_copy();
        disk.files.get_mut(name).unwrap()[range.clone()].fill(0);
        settle(&mut disk);
        let log = reopen(&mut disk);
        assert!(log.is_cut(), "{name} {range:?}");
        check_cut(log, &mut disk, &before, &format!("{name} {range:?}"));
    }
}

/// A power loss as a new segment was begun: only a part of its first records
/// is on disk. The log goes on in it, and later it is the only one left.
#[test]
fn a_header_that_was_cut_short_is_completed() {
    let good = voted(false);
    let names = good.segment_names();
    let begun = names.last().unwrap();
    let header = record::decode_all(&good.files[begun]).unwrap();
    let end = header.iter().find(|(_, r)| matches!(r, Record::Entries { .. })).expect("entries").0;
    for cut in 0..end {
        let mut disk = good.crashed_copy();
        disk.files.get_mut(begun).unwrap()[cut..].fill(0);
        settle(&mut disk);
        let mut log = reopen(&mut disk);
        let (members, next) = (known(&log), log.last_index().unwrap() + 1);
        assert_eq!(members, voters(next - 1), "{cut}");
        for i in next..next + 3 {
            persist(&mut log, &mut disk, i, vec![entry(i, TERM, 60)], Some(hard(TERM, VOTE, i)));
        }
        let mut out = Vec::new();
        log.set_applied(LogIndex(next));
        log.compact(LogIndex(next), &mut out);
        drive(&mut log, &mut disk, out);
        persist(&mut log, &mut disk, 99, Vec::new(), Some(hard(TERM, VOTE, next)));
        disk.crash();
        let log = reopen(&mut disk);
        assert_eq!((log.first_index().unwrap(), known(&log)), (next, members), "{cut}");
    }
}

/// A segment that is gone, or was cut short.
#[test]
fn a_missing_part_cuts_the_log() {
    let good = voted(false);
    let before = held(&reopen(&mut voted(false)));
    let names = good.segment_names();
    let mut disk = good.crashed_copy();
    disk.files.remove(&names[1]);
    disk.durable.remove(&names[1]);
    settle(&mut disk);
    let log = reopen(&mut disk);
    assert_eq!(log.last_index().unwrap() + 1, parse_names(&[names[1].rsplit('/').next().unwrap().to_string()])[0]);
    check_cut(log, &mut disk, &before, "segment 1 is gone");
    let mut disk = good.crashed_copy();
    disk.files.get_mut(&names[1]).unwrap().truncate(300);
    settle(&mut disk);
    let log = reopen(&mut disk);
    check_cut(log, &mut disk, &before, "segment 1 is short");
    // One that goes on after another term: not this log's.
    let mut disk = good.crashed_copy();
    let next = parse_names(&[names[1].rsplit('/').next().unwrap().to_string()])[0];
    put_file(&mut disk, next, segment_bytes(&[Record::Begin { index: next, term: 2 }, Record::HardState(hard(TERM, VOTE, 0))]));
    let log = reopen(&mut disk);
    assert_eq!(log.last_index().unwrap() + 1, next);
    check_cut(log, &mut disk, &before, "another term");
}

/// Bytes the disk cannot read, also at the very end of the log: never a
/// torn write. Only the part that fails is lost, not the whole read.
#[test]
fn an_unreadable_part_cuts_the_log_there() {
    // Segments of a real size, so that one read covers many small ones.
    let big = {
        let mut disk = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        drive(&mut log, &mut disk, out);
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        for i in 1..=100 {
            persist(&mut log, &mut disk, i, vec![entry(i, 1, 1_000)], Some(hard(TERM, VOTE, i)));
        }
        settle(&mut disk);
        disk
    };
    let name = big.segment_names()[0].clone();
    let mut disk = big.crashed_copy();
    disk.unreadable = Some((name.clone(), 0..1));
    let log = reopen(&mut disk);
    assert!(log.is_cut() && log.is_blank());
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (TERM, VOTE), "found behind it");
    let mut disk = big.crashed_copy();
    let end = big.files[&name].len() as u64;
    disk.unreadable = Some((name.clone(), end - 1..end));
    let log = reopen(&mut disk);
    assert!(log.is_cut(), "never a torn write");
    assert!(reopen(&mut disk).is_cut(), "readable again, not whole yet");
    assert!(log.last_index().unwrap() > 90);
    let mut disk = big.crashed_copy();
    disk.unreadable = Some((name.clone(), 50_000..50_001));
    let log = reopen(&mut disk);
    assert!(log.is_cut());
    let last = log.last_index().unwrap();
    assert!((40..50).contains(&last), "cut at {last}");
    let mut many = big.crashed_copy();
    many.unreadable = Some((name, 50_000..90_000));
    assert_eq!(reopen(&mut many).last_index().unwrap(), last);
    assert_eq!(reopen(&mut many).last_index().unwrap(), last, "readable again");
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (TERM, VOTE), "found behind it");
    assert_eq!(reopen(&mut disk).last_index().unwrap(), last, "readable again");
    // Nothing of a segment can be read: the disk may only be away.
    let good = voted(false);
    for name in good.segment_names() {
        let mut disk = good.crashed_copy();
        disk.unreadable = Some((name.clone(), 0..u64::MAX));
        let (_, events) = start(&mut disk, 1, false);
        assert!(fatal(&events), "{name}");
        disk.unreadable = None;
        assert!(!reopen(&mut disk).is_cut(), "{name}: untouched");
    }
}

/// How the repair of a log is cut short.
#[derive(Clone, Copy, Debug)]
enum End {
    Killed,
    /// Nothing of what was not synced is on the disk.
    PowerLoss,
    /// All of it is but this write.
    LostWrite(usize),
    /// All of it is but this sector of each write, or that sector alone.
    LostSector(usize),
    OneSector(usize),
}

/// A crash or power loss after any step of the repair finds the damage or
/// the mark again, and the newest vote.
#[test]
fn a_crash_during_the_repair_loses_neither_the_mark_nor_the_vote() {
    let before = held(&reopen(&mut voted(false)));
    for trimmed in [false, true] {
        let good = voted(trimmed);
        let names = good.segment_names();
        for (name, i) in [(&names[0], 5), (&names[0], 300), (&names[1], 5), (&names[1], 300), (names.last().unwrap(), 40)] {
            crash_at_each_step(&good, &before, name, i);
        }
    }
    // Damage in a record longer than the mark that is written over it: with
    // the zeros behind it alone it would look like a write cut short.
    let mut good = voted(false);
    let mut log = reopen(&mut good);
    persist(&mut log, &mut good, 100, vec![entry(LAST + 1, TERM, 20_000)], None);
    settle(&mut good);
    let before = held(&reopen(&mut good));
    let name = good.segment_names().pop().unwrap();
    let at = last_record(&good.files[&name]) + record::HEADER_LEN + 40;
    crash_at_each_step(&good, &before, &name, at);
}

/// A sector ends in the bytes behind the mark (`STOP`), after each number of
/// them. With seven of them zero already the rest was a record without a payload
/// whose CRC is right, of no known type: the log never started again.
#[test]
fn a_power_loss_inside_the_bytes_behind_the_mark_is_survived() {
    let mut mark = Vec::new();
    record::write(&mut mark, &Record::Boot { boot: u64::MAX, synced: false });
    record::write(&mut mark, &Record::HardState(hard(TERM, VOTE, LAST)));
    let mut seen = std::collections::BTreeSet::new();
    for size in 1..600 {
        let mut good = voted(false);
        let mut log = reopen(&mut good);
        // The first fills a segment, the second moves the third.
        for (i, size) in [(1, SEGMENT as usize), (2, size), (3, 60)] {
            persist(&mut log, &mut good, 100 + i, vec![entry(LAST + i, TERM, size)], None);
        }
        settle(&mut good);
        let before = held(&reopen(&mut good));
        let name = good.segment_names().pop().unwrap();
        let start = last_record(&good.files[&name]);
        let left = 512 - (start + mark.len()) % 512;
        if left < record::HEADER_LEN && seen.insert(left) {
            crash_at_each_step(&good, &before, &name, start + record::HEADER_LEN + 4);
        }
    }
    assert_eq!(seen.len(), record::HEADER_LEN - 1, "{seen:?}");
}

/// A torn sector write during `RaftLog::cut`'s in-place `Mark` must not
/// destroy the sole record carrying the newest term and vote behind the
/// damage when the new `HardState` straddles a 512-byte sector boundary.
#[test]
fn a_torn_mark_never_destroys_the_only_vote_behind_damage() {
    for align in [479usize, 490] {
        let mut good = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
        log.set_boot(1);
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        assert!(recovered(&drive(&mut log, &mut good, out)));
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut good, out);
        whole(&mut log, &mut good);
        persist(&mut log, &mut good, 1, vec![entry(1, 1, 10)], Some(hard(1, 1, 1)));
        let name = good.segment_names().pop().unwrap();
        let len0 = good.files[&name].len();
        let min_after = len0 + record::entries_len(&[entry(2, 1, 0)]);
        let rem = min_after % 512;
        let target = if rem <= align { min_after + (align - rem) } else { min_after + (512 - rem) + align };
        let pad = target - min_after;
        persist(&mut log, &mut good, 2, vec![entry(2, 1, pad)], None);
        assert_eq!(good.files[&name].len(), target);
        assert_eq!(target % 512, align);
        // `Applied(1)` (17 B) starts at `target`; the sole `HardState(TERM, VOTE)`
        // immediately follows it and straddles the next 512-byte boundary.
        log.set_applied(LogIndex(1));
        persist(&mut log, &mut good, 3, Vec::new(), Some(hard(TERM, VOTE, 1)));
        settle(&mut good);
        let before = held(&reopen(&mut good.crashed_copy()));
        crash_at_each_step(&good, &before, &name, target + 10);
    }
}

/// Repair `good` with byte `i` of `name` damaged, cut short after each step.
fn crash_at_each_step(good: &FakeDisk, before: &[(u64, u64)], name: &str, i: usize) {
    let mut damaged = good.crashed_copy();
    damaged.files.get_mut(name).unwrap()[i] ^= 0x10;
    settle(&mut damaged);
    let log = reopen(&mut damaged.crashed_copy());
    let repaired = (held(&log), known(&log));
    let ends = [End::Killed, End::PowerLoss, End::LostWrite(0), End::LostWrite(1), End::LostWrite(2)];
    let torn = (0..3).flat_map(|s| [End::LostSector(s), End::OneSector(s)]);
    for end in ends.into_iter().chain(torn) {
        for steps in 0.. {
            let mut disk = damaged.crashed_copy();
            let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
            log.set_boot(1);
            let mut out = Vec::new();
            log.start(Mono(1), &mut out);
            let done = drive_some(&mut log, &mut disk, out, steps);
            match end {
                End::Killed => {}
                End::PowerLoss => disk.crash(),
                End::LostWrite(n) => {
                    disk.crash_without(n);
                }
                End::LostSector(s) => disk.crash_torn(|i| i != s),
                End::OneSector(s) => disk.crash_torn(|i| i == s),
            }
            let log = reopen(&mut disk);
            let at = format!("{} segments, {name} byte {i}, {steps} steps, {end:?}", good.segment_names().len());
            assert!(log.is_cut(), "{at}");
            assert_eq!((held(&log), known(&log)), repaired, "{at}");
            check_cut(log, &mut disk, before, &at);
            if done {
                break;
            }
        }
    }
}

/// The newest record can end in zeros by its format, a few bytes into a
/// sector. Damage in it is no write cut short.
#[test]
fn damage_in_a_newest_record_that_ends_just_behind_a_sector_is_seen() {
    let mut seen = 0;
    for size in 300..900 {
        let mut good = voted(false);
        let mut log = reopen(&mut good);
        persist(&mut log, &mut good, 100, vec![entry(LAST + 1, TERM, size)], None);
        settle(&mut good);
        let name = good.segment_names().pop().unwrap();
        let start = last_record(&good.files[&name]);
        let total = record::HEADER_LEN + record::header(&good.files[&name][start..]).unwrap().len;
        if !(1..=4).contains(&((start + total) % 512)) {
            continue;
        }
        seen += 1;
        for i in (start + record::HEADER_LEN..start + total).step_by(7) {
            let mut disk = good.crashed_copy();
            disk.files.get_mut(&name).unwrap()[i] ^= 0x10;
            settle(&mut disk);
            assert!(reopen(&mut disk).is_cut(), "size {size}, byte {i} of {start}..{}", start + total);
        }
    }
    assert!(seen >= 4, "{seen}");
}

/// Nobody else holds what follows the damage: not cut, on no start.
#[test]
fn the_only_copy_is_never_cut() {
    let good = voted(false);
    for (s, name) in good.segment_names().iter().enumerate() {
        let mut disk = good.crashed_copy();
        disk.files.get_mut(name).unwrap()[40] ^= 0x10;
        let damaged = disk.files.clone();
        for _ in 0..2 {
            let (_, events) = start(&mut disk, 1, true);
            assert!(!recovered(&events), "segment {s}");
            assert!(events.iter().any(|e| matches!(e, LogEvent::Fatal(why) if why.contains("damaged at offset"))), "{events:?}");
            assert_eq!(disk.files, damaged, "nothing changed");
        }
    }
}

/// One segment with writes of up to two sectors, each synced; what it held
/// before the last write and before the one before it.
fn long_writes(only_copy: bool) -> (FakeDisk, String, [usize; 2]) {
    let mut disk = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    log.set_boot(1);
    if only_copy {
        log.set_only_copy();
    }
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    drive(&mut log, &mut disk, out);
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);
    whole(&mut log, &mut disk);
    let mut ends = [0; 2];
    for i in 1..=8 {
        ends = [ends[1], disk.files.values().next().map_or(0, Vec::len)];
        // The entries and the hard state are two records of one write.
        persist(&mut log, &mut disk, i, vec![entry(2 * i - 1, 1, 400), entry(2 * i, 1, 600)], Some(hard(1, 1, 2 * i)));
    }
    settle(&mut disk);
    let name = disk.segment_names()[0].clone();
    (disk, name, [ends[1], ends[0]])
}

/// A power loss leaves any of the last write's sectors out, not only its
/// end: nothing in it was acknowledged, so that is no damage and the only
/// copy starts. Sectors missing in front of it were synced: that is damage.
#[test]
fn a_write_that_lost_some_sectors_is_no_damage() {
    for only_copy in [true, false] {
        let (good, name, [last, before]) = long_writes(only_copy);
        let end = good.files[&name].len();
        for lost in 1..1 << (end.div_ceil(512) - last / 512) {
            let mut disk = good.crashed_copy();
            let file = disk.files.get_mut(&name).unwrap();
            for sector in (last / 512..end.div_ceil(512)).filter(|s| lost >> (s - last / 512) & 1 == 1) {
                file[(sector * 512).max(last)..((sector + 1) * 512).min(end)].fill(0);
            }
            settle(&mut disk);
            let (log, events) = start(&mut disk, 1, only_copy);
            assert!(recovered(&events), "lost {lost:b}: {events:?}");
            assert!(log.last_index().unwrap() >= 14 && !(only_copy && log.is_cut()), "lost {lost:b}");
        }
        let mut disk = good.crashed_copy();
        let sector = before.next_multiple_of(512);
        disk.files.get_mut(&name).unwrap()[sector..sector + 512].fill(0);
        settle(&mut disk);
        let (log, events) = start(&mut disk, 1, only_copy);
        assert_eq!((recovered(&events), log.is_cut()), (!only_copy, !only_copy), "{events:?}");
    }
}

/// The last write lost no sector: its bad record is damage, not a write
/// that stopped half-way.
#[test]
fn a_changed_bit_in_the_last_write_is_damage() {
    for only_copy in [true, false] {
        let (good, name, [last, _]) = long_writes(only_copy);
        let lengths = record::decode_all(&good.files[&name]).unwrap().into_iter().map(|(at, _)| at..at + 4);
        // (A changed length may look like missing sectors.)
        for at in (last..good.files[&name].len()).filter(|at| !lengths.clone().any(|l| l.contains(at))) {
            let mut disk = good.crashed_copy();
            disk.files.get_mut(&name).unwrap()[at] ^= 0x10;
            settle(&mut disk);
            let (log, events) = start(&mut disk, 1, only_copy);
            assert_eq!((recovered(&events), log.is_cut()), (!only_copy, !only_copy), "byte {at} of {last}..: {events:?}");
        }
    }
}

/// Start with a log of one segment, on an engine for three voters.
fn reopen_long(disk: &mut FakeDisk) -> RaftLog {
    let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, disk, out)));
    log
}

/// The group's engine is to have three voters from now on, and says no longer
/// that this is the only copy. It is one until there is another: the log knows
/// it, whichever of its segments is damaged. A write cut short is no damage.
#[test]
fn a_log_made_for_one_voter_is_not_cut_while_it_has_one() {
    let (good, name, [last, before]) = long_writes(true);
    let mut whole = good.crashed_copy();
    let mut log = reopen_long(&mut whole);
    // Written since, and as well known to be on the disk.
    for i in 17..=20 {
        persist(&mut log, &mut whole, i, vec![entry(i, 1, 600)], Some(hard(1, 1, i)));
    }
    settle(&mut whole);
    let synced_since = record::decode_all(&whole.files[&name]).unwrap().iter().rev().filter(|(_, r)| matches!(r, Record::Entries { .. })).nth(1).unwrap().0;
    for (disk, at) in [(&good, 40), (&good, before + 20), (&good, last - 5), (&whole, last + 20), (&whole, synced_since + 20)] {
        let mut disk = disk.crashed_copy();
        disk.files.get_mut(&name).unwrap()[at] ^= 0x10;
        let damaged = disk.files.clone();
        let (_, events) = start(&mut disk, 1, false);
        assert!(events.iter().any(|e| matches!(e, LogEvent::Fatal(why) if why.contains("nobody else"))), "byte {at}: {events:?}");
        assert_eq!(disk.files, damaged, "byte {at}: nothing changed");
    }
    let mut torn = good.crashed_copy();
    let sector = last.next_multiple_of(512);
    torn.files.get_mut(&name).unwrap()[sector..sector + 512].fill(0);
    assert!(!reopen(&mut torn).is_cut());
}

/// The same log, and a power loss takes only the end of the last record, as few
/// bytes as there may be in its last sector.
#[test]
fn a_log_made_for_one_voter_starts_after_a_write_lost_its_last_bytes() {
    let (good, name, _) = long_writes(true);
    let after = |file: &[u8], start: usize| start + record::HEADER_LEN + record::header(&file[start..]).unwrap().len;
    let mut seen = 0;
    for size in 300..900 {
        let mut torn = good.crashed_copy();
        let mut log = reopen_long(&mut torn);
        let start = after(&torn.files[&name], last_record(&torn.files[&name]));
        persist(&mut log, &mut torn, 9, vec![entry(17, 1, size)], None);
        settle(&mut torn);
        let file = torn.files.get_mut(&name).unwrap();
        let end = after(file, start);
        file[end..].fill(0);
        let lost = &mut file[end - end % 512..end];
        // (A record may end in zeros by its format.)
        if !(1..=20).contains(&lost.len()) || lost.iter().all(|b| *b == 0) {
            continue;
        }
        seen += 1;
        lost.fill(0);
        let log = reopen_long(&mut torn);
        assert_eq!((log.last_index(), log.is_cut()), (Ok(16), false), "{} bytes", end % 512);
    }
    assert!(seen >= 15, "{seen}");
}

/// A new segment names the only copy before it holds a write: the older ones,
/// which did, may be gone.
#[test]
fn a_new_segment_says_that_it_is_the_only_copy() {
    let mut disk = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
    log.set_only_copy();
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    drive(&mut log, &mut disk, out);
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);
    for i in 1..=12 {
        persist(&mut log, &mut disk, i, vec![entry(i, 1, 60)], Some(hard(1, 1, i)));
    }
    settle(&mut disk);
    let names = disk.segment_names();
    assert!(names.len() > 2);
    for name in names {
        // With the writes behind the damaged one, and with nothing there yet.
        for more in [true, false] {
            let mut alone = disk.crashed_copy();
            alone.files.retain(|n, _| *n == name);
            settle(&mut alone);
            let bytes = alone.files.get_mut(&name).unwrap();
            let first_write = record::decode_all(bytes).unwrap().iter().find(|(_, r)| matches!(r, Record::Entries { .. })).unwrap().0;
            if !more {
                let end = first_write + record::HEADER_LEN + record::header(&bytes[first_write..]).unwrap().len;
                bytes[end..].fill(0);
            }
            bytes[first_write + 20] ^= 0x10;
            assert!(!recovered(&start(&mut alone, 1, false).1), "{name}, more {more}");
        }
    }
}

/// The group got more voters since: they have what the damage took, and the
/// log is cut as any other. Only records behind the damage may say so, also in
/// the segment after it, if nothing behind it can be read in its own.
#[test]
fn a_log_made_for_one_voter_is_cut_once_there_are_more() {
    for joint in [false, true] {
        let (mut disk, name, _) = long_writes(true);
        let mut log = reopen_long(&mut disk);
        let outgoing = if joint { vec![1] } else { vec![] };
        let mut out = Vec::new();
        log.set_conf_state(LogIndex(16), ConfState { voters: vec![1, 2], voters_outgoing: outgoing, ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        let grown = disk.files[&name].len();
        for i in 17..=20 {
            persist(&mut log, &mut disk, i, vec![entry(i, 1, 600)], Some(hard(1, 1, i)));
        }
        settle(&mut disk);
        let names = disk.segment_names();
        assert_eq!(names.len(), 2, "the first segment says that it is the only copy");
        let notes = |disk: &FakeDisk, name: &String| record::decode_all(&disk.files[name]).unwrap().iter().filter(|(_, r)| matches!(r, Record::Synced(_))).count();
        assert_eq!(notes(&disk, &names[1]), 0);
        for (at, to) in [(40, 41), (grown - 100, grown - 99), (40, grown), (grown - 100, grown), (grown - 20, grown)] {
            let mut disk = disk.crashed_copy();
            disk.files.get_mut(&name).unwrap()[at..to].iter_mut().for_each(|b| *b ^= 0x10);
            settle(&mut disk);
            let mut log = reopen_long(&mut disk);
            assert!(log.is_cut(), "bytes {at} to {to}");
            // It stays so, whatever is damaged next.
            let end = disk.files[&name].iter().rposition(|b| *b != 0).unwrap();
            log.close(&mut Vec::new());
            settle(&mut disk);
            assert!(reopen_long(&mut disk).is_cut());
            disk.files.get_mut(&name).unwrap()[end] ^= 0x10;
            settle(&mut disk);
            assert!(reopen_long(&mut disk).is_cut(), "bytes {at} to {to}, and the mark");
        }
    }
}

/// An entry's data can hold the bytes of a record: a term far above the
/// log's own is not believed.
#[test]
fn a_record_inside_an_entry_does_not_raise_the_term_for_good() {
    let mut disk = voted(false);
    let mut log = reopen(&mut disk);
    let fake = segment_bytes(&[Record::HardState(hard(u64::MAX - 1, 2, 0))]);
    let mut e = entry(LAST + 1, TERM, 0);
    e.data = fake.into();
    persist(&mut log, &mut disk, 1, vec![e], None);
    persist(&mut log, &mut disk, 2, Vec::new(), Some(hard(TERM, VOTE, LAST + 1)));
    let name = disk.segment_names().last().unwrap().clone();
    let at = record::decode_all(&disk.files[&name]).unwrap().iter().find_map(|(at, r)| matches!(r, Record::Entries { first, .. } if *first == LAST + 1).then_some(*at)).unwrap();
    // Its length is damaged, so what follows is searched byte by byte.
    disk.files.get_mut(&name).unwrap()[at] ^= 0x10;
    let log = reopen(&mut disk);
    assert!(log.is_cut());
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (TERM, VOTE));
}

/// Disk damage destroying a tail `HardState` vote record after an earlier
/// `HardState { term: T, vote: 0 }` (with nothing valid behind the damage,
/// or only `{ term: T, vote: 0 }` behind an earlier damaged record) must
/// mark the vote as `VOTE_LOST`, never leaving `vote == 0` open to double-vote.
#[test]
fn damage_destroying_a_tail_vote_after_open_hard_state_sets_vote_lost() {
    let mut base = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut base, out)));
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut base, out);
    whole(&mut log, &mut base);
    persist(&mut log, &mut base, 1, vec![entry(1, 5, 4200)], Some(hard(5, 1, 1)));
    // Became follower in term 6 before voting (in block 1, >= 4096), then
    // granted vote to peer 2 in a later 4 KiB block (>= 8192) so an EIO on
    // the tail block leaves `HardState { term: 6, vote: 0 }` readable.
    persist(&mut log, &mut base, 2, Vec::new(), Some(hard(6, 0, 1)));
    persist(&mut log, &mut base, 3, vec![entry(2, 5, 4000)], None);
    persist(&mut log, &mut base, 4, Vec::new(), Some(hard(6, 2, 1)));
    settle(&mut base);
    let name = base.segment_names().pop().unwrap();
    let tail_start = last_record(&base.files[&name]);
    let end = base.files[&name].len();
    assert!(tail_start >= 8192, "tail vote record must sit in its own 4 KiB block: {tail_start}");

    // 1. Bitflip inside the tail vote record (`rec.behind == (0, 0)`).
    let mut bitflip = base.crashed_copy();
    bitflip.files.get_mut(&name).unwrap()[tail_start + record::HEADER_LEN] ^= 0x10;
    settle(&mut bitflip);
    let log = reopen_long(&mut bitflip);
    assert!(log.is_cut());
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (6, crate::VOTE_LOST));
    bitflip.crash();
    let log2 = reopen_long(&mut bitflip);
    assert_eq!((hard_state(&log2).term, hard_state(&log2).vote), (6, crate::VOTE_LOST));

    // 2. Unreadable block (EIO) covering the tail vote record.
    let mut eio = base.crashed_copy();
    eio.unreadable = Some((name.clone(), tail_start as u64..end as u64));
    let log = reopen_long(&mut eio);
    assert!(log.is_cut());
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (6, crate::VOTE_LOST));

    // 3. `HardState { term: 6, vote: 0 }` behind an earlier damaged record,
    //    followed by a damaged vote record in term 6 (`rec.behind == (6, 0)`).
    let mut behind_open = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut behind_open, out)));
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut behind_open, out);
    whole(&mut log, &mut behind_open);
    persist(&mut log, &mut behind_open, 1, vec![entry(1, 5, 60)], Some(hard(5, 1, 1)));
    persist(&mut log, &mut behind_open, 2, vec![entry(2, 5, 60)], None);
    persist(&mut log, &mut behind_open, 3, Vec::new(), Some(hard(6, 0, 1)));
    persist(&mut log, &mut behind_open, 4, Vec::new(), Some(hard(6, 2, 1)));
    settle(&mut behind_open);
    let name2 = behind_open.segment_names().pop().unwrap();
    let recs = record::decode_all(&behind_open.files[&name2]).unwrap();
    let e2_at = recs.iter().find_map(|(at, r)| matches!(r, Record::Entries { first, .. } if *first == 2).then_some(*at)).unwrap();
    let tail2 = recs.last().unwrap().0;
    behind_open.files.get_mut(&name2).unwrap()[e2_at + record::HEADER_LEN] ^= 0x10;
    behind_open.files.get_mut(&name2).unwrap()[tail2 + record::HEADER_LEN] ^= 0x10;
    settle(&mut behind_open);
    let log = reopen_long(&mut behind_open);
    assert!(log.is_cut());
    assert_eq!((hard_state(&log).term, hard_state(&log).vote), (6, crate::VOTE_LOST));
}

/// A torn sector write during `RaftLog::cut`'s in-place `Mark` must not
/// resurrect `vote == 0` when `cut` closes an open vote (`0 -> VOTE_LOST`)
/// after disk damage destroys the tail vote record.
#[test]
fn a_torn_mark_never_reopens_vote_when_cut_closes_open_vote() {
    let align = 479usize;
    let mut good = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut good, out)));
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut good, out);
    whole(&mut log, &mut good);
    persist(&mut log, &mut good, 1, vec![entry(1, 5, 10)], Some(hard(5, 1, 1)));
    let name = good.segment_names().pop().unwrap();
    let len0 = good.files[&name].len();
    let hs_len = segment_bytes(&[Record::HardState(hard(6, 0, 1))]).len();
    let min_after = len0 + record::entries_len(&[entry(2, 5, 0)]) + hs_len;
    let rem = min_after % 512;
    let target = if rem <= align { min_after + (align - rem) } else { min_after + (512 - rem) + align };
    let pad = target - min_after;
    persist(&mut log, &mut good, 2, vec![entry(2, 5, pad)], Some(hard(6, 0, 1)));
    assert_eq!(good.files[&name].len(), target);
    assert_eq!(target % 512, align);
    // Tail vote record (33 B) ends right at the 512-byte sector boundary.
    persist(&mut log, &mut good, 3, Vec::new(), Some(hard(6, 2, 1)));
    assert_eq!(good.files[&name].len(), target + hs_len);
    settle(&mut good);

    let mut damaged = good.crashed_copy();
    damaged.files.get_mut(&name).unwrap()[target + record::HEADER_LEN] ^= 0x10;
    settle(&mut damaged);

    let ends = [End::PowerLoss, End::LostSector(0), End::LostSector(1), End::OneSector(0), End::OneSector(1)];
    for end in ends {
        for steps in 0.. {
            let mut disk = damaged.crashed_copy();
            let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
            log.set_boot(1);
            let mut out = Vec::new();
            log.start(Mono(1), &mut out);
            let done = drive_some(&mut log, &mut disk, out, steps);
            match end {
                End::PowerLoss => disk.crash(),
                End::LostSector(s) => disk.crash_torn(|i| i != s),
                End::OneSector(s) => disk.crash_torn(|i| i == s),
                _ => {}
            }
            let reopened = reopen_long(&mut disk);
            let hs = hard_state(&reopened);
            assert!(reopened.is_cut(), "step {steps}, {end:?}");
            assert_eq!((hs.term, hs.vote), (6, crate::VOTE_LOST), "step {steps}, {end:?}: vote reopened");
            if done {
                break;
            }
        }
    }
}

/// A torn sector write during `RaftLog::cut`'s `short_header` `Mark` on a
/// non-first segment must not overwrite the damage before `Boot(BOOT_CUT)`
/// lands and silently clear `is_cut()`.
#[test]
fn a_torn_short_header_mark_never_clears_is_cut() {
    let mut good = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut good, out)));
    let mut out = Vec::new();
    // 43 voters makes Segment 2's header before `Boot` end at byte 453,
    // followed by `Boot` (18 B) and one empty entry (41 B) = 512 B exact.
    let big_voters: Vec<u64> = (1..=43).collect();
    log.bootstrap(0, ConfState { voters: big_voters.clone(), ..ConfState::default() }, &mut out);
    drive(&mut log, &mut good, out);
    whole(&mut log, &mut good);
    persist(&mut log, &mut good, 1, vec![entry(1, 5, 200)], Some(hard(5, 1, 1)));
    log.set_applied(LogIndex(1));
    persist(&mut log, &mut good, 2, vec![entry(2, 5, 0)], None);
    settle(&mut good);

    let names = good.segment_names();
    assert_eq!(names.len(), 2);
    let seg2 = names[1].clone();
    assert_eq!(good.files[&seg2].len(), 512);
    let recs = record::decode_all(&good.files[&seg2]).unwrap();
    let boot_at = recs.iter().find_map(|(at, r)| matches!(r, Record::Boot { .. }).then_some(*at)).unwrap();
    let entry_at = recs.iter().find_map(|(at, r)| matches!(r, Record::Entries { .. }).then_some(*at)).unwrap();
    assert_eq!(boot_at, 453);

    // Corrupt `Boot` and the tail entry so `rec.short_header == true` and
    // `rec.behind == (0, 0)` (`raised == false`).
    let mut damaged = good.crashed_copy();
    damaged.files.get_mut(&seg2).unwrap()[boot_at + record::HEADER_LEN] ^= 0x10;
    damaged.files.get_mut(&seg2).unwrap()[entry_at + record::HEADER_LEN] ^= 0x10;
    settle(&mut damaged);

    let ends = [End::PowerLoss, End::LostSector(0), End::LostSector(1), End::OneSector(0), End::OneSector(1)];
    for end in ends {
        for steps in 0.. {
            let mut disk = damaged.crashed_copy();
            let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
            log.set_boot(1);
            let mut out = Vec::new();
            log.start(Mono(1), &mut out);
            let done = drive_some(&mut log, &mut disk, out, steps);
            match end {
                End::PowerLoss => disk.crash(),
                End::LostSector(s) => disk.crash_torn(|i| i != s),
                End::OneSector(s) => disk.crash_torn(|i| i == s),
                _ => {}
            }
            let reopened = reopen(&mut disk);
            assert!(reopened.is_cut(), "step {steps}, {end:?}: is_cut() cleared");
            assert!(reopened.may_lack_writes(), "step {steps}, {end:?}");
            assert_eq!(known(&reopened), big_voters, "step {steps}, {end:?}");
            if done {
                break;
            }
        }
    }
}

/// Recovery that replays `Record::Lower` (requiring a `ReadJob::reload` from
/// disk into `RamTail`) AND detects tail damage (`RaftLog::cut`) must finish
/// repairing the segment before issuing the reload read, never emitting
/// `LogEvent::Fatal` from a short read or corrupt un-repaired tail.
#[test]
fn recovery_reload_after_lower_and_tail_damage_waits_for_cut_repair() {
    let small = plinth_core::config::Tune { log_segment_bytes: 1 << 20, log_ram_bytes: 1024, ..plinth_core::config::Tune::default() };
    for long_tail in [false, true] {
        let mut disk = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &small, true);
        log.set_boot(1);
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        assert!(recovered(&drive(&mut log, &mut disk, out)));
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        whole(&mut log, &mut disk);
        persist(&mut log, &mut disk, 1, entries(1, 45, 2, 100), Some(hard(2, 1, 45)));
        log.set_applied(LogIndex(45));
        persist(&mut log, &mut disk, 2, entries(46, 50, 2, 100), Some(hard(2, 1, 50)));
        log.set_applied(LogIndex(50));
        let mut out = Vec::new();
        log.lower_floors(LogIndex(10), &mut out);
        drive(&mut log, &mut disk, out);
        persist(&mut log, &mut disk, 3, Vec::new(), Some(hard(2, 1, 10)));
        if long_tail {
            // Tail record longer than the 51-byte cut mark (triggers bad CRC if read before Mark).
            persist(&mut log, &mut disk, 4, vec![entry(51, 2, 100)], None);
        } else {
            // Tail record shorter than the 51-byte cut mark (triggers short read if read before Mark).
            persist(&mut log, &mut disk, 4, Vec::new(), Some(hard(3, 2, 10)));
        }
        settle(&mut disk);

        let name = disk.segment_names().pop().unwrap();
        let tail = last_record(&disk.files[&name]);
        disk.files.get_mut(&name).unwrap()[tail + record::HEADER_LEN] ^= 0x10;
        settle(&mut disk);

        let mut reopened = RaftLog::new(GROUP, &small, true);
        reopened.set_boot(1);
        let mut out = Vec::new();
        reopened.start(Mono(1), &mut out);
        let ev = drive(&mut reopened, &mut disk, out);
        assert!(recovered(&ev), "long_tail={long_tail}: {ev:?}");
        assert!(!fatal(&ev), "long_tail={long_tail}: {ev:?}");
        assert!(reopened.is_cut(), "long_tail={long_tail}");
        assert_eq!(reopened.applied(), LogIndex(10), "long_tail={long_tail}");
        assert_eq!(reopened.last_index().unwrap(), 50, "long_tail={long_tail}");
        let got = reopened.entries(11, 51, None, raft::GetEntriesContext::empty(false)).expect("reloaded into RamTail");
        assert_eq!(got, entries(11, 50, 2, 100), "long_tail={long_tail}");
    }
}

/// A torn sector write during `RaftLog::cut`'s `Step::Mark` when
/// `end = offset + mark.len()` lands on a 512-byte sector boundary must not
/// land valid `mark` without `STOP` and expose an intact post-damage record
/// at `end` (which would cause `LogEvent::Fatal` on gap/commit mismatch or
/// silently resurrect post-damage records).
#[test]
fn a_torn_mark_at_sector_boundary_never_exposes_old_record_after_mark() {
    for next_is_entry in [true, false] {
        let mut good = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
        log.set_boot(1);
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        assert!(recovered(&drive(&mut log, &mut good, out)));
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1, 2, 3], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut good, out);
        whole(&mut log, &mut good);
        persist(&mut log, &mut good, 1, vec![entry(1, 5, 10)], Some(hard(5, 1, 1)));
        let name = good.segment_names().pop().unwrap();
        let len0 = good.files[&name].len();
        let mark_len = segment_bytes(&[Record::Boot { boot: u64::MAX, synced: false }, Record::HardState(hard(5, 1, 2))]).len();
        assert_eq!(mark_len, 51);
        let hs_len = segment_bytes(&[Record::HardState(hard(5, 1, 2))]).len();
        let min_after = len0 + record::entries_len(&[entry(2, 5, 0)]) + hs_len;
        let align = 512 - mark_len;
        let rem = min_after % 512;
        let target = if rem <= align { min_after + (align - rem) } else { min_after + (512 - rem) + align };
        let pad = target - min_after;
        persist(&mut log, &mut good, 2, vec![entry(2, 5, pad)], Some(hard(5, 1, 2)));
        assert_eq!(good.files[&name].len(), target);
        assert_eq!(target % 512, align);
        // Entry 3 occupies exactly 51 bytes (`[target..target + 51)`), ending
        // on the exact 512-byte sector boundary where `STOP` starts.
        persist(&mut log, &mut good, 3, vec![entry(3, 5, 10)], None);
        assert_eq!(good.files[&name].len(), target + mark_len);
        assert_eq!(good.files[&name].len() % 512, 0);
        // Intact post-damage record starting right at `target + mark_len` (sector boundary).
        if next_is_entry {
            persist(&mut log, &mut good, 4, vec![entry(4, 5, 10)], None);
        } else {
            persist(&mut log, &mut good, 4, Vec::new(), Some(hard(5, 1, 3)));
        }
        settle(&mut good);

        let mut damaged = good.crashed_copy();
        damaged.files.get_mut(&name).unwrap()[target + record::HEADER_LEN] ^= 0x10;
        settle(&mut damaged);

        let expected_vote = if next_is_entry { crate::VOTE_LOST } else { 1 };
        let ends = [End::PowerLoss, End::LostSector(0), End::LostSector(1), End::OneSector(0), End::OneSector(1)];
        for end in ends {
            for steps in 0.. {
                let mut disk = damaged.crashed_copy();
                let mut log = RaftLog::new(GROUP, &tune(64 << 10), true);
                log.set_boot(1);
                let mut out = Vec::new();
                log.start(Mono(1), &mut out);
                let done = drive_some(&mut log, &mut disk, out, steps);
                match end {
                    End::PowerLoss => disk.crash(),
                    End::LostSector(s) => disk.crash_torn(|i| i != s),
                    End::OneSector(s) => disk.crash_torn(|i| i == s),
                    _ => {}
                }
                let mut reopened = RaftLog::new(GROUP, &tune(64 << 10), true);
                reopened.set_boot(1);
                let mut out = Vec::new();
                reopened.start(Mono(1), &mut out);
                let events = drive(&mut reopened, &mut disk, out);
                assert!(recovered(&events), "next_is_entry={next_is_entry}, step {steps}, {end:?}: {events:?}");
                assert!(!fatal(&events), "next_is_entry={next_is_entry}, step {steps}, {end:?}: {events:?}");
                assert!(reopened.is_cut(), "next_is_entry={next_is_entry}, step {steps}, {end:?}");
                assert_eq!(reopened.last_index().unwrap(), 2, "next_is_entry={next_is_entry}, step {steps}, {end:?}");
                let hs = hard_state(&reopened);
                assert_eq!(
                    (hs.term, hs.vote, hs.commit),
                    (5, expected_vote, 2),
                    "next_is_entry={next_is_entry}, step {steps}, {end:?}",
                );
                if done {
                    break;
                }
            }
        }
    }
}

/// After a group that started as one voter (`Record::Synced` in segment 1)
/// grows to multiple voters and segment 1 is later cut at damage (dropping
/// later segments), `RaftLog::cut` must not leave segment 1 — still carrying
/// `Record::Synced` — as the sole segment on disk. Otherwise a second fault
/// in segment 1 hiding `Boot(BOOT_CUT)` flips `was_only_copy` back to true
/// and bricks restarts with `LogEvent::Fatal` (sim grow seed 821605127).
#[test]
fn a_cut_grown_segment_survives_second_damage_covering_the_cut_mark() {
    // Sub-case 1: entries survive before the first cut (`last >= seg`).
    let (mut disk, name, _) = long_writes(true);
    let mut log = reopen_long(&mut disk);
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(16), ConfState { voters: vec![1, 2], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);
    let grown = disk.files[&name].len();
    for i in 17..=20 {
        persist(&mut log, &mut disk, i, vec![entry(i, 1, 600)], Some(hard(1, 1, i)));
    }
    settle(&mut disk);
    assert_eq!(disk.segment_names().len(), 2);

    // First fault: damage near the tail of segment 1 (> 4096 bytes) so `cut`
    // drops segment 2 and writes `Boot(BOOT_CUT)` inside segment 1.
    let mut cut1 = disk.crashed_copy();
    cut1.files.get_mut(&name).unwrap()[grown - 100] ^= 0x10;
    settle(&mut cut1);
    let mut log1 = reopen_long(&mut cut1);
    assert!(log1.is_cut());
    log1.close(&mut Vec::new());
    settle(&mut cut1);

    // Second fault (a): unreadable 4 KiB block covering the cut mark in seg 1.
    let cut_end = cut1.files[&name].iter().rposition(|b| *b != 0).unwrap() as u64;
    let block = (cut_end / 4096) * 4096;
    assert!(block >= 4096, "cut mark should lie past block 0 (got {cut_end})");
    let mut unread = cut1.crashed_copy();
    unread.unreadable = Some((name.clone(), block..block + 4096));
    let mut log2 = RaftLog::new(GROUP, &tune(1 << 20), true);
    log2.set_boot(1);
    let mut out = Vec::new();
    log2.start(Mono(1), &mut out);
    let ev = drive(&mut log2, &mut unread, out);
    assert!(recovered(&ev) && !fatal(&ev), "unreadable cut mark must not brick: {ev:?}");
    assert!(log2.is_cut());

    // Second fault (b): zeroing an earlier sector in seg 1 after `Record::Synced(0)`
    // (still hiding `Boot(BOOT_CUT)` in seg 1) must also recover cleanly.
    let mut zeroed = cut1.crashed_copy();
    zeroed.files.get_mut(&name).unwrap()[1536..2048].fill(0);
    settle(&mut zeroed);
    let mut log3 = RaftLog::new(GROUP, &tune(1 << 20), true);
    log3.set_boot(1);
    let mut out = Vec::new();
    log3.start(Mono(1), &mut out);
    let ev3 = drive(&mut log3, &mut zeroed, out);
    assert!(recovered(&ev3) && !fatal(&ev3), "zeroed earlier sector must not brick: {ev3:?}");
    assert!(log3.is_cut());

    // Sub-case 2: first fault cuts segment 1 right after its initial header
    // (after `Synced(0)` and `Boot`, before entry 1, so `last == 0 < seg 1`).
    let first_entry = record::decode_all(&disk.files[&name])
        .unwrap()
        .iter()
        .find(|(_, r)| matches!(r, Record::Entries { .. }))
        .unwrap()
        .0;
    let mut cut_zero = disk.crashed_copy();
    cut_zero.files.get_mut(&name).unwrap()[first_entry + record::HEADER_LEN] ^= 0x10;
    settle(&mut cut_zero);
    let mut log4 = reopen_long(&mut cut_zero);
    assert!(log4.is_cut());
    assert_eq!(log4.last_index().unwrap(), 0);
    log4.close(&mut Vec::new());
    settle(&mut cut_zero);
    // Corrupting the cut mark's `Boot(BOOT_CUT)` at the end of seg 1 must still
    // not flip `was_only_copy` back to true because `Synced(0)` was removed from seg 1.
    let end = cut_zero.files[&name].iter().rposition(|b| *b != 0).unwrap();
    cut_zero.files.get_mut(&name).unwrap()[end] ^= 0x10;
    settle(&mut cut_zero);
    let mut log5 = RaftLog::new(GROUP, &tune(1 << 20), true);
    log5.set_boot(1);
    let mut out = Vec::new();
    log5.start(Mono(1), &mut out);
    let ev5 = drive(&mut log5, &mut cut_zero, out);
    assert!(recovered(&ev5) && !fatal(&ev5), "zero-entry cut seg 1 must not retain Synced(0): {ev5:?}");
    assert!(log5.is_cut());
}

/// Cutting a grown segment that still carries `Record::Synced` (`segment_says_so`)
/// after a divergent overwrite lowered `state.last` below `seg.name` must NOT
/// rewrite `seg` from offset 0: doing so erases the overwriting `Entries` record
/// stored in `seg`, leaves stale `state.points` past `seg.written` (causing
/// `LogEvent::Fatal` on disk read), and breaks `BEGIN` continuity with the
/// preceding segment on the next restart.
#[test]
fn cut_of_grown_segment_with_divergent_overwrite_preserves_entries_and_points() {
    // 1. Start as a 1-voter only-copy group and roll into a second segment
    //    that still carries `Record::Synced(0)`.
    let mut disk = FakeDisk::default();
    let mut log = RaftLog::new(GROUP, &tune(SEGMENT), true);
    log.set_boot(1);
    log.set_only_copy();
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    assert!(recovered(&drive(&mut log, &mut disk, out)));
    let mut out = Vec::new();
    log.bootstrap(0, ConfState { voters: vec![1], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);

    let mut next = 1u64;
    while disk.segment_names().len() < 2 {
        let commit = next.saturating_sub(2);
        persist(&mut log, &mut disk, next, vec![entry(next, 1, 60)], Some(hard(1, 1, commit)));
        next += 1;
    }
    let seg2_idx = next - 1;
    let overwritten = seg2_idx - 1;
    assert!(overwritten >= 2, "expected multiple entries in seg 1 before rolling to {seg2_idx}");
    let seg2_name = disk.segment_names().pop().unwrap();
    log.close(&mut Vec::new());
    settle(&mut disk);

    // 2. Reopen as a 3-voter engine (no `set_only_copy`), grow to 2 voters
    //    inside `seg2`, then apply a divergent overwrite at `overwritten < seg2_idx`
    //    (written directly into `seg2`, lowering `state.last` below `seg2_idx`).
    let mut log = reopen(&mut disk);
    let mut out = Vec::new();
    log.set_conf_state(LogIndex(overwritten - 1), ConfState { voters: vec![1, 2], ..ConfState::default() }, &mut out);
    drive(&mut log, &mut disk, out);

    let mut ov = entry(overwritten, 2, 60);
    ov.data = vec![0xAB; 60].into();
    persist(&mut log, &mut disk, 100, vec![ov.clone()], Some(hard(2, 2, overwritten)));
    log.set_applied(LogIndex(overwritten));
    // Trailing record in `seg2` after the overwrite + `Applied`.
    persist(&mut log, &mut disk, 101, Vec::new(), Some(hard(3, 2, overwritten)));
    log.close(&mut Vec::new());
    settle(&mut disk);

    // 3. Corrupt only the trailing `HardState` record in `seg2`.
    let tail = last_record(&disk.files[&seg2_name]);
    disk.files.get_mut(&seg2_name).unwrap()[tail + record::HEADER_LEN] ^= 0x10;
    settle(&mut disk);

    // 4. Recover with `log_ram_bytes: 0` so `overwritten` is evicted and
    //    `read_committed` reads it from disk via `state.points`.
    let zero_ram = plinth_core::config::Tune { log_segment_bytes: SEGMENT, log_ram_bytes: 0, ..plinth_core::config::Tune::default() };
    let mut log = RaftLog::new(GROUP, &zero_ram, true);
    log.set_boot(1);
    let mut out = Vec::new();
    log.start(Mono(1), &mut out);
    let ev = drive(&mut log, &mut disk, out);
    assert!(recovered(&ev) && !fatal(&ev), "recovery failed: {ev:?}");
    assert!(log.is_cut());
    assert_eq!(log.last_index().unwrap(), overwritten);
    assert_eq!(log.term(overwritten).unwrap(), 2);

    let mut out = Vec::new();
    log.read_committed(1, LogIndex(overwritten), LogIndex(overwritten + 1), 1 << 20, &mut out);
    let read_ev = drive(&mut log, &mut disk, out);
    assert!(!fatal(&read_ev), "disk read after cut emitted Fatal: {read_ev:?}");
    let got = read_ev
        .iter()
        .find_map(|e| match e {
            LogEvent::ReadDone { request: 1, entries } => Some(entries.clone()),
            _ => None,
        })
        .expect("ReadDone for overwritten entry");
    assert_eq!(got, vec![ov.clone()]);
    log.close(&mut Vec::new());
    settle(&mut disk);

    // 5. A clean restart must keep `seg2` continuous and still serve the
    //    overwritten term-2 entry (not drop `seg2` and revert to term 1).
    let mut log2 = RaftLog::new(GROUP, &zero_ram, true);
    log2.set_boot(1);
    let mut out = Vec::new();
    log2.start(Mono(1), &mut out);
    let ev2 = drive(&mut log2, &mut disk, out);
    assert!(recovered(&ev2) && !fatal(&ev2), "second recovery failed: {ev2:?}");
    assert!(log2.damage().is_none(), "second recovery saw segment discontinuity: {:?}", log2.damage());
    assert_eq!(log2.last_index().unwrap(), overwritten);
    assert_eq!(log2.term(overwritten).unwrap(), 2);
    let mut out = Vec::new();
    log2.read_committed(2, LogIndex(overwritten), LogIndex(overwritten + 1), 1 << 20, &mut out);
    let read_ev2 = drive(&mut log2, &mut disk, out);
    assert!(!fatal(&read_ev2), "disk read on restart emitted Fatal: {read_ev2:?}");
    let got2 = read_ev2
        .iter()
        .find_map(|e| match e {
            LogEvent::ReadDone { request: 2, entries } => Some(entries.clone()),
            _ => None,
        })
        .expect("ReadDone on restart");
    assert_eq!(got2, vec![ov]);
}

/// A torn-sector crash (`End::LostSector(0)`) during `Step::Zero` after
/// `RaftLog::cut` may leave `STOP` and an earlier pre-cut `Record::Synced` in
/// sector 0 while later sectors containing `Conf([1, 2])` and `backup` land as
/// zeros. Restarting must never let that stale pre-cut `Record::Synced` flip
/// `was_only_copy` back to `true` and brick the log with `LogEvent::Fatal`.
#[test]
fn torn_zero_fill_after_cut_never_flips_behind_only_copy_to_fatal() {
    let ends = [End::PowerLoss, End::LostSector(0), End::LostSector(1), End::OneSector(0), End::OneSector(1)];
    let check_matrix = |label: &str, damaged: &FakeDisk| {
        for end in ends {
            for steps in 0.. {
                let mut disk = damaged.crashed_copy();
                let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
                log.set_boot(1);
                let mut out = Vec::new();
                log.start(Mono(1), &mut out);
                let done = drive_some(&mut log, &mut disk, out, steps);
                match end {
                    End::PowerLoss => disk.crash(),
                    End::LostSector(s) => disk.crash_torn(|i| i != s),
                    End::OneSector(s) => disk.crash_torn(|i| i == s),
                    _ => {}
                }
                let mut reopened = RaftLog::new(GROUP, &tune(1 << 20), true);
                reopened.set_boot(1);
                let mut out = Vec::new();
                reopened.start(Mono(1), &mut out);
                let ev = drive(&mut reopened, &mut disk, out);
                assert!(recovered(&ev) && !fatal(&ev), "{label}, step {steps}, {end:?}: {ev:?}");
                assert!(reopened.is_cut(), "{label}, step {steps}, {end:?}");
                if done {
                    break;
                }
            }
        }
    };

    // Sub-case A: `offset = 0` rewrite path (damage before entry 1, `backup` at `save`).
    {
        let mut disk = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
        log.set_boot(1);
        log.set_only_copy();
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        assert!(recovered(&drive(&mut log, &mut disk, out)));
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        // Second synced write appends `Record::Synced(135)` still inside sector 0 (`< 512`).
        persist(&mut log, &mut disk, 1, Vec::new(), Some(hard(1, 1, 0)));
        // Entry 1 pushes the log past sector 0 so `Conf([1, 2])` lands in sector 1 (`>= 512`).
        persist(&mut log, &mut disk, 2, vec![entry(1, 1, 400)], Some(hard(1, 1, 1)));
        log.close(&mut Vec::new());
        settle(&mut disk);

        let mut log = reopen_long(&mut disk);
        let mut out = Vec::new();
        log.set_conf_state(LogIndex(1), ConfState { voters: vec![1, 2], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        log.close(&mut Vec::new());
        settle(&mut disk);

        let name = disk.segment_names().pop().unwrap();
        let recs = record::decode_all(&disk.files[&name]).unwrap();
        let synced_offsets: Vec<usize> = recs.iter().filter_map(|(at, r)| matches!(r, Record::Synced(_)).then_some(*at)).collect();
        assert!(synced_offsets.len() >= 2 && synced_offsets[1] + 17 < 512, "expected second Synced in sector 0: {synced_offsets:?}");
        let conf_at = recs
            .iter()
            .rev()
            .find_map(|(at, r)| matches!(r, Record::Conf { conf, .. } if conf.voters.len() == 2).then_some(*at))
            .unwrap();
        assert!(conf_at >= 512, "expected 2-voter Conf past sector 0 (at {conf_at})");
        let first_entry = recs.iter().find_map(|(at, r)| matches!(r, Record::Entries { .. }).then_some(*at)).unwrap();

        let mut damaged = disk.crashed_copy();
        damaged.files.get_mut(&name).unwrap()[first_entry + record::HEADER_LEN] ^= 0x10;
        settle(&mut damaged);
        check_matrix("offset=0 rewrite", &damaged);
    }

    // Sub-case B: `offset > 0` path without `backup` (`!raised && !short_header && !straddles`),
    // where `Mark + STOP` and a pre-cut `Record::Synced` share sector 0 while `Conf([1, 2])` is in sector 1.
    {
        let mut disk = FakeDisk::default();
        let mut log = RaftLog::new(GROUP, &tune(1 << 20), true);
        log.set_boot(1);
        log.set_only_copy();
        let mut out = Vec::new();
        log.start(Mono(1), &mut out);
        assert!(recovered(&drive(&mut log, &mut disk, out)));
        let mut out = Vec::new();
        log.bootstrap(0, ConfState { voters: vec![1], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        persist(&mut log, &mut disk, 1, vec![entry(1, 1, 20)], Some(hard(1, 1, 1)));
        persist(&mut log, &mut disk, 2, vec![entry(2, 1, 20)], Some(hard(1, 1, 1)));
        persist(&mut log, &mut disk, 3, vec![entry(3, 1, 400)], Some(hard(1, 1, 1)));
        log.close(&mut Vec::new());
        settle(&mut disk);

        let mut log = reopen_long(&mut disk);
        let mut out = Vec::new();
        log.set_conf_state(LogIndex(1), ConfState { voters: vec![1, 2], ..ConfState::default() }, &mut out);
        drive(&mut log, &mut disk, out);
        log.close(&mut Vec::new());
        settle(&mut disk);

        let name = disk.segment_names().pop().unwrap();
        let recs = record::decode_all(&disk.files[&name]).unwrap();
        let entry2_at = recs
            .iter()
            .filter_map(|(at, r)| matches!(r, Record::Entries { first: 2, .. }).then_some(*at))
            .next()
            .unwrap();
        let synced_after = recs
            .iter()
            .find_map(|(at, r)| (*at > entry2_at && matches!(r, Record::Synced(_))).then_some(*at))
            .unwrap();
        assert!(synced_after + 17 < 512, "expected pre-cut Synced after entry 2 inside sector 0 (at {synced_after})");
        let conf_at = recs
            .iter()
            .rev()
            .find_map(|(at, r)| matches!(r, Record::Conf { conf, .. } if conf.voters.len() == 2).then_some(*at))
            .unwrap();
        assert!(conf_at >= 512, "expected 2-voter Conf past sector 0 (at {conf_at})");

        let mut damaged = disk.crashed_copy();
        damaged.files.get_mut(&name).unwrap()[entry2_at + record::HEADER_LEN] ^= 0x10;
        settle(&mut damaged);
        check_matrix("offset>0 no backup", &damaged);
    }
}
