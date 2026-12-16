//! The engine's file code: RAM only, so there are no block files and
//! every build is refused. Only the snapshot's side part is real.

use std::collections::BTreeMap;
use std::io::{self, Read};

use plinth_core::cmd::{CarriedRun, RunRef};
use plinth_core::cold::FileId;
use plinth_core::control::BlockLimits;
use plinth_core::engine::{BlockDone, EngineFiles, UnitFiles};
use plinth_core::{GroupId, LogIndex, LogTime, MoveUnit};
use plinth_state::codec::{read_record_io, Dec};

use crate::{KvMode, KvOf, REC_SIDE_END, REC_SIDE_HEADER};

const NO_FILES: &str = "kvtest is RAM only: no block files";

impl<M: KvMode> EngineFiles for KvOf<M> {
    type Old<'a> = ();
    type Input<'a> = ();
    type Need = ();
    type Built = ();

    fn old_block(_file: FileId, _at: u64, _region: &[u8]) {}

    fn input<'a>(_group: GroupId, _old: Option<()>, _runs: &'a [Vec<u8>], _drain: &'a [LogIndex], _limits: BlockLimits) {}

    fn need_range(_need: &()) -> (&str, u64, u64) {
        ("", 0, 0)
    }

    fn unit_cold_files(_home: GroupId, _unit: &[u8], _f: &mut dyn FnMut(FileId)) -> Result<(), String> {
        // A kvtest unit refers to no block file (`Unit::cold_refs`).
        Ok(())
    }

    fn build(_input: &(), _got: &BTreeMap<(), Vec<u8>>, _out: &mut Vec<u8>) -> Result<(), String> {
        Err(NO_FILES.into())
    }

    fn built(_built: ()) -> Result<BlockDone, Vec<()>> {
        Err(Vec::new())
    }

    fn run_record(_run: &RunRef, _bytes: &[u8]) -> Result<Option<()>, String> {
        Err(NO_FILES.into())
    }

    fn carry_run(_run: &[u8], _record: Option<&[u8]>, _out: &mut Vec<u8>) -> Result<CarriedRun, String> {
        Err(NO_FILES.into())
    }

    fn carried_record(_run: &RunRef) -> Option<((), ())> {
        None
    }

    fn finish_file(out: &mut Vec<u8>) -> (u64, u32) {
        (out.len() as u64, 0)
    }

    fn check_file(_bytes: &[u8]) -> Result<(), String> {
        Err(NO_FILES.into())
    }

    /// Units read no files.
    fn export_files(_unit: MoveUnit, _export: &[u8]) -> Result<Vec<UnitFiles>, String> {
        Ok(Vec::new())
    }

    fn verify_side(file: &mut dyn Read) -> io::Result<(LogIndex, LogTime)> {
        verify_side(file)
    }
}

/// Check a side part: a header, the pending feed states, then an end
/// naming the header's index and the states' count, then nothing.
pub(crate) fn verify_side(file: &mut dyn Read) -> io::Result<(LogIndex, LogTime)> {
    let bad = |why: &'static str| io::Error::new(io::ErrorKind::InvalidData, why);
    let head = read_record_io(file)?.ok_or_else(|| bad("empty side part"))?;
    let mut d = Dec::new(&head);
    if d.u8().map_err(|_| bad("side header"))? != REC_SIDE_HEADER {
        return Err(bad("side part without its header"));
    }
    let (_group, index, time) = (d.u64(), d.u64(), d.u64());
    let (index, time) = (LogIndex(index.map_err(|_| bad("side header"))?), LogTime(time.map_err(|_| bad("side header"))?));
    let mut body = 0u64;
    loop {
        let rec = read_record_io(file)?.ok_or_else(|| bad("side part without its end"))?;
        let mut d = Dec::new(&rec);
        match d.u8().ok() {
            Some(crate::feed::REC_SIDE_FED) => {
                crate::feed::KvState::get(&mut d).and_then(|_| d.finish()).map_err(|_| bad("side feed state"))?;
                body += 1;
            }
            Some(REC_SIDE_END) if d.u64().ok() == Some(index.0) && d.u64().ok() == Some(body) && d.finish().is_ok() => break,
            _ => return Err(bad("side part end")),
        }
    }
    if read_record_io(file)?.is_some() {
        return Err(bad("records after the side end"));
    }
    Ok((index, time))
}
