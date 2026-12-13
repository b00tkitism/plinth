#![no_main]

use plinth_fuzz as _;

libfuzzer_sys::fuzz_target!(|data: &[u8]| plinth_helper::fuzz::objects(data));
