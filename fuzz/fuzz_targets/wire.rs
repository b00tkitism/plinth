#![no_main]

use plinth_fuzz as _;

libfuzzer_sys::fuzz_target!(|data: &[u8]| plinth_node::fuzz::stream::<plinth_kvtest::Kv>(data, |_| {}));
