#![no_main]

use plinth_fuzz as _;

// Feed records in a warm segment (with their checksums made right too),
// kvtest's feed entries, and the `ReadFeed` and `FeedInfo` answers' encodings.
libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    plinth_state::fuzz::both(data, plinth_state::fuzz::feed_frames);
    let _ = plinth_wire::get_feed_answer(&mut plinth_wire::Reader::new(data));
    let _ = plinth_wire::get_feed_info_answer(&mut plinth_wire::Reader::new(data));
    let (bytes, rest) = data.split_at(data.len().min(8));
    let _ = plinth_kvtest::KvState::from_entry(bytes, &[rest]);
});
