//! The engine's in-process load source (`[load]`): puts to keys
//! `1..=keys`, round robin over those whose vshard is led here.

use crate::types::{key, KvRequest};
use plinth_core::config::LoadConfig;
use plinth_core::{Key, VShardId};

/// The load source: the keys led here and the next one to write.
#[derive(Debug, Default)]
pub struct KvLoad {
    /// Keys `1..=keys` take load.
    keys: u64,
    /// Of those, the ones led here (`serving`).
    led: Vec<Key>,
    /// Index into `led` of the next put.
    next: usize,
    /// Value of the next put (counts up).
    value: u64,
}

impl KvLoad {
    /// A source over keys `1..=cfg.keys`.
    pub fn new(cfg: &LoadConfig) -> Self {
        KvLoad { keys: cfg.keys, ..KvLoad::default() }
    }

    /// The vshards led here now; returns how many keys can take load.
    pub fn serving(&mut self, serving: &[VShardId]) -> usize {
        self.led.clear();
        self.led.extend((1..=self.keys).map(key).filter(|k| serving.contains(&k.vshard())));
        self.next = 0;
        self.led.len()
    }

    /// The next put, or `None` if no key is led here.
    pub fn next_request(&mut self) -> Option<KvRequest> {
        let key = *self.led.get(self.next)?;
        self.next = (self.next + 1) % self.led.len();
        self.value += 1;
        Some(KvRequest::Put { key, value: self.value, if_version: None })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn puts_go_round_the_led_keys_only() {
        let mut l = KvLoad::new(&LoadConfig { keys: 50, ..LoadConfig::default() });
        assert_eq!(l.next_request(), None, "nothing led yet");
        let led = [key(3).vshard(), key(9).vshard()];
        let n = l.serving(&led);
        assert!(n >= 2);
        let mut seen = Vec::new();
        for _ in 0..2 * n {
            let Some(KvRequest::Put { key, .. }) = l.next_request() else { panic!("a put") };
            assert!(led.contains(&key.vshard()));
            seen.push(key);
        }
        assert_eq!(seen[..n], seen[n..], "round robin");
        assert_eq!(l.serving(&[]), 0);
        assert_eq!(l.next_request(), None);
    }
}
