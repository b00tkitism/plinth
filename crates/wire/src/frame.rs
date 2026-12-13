//! Length-prefixed framing: `u32 LE payload length` + payload.
//! A frame longer than the reader's maximum is an error and the connection
//! must be closed.

/// Why a stream of frames is broken.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameError {
    /// Declared length is above the maximum.
    TooLarge {
        /// Declared length.
        len: usize,
        /// Maximum.
        max: usize,
    },
}

/// Append one framed payload to `out`.
pub fn frame_into(payload: &[u8], out: &mut Vec<u8>) {
    // Callers never build payloads near 4 GiB (limits are far lower).
    let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(payload);
}

/// Reassembles frames from arbitrary byte chunks.
pub struct FrameReader {
    buf: Vec<u8>,
    start: usize,
    max: usize,
}

impl FrameReader {
    /// A reader that rejects frames over `max` bytes.
    pub fn new(max: usize) -> Self {
        Self { buf: Vec::new(), start: 0, max }
    }
    /// Add received bytes.
    pub fn push(&mut self, data: &[u8]) {
        // Compact before growing so the buffer never holds more than one
        // partial frame plus the new data.
        if self.start > 0 && self.start == self.buf.len() {
            self.buf.clear();
            self.start = 0;
        } else if self.start > self.buf.len() / 2 {
            self.buf.drain(..self.start);
            self.start = 0;
        }
        self.buf.extend_from_slice(data);
    }
    /// The next complete payload, if any, as a copy. Loops that decode each
    /// payload at once use [`FrameReader::next_payload`], which copies nothing.
    pub fn next_frame(&mut self) -> Result<Option<Vec<u8>>, FrameError> {
        Ok(self.next_payload()?.map(<[u8]>::to_vec))
    }

    // CONTRACT: new, borrowing form of `next_frame`.
    /// The next complete payload, if any, borrowed from the reader's buffer
    /// until the next call.
    pub fn next_payload(&mut self) -> Result<Option<&[u8]>, FrameError> {
        let avail = &self.buf[self.start..];
        if avail.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_le_bytes([avail[0], avail[1], avail[2], avail[3]]) as usize;
        if len > self.max {
            return Err(FrameError::TooLarge { len, max: self.max });
        }
        if avail.len() < 4 + len {
            return Ok(None);
        }
        let at = self.start + 4;
        self.start = at + len;
        Ok(Some(&self.buf[at..at + len]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn framed(payloads: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        for p in payloads {
            frame_into(p, &mut out);
        }
        out
    }

    /// Feeds `stream` split at `cuts` and returns every frame read.
    fn read_all(stream: &[u8], cuts: &[usize], max: usize) -> Result<Vec<Vec<u8>>, FrameError> {
        let mut reader = FrameReader::new(max);
        let mut frames = Vec::new();
        let mut start = 0;
        let mut ends: Vec<usize> = cuts.iter().map(|c| c % (stream.len() + 1)).collect();
        ends.push(stream.len());
        ends.sort_unstable();
        for end in ends {
            reader.push(&stream[start..end]);
            start = end;
            while let Some(frame) = reader.next_frame()? {
                frames.push(frame);
            }
        }
        Ok(frames)
    }

    #[test]
    fn frame_into_writes_le_length_then_payload() {
        let mut out = Vec::new();
        frame_into(&[7, 8, 9], &mut out);
        assert_eq!(out, vec![3, 0, 0, 0, 7, 8, 9]);
    }

    #[test]
    fn empty_payload_is_a_frame() {
        let mut reader = FrameReader::new(10);
        reader.push(&[0, 0, 0, 0]);
        assert_eq!(reader.next_frame(), Ok(Some(Vec::new())));
        assert_eq!(reader.next_frame(), Ok(None));
    }

    #[test]
    fn partial_header_and_partial_payload_wait() {
        let mut reader = FrameReader::new(10);
        reader.push(&[2, 0]);
        assert_eq!(reader.next_frame(), Ok(None));
        reader.push(&[0, 0, 1]);
        assert_eq!(reader.next_frame(), Ok(None));
        reader.push(&[2]);
        assert_eq!(reader.next_frame(), Ok(Some(vec![1, 2])));
    }

    #[test]
    fn oversize_frame_is_rejected_before_its_payload_arrives() {
        let mut reader = FrameReader::new(4);
        reader.push(&5u32.to_le_bytes());
        assert_eq!(reader.next_frame(), Err(FrameError::TooLarge { len: 5, max: 4 }));
    }

    #[test]
    fn frame_at_exact_max_is_accepted() {
        let mut reader = FrameReader::new(4);
        reader.push(&framed(&[vec![1, 2, 3, 4]]));
        assert_eq!(reader.next_frame(), Ok(Some(vec![1, 2, 3, 4])));
    }

    #[test]
    fn next_payload_borrows_each_frame_in_order() {
        let mut reader = FrameReader::new(10);
        reader.push(&framed(&[vec![1, 2], vec![], vec![3]]));
        reader.push(&[5, 0]);
        assert_eq!(reader.next_payload(), Ok(Some(&[1u8, 2][..])));
        assert_eq!(reader.next_payload(), Ok(Some(&[0u8; 0][..])));
        assert_eq!(reader.next_payload(), Ok(Some(&[3u8][..])));
        // A partial header waits; an oversize length is an error.
        assert_eq!(reader.next_payload(), Ok(None));
        reader.push(&[0, 0, 1]);
        assert_eq!(reader.next_payload(), Ok(None));
        let mut reader = FrameReader::new(1);
        reader.push(&2u32.to_le_bytes());
        assert_eq!(reader.next_payload(), Err(FrameError::TooLarge { len: 2, max: 1 }));
    }

    #[test]
    fn buffer_is_compacted_after_frames_are_consumed() {
        let mut reader = FrameReader::new(100);
        for i in 0..50u8 {
            reader.push(&framed(&[vec![i; 10]]));
            assert_eq!(reader.next_frame(), Ok(Some(vec![i; 10])));
        }
        // Every frame was consumed, so the buffer never holds more than one.
        assert!(reader.buf.len() <= 14);
    }

    proptest! {
        #[test]
        fn any_split_gives_the_same_frames(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 0..8),
            cuts in prop::collection::vec(any::<usize>(), 0..12),
        ) {
            let stream = framed(&payloads);
            prop_assert_eq!(read_all(&stream, &cuts, 64), Ok(payloads));
        }

        #[test]
        fn next_payload_matches_next_frame_at_any_split(
            payloads in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 0..8),
            cuts in prop::collection::vec(any::<usize>(), 0..12),
        ) {
            // Several frames per chunk and frames split across chunks, read
            // with the borrowing form, give what `next_frame` gives.
            let stream = framed(&payloads);
            let mut reader = FrameReader::new(64);
            let mut got = Vec::new();
            let mut start = 0;
            let mut ends: Vec<usize> = cuts.iter().map(|c| c % (stream.len() + 1)).collect();
            ends.push(stream.len());
            ends.sort_unstable();
            for end in ends {
                reader.push(&stream[start..end]);
                start = end;
                while let Ok(Some(p)) = reader.next_payload() {
                    got.push(p.to_vec());
                }
            }
            prop_assert_eq!(&got, &payloads);
            prop_assert_eq!(read_all(&stream, &cuts, 64), Ok(got));
        }

        #[test]
        fn oversize_frame_is_an_error_at_any_split(
            before in prop::collection::vec(prop::collection::vec(any::<u8>(), 0..8), 0..3),
            big in 9usize..40,
            cuts in prop::collection::vec(any::<usize>(), 0..6),
        ) {
            let mut payloads = before;
            payloads.push(vec![0; big]);
            let stream = framed(&payloads);
            prop_assert_eq!(read_all(&stream, &cuts, 8), Err(FrameError::TooLarge { len: big, max: 8 }));
        }

    }
}
