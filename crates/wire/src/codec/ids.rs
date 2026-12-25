//! Identifiers and times (`plinth_core::{ids, time}`).

use super::{put_tag, DecodeError, Reader, Wire};
use plinth_core::{
    DcId, DirEpoch, GroupId, Key, KeyAt, LeftKey, LogIndex, LogTime, MapEpoch, Mono, MoveUnit, NodeId, RequestId,
    StreamKey, StreamSeq, VShardId,
};

/// A one-field integer wrapper encodes exactly as its integer.
macro_rules! newtype_wire {
    ($name:ident, $inner:ty) => {
        impl Wire for $name {
            fn encode(&self, out: &mut Vec<u8>) {
                self.0.encode(out);
            }
            fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
                Ok($name(<$inner>::decode(r)?))
            }
        }
    };
}

newtype_wire!(NodeId, u64);
newtype_wire!(GroupId, u64);
newtype_wire!(VShardId, u16);
newtype_wire!(MapEpoch, u64);
newtype_wire!(DirEpoch, u64);
newtype_wire!(StreamSeq, u64);
newtype_wire!(RequestId, u64);
newtype_wire!(DcId, u16);
newtype_wire!(LogIndex, u64);
newtype_wire!(LogTime, u64);
newtype_wire!(Mono, u64);

/// The kind byte is opaque here: any value decodes, and the engine's own
/// decoders refuse the kinds it does not know.
impl Wire for Key {
    fn encode(&self, out: &mut Vec<u8>) {
        put_tag(out, self.kind);
        self.id.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(Key { kind: r.u8()?, id: r.u64()? })
    }
}

impl Wire for StreamKey {
    fn encode(&self, out: &mut Vec<u8>) {
        self.src_dc.encode(out);
        self.src_group.encode(out);
        self.dst_dc.encode(out);
        self.dst_group.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(StreamKey {
            src_dc: DcId::decode(r)?,
            src_group: GroupId::decode(r)?,
            dst_dc: DcId::decode(r)?,
            dst_group: GroupId::decode(r)?,
        })
    }
}

impl Wire for KeyAt {
    fn encode(&self, out: &mut Vec<u8>) {
        self.key.encode(out);
        self.dc.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(KeyAt { key: Key::decode(r)?, dc: DcId::decode(r)? })
    }
}

impl Wire for LeftKey {
    fn encode(&self, out: &mut Vec<u8>) {
        self.key.encode(out);
        self.dc.encode(out);
        self.epoch.encode(out);
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        Ok(LeftKey { key: Key::decode(r)?, dc: DcId::decode(r)?, epoch: DirEpoch::decode(r)? })
    }
}

impl Wire for MoveUnit {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            MoveUnit::VShard(v) => {
                put_tag(out, 0);
                v.encode(out);
            }
            MoveUnit::Key(key) => {
                put_tag(out, 1);
                key.encode(out);
            }
        }
    }
    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(MoveUnit::VShard(VShardId::decode(r)?)),
            1 => Ok(MoveUnit::Key(Key::decode(r)?)),
            tag => Err(DecodeError::BadTag { what: "MoveUnit", tag }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The widest ids (DC 65,535, a group number past 2^32) keep every
    /// bit on the wire: group ids are u64, DC ids u16.
    #[test]
    fn the_widest_group_and_dc_ids_round_trip() {
        let g = GroupId::in_dc(DcId::MAX, (1 << 40) + 7).unwrap();
        let other = GroupId::in_dc(DcId(300), GroupId::IN_DC_MAX).unwrap();
        let key = StreamKey { src_dc: DcId::MAX, src_group: g, dst_dc: DcId(300), dst_group: other };
        let mut out = Vec::new();
        key.encode(&mut out);
        assert_eq!(out.len(), 2 + 8 + 2 + 8);
        assert_eq!(StreamKey::decode(&mut Reader::new(&out)), Ok(key));
        let mut out = Vec::new();
        g.encode(&mut out);
        assert_eq!(GroupId::decode(&mut Reader::new(&out)), Ok(g));
        assert_eq!(GroupId::decode(&mut Reader::new(&out[..7])), Err(DecodeError::Truncated));
    }
}
