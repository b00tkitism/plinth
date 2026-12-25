//! The admin protocol between the admin CLI (and movers) and helpers.
//!
//! Framing is the usual `u32 length + to_bytes(..)`. The messages are built
//! only from types `plinth-wire` already encodes, plus one tag byte.
//! One request at a time per connection.

use crate::heal::Gap;
use plinth_core::cmd::ObjectRef;
use plinth_core::control::{Admin, GroupStatus};
use plinth_core::limits::CLIENT_FRAME_MAX;
use plinth_core::{GroupId, LogIndex};
use plinth_wire::{frame_into, DecodeError, FrameReader, Reader, Wire};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

/// A request to a helper.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminRequest {
    /// Forward an admin step to the engine and wait for `AdminDone`.
    Engine(Admin),
    /// Run the export step `step` (`Admin::Export` or `ExportLive`), upload
    /// its file under `key` and return the verified object.
    Export {
        /// The engine's step.
        step: Admin,
        /// S3 key to upload it under (`move/<unit>/<epoch>`, a live move's
        /// with `b` for the base or `d` for the delta).
        key: String,
    },
    /// The engine's latest group status.
    Status,
    // CONTRACT: added (restore of 1-voter groups; tag 3).
    /// Store the base of group `to` restored from group `from`'s newest
    /// snapshot in S3 (`restore::store_base`); answered with its index.
    RestoreBase {
        /// The group whose voter is gone.
        from: GroupId,
        /// The new group.
        to: GroupId,
        /// The new group of a claim this one replaces: its S3 objects are
        /// deleted first.
        replaces: Option<GroupId>,
    },
    /// The store does not give a file of a group: store again what this
    /// helper holds (`Action::StoreAgain`). `Done` at once; it goes on in
    /// the background.
    StoreAgain(Gap),
    /// A group id that is free in the stores.
    FreeGroup(FreeId),
}

/// Asks for the first group id from `from` on that no store has an object of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FreeId {
    /// The first id that is free in etcd.
    pub from: GroupId,
    /// It is for a restored group, whose keys are not served meanwhile
    /// (`restore::free_restored_id`); else `restore::free_group_id`.
    pub restored: bool,
}

/// A helper's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminReply {
    /// Result of `Engine`.
    Done(Result<(), String>),
    /// Result of `Export`.
    Exported(Result<ObjectRef, String>),
    /// Result of `Status`: without `dead_blocks`, whose parts may be more in all
    /// than fits in a frame.
    Status(Vec<GroupStatus>),
    /// Result of `RestoreBase`: the snapshot restored, by its index and the
    /// term of the log's entry there.
    Restored(Result<SnapEnd, String>),
    /// Result of `FreeGroup`.
    Free(Result<GroupId, String>),
}

/// Where a snapshot ends: its index and the term of the log's entry there.
pub type SnapEnd = (LogIndex, u64);

fn encode_err(r: &Result<(), String>, out: &mut Vec<u8>) {
    match r {
        Ok(()) => out.push(0),
        Err(e) => {
            out.push(1);
            e.encode(out);
        }
    }
}

fn decode_err(r: &mut Reader<'_>) -> Result<Result<(), String>, DecodeError> {
    match r.u8()? {
        0 => Ok(Ok(())),
        1 => Ok(Err(String::decode(r)?)),
        tag => Err(DecodeError::BadTag { what: "AdminResult", tag }),
    }
}

impl Wire for AdminRequest {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            AdminRequest::Engine(a) => {
                out.push(0);
                a.encode(out);
            }
            AdminRequest::Export { step, key } => {
                out.push(1);
                step.encode(out);
                key.encode(out);
            }
            AdminRequest::Status => out.push(2),
            AdminRequest::RestoreBase { from, to, replaces } => {
                out.push(3);
                from.encode(out);
                to.encode(out);
                replaces.encode(out);
            }
            AdminRequest::StoreAgain(Gap { group, damaged }) => {
                out.push(4);
                group.encode(out);
                damaged.encode(out);
            }
            AdminRequest::FreeGroup(FreeId { from, restored }) => {
                out.push(5);
                from.encode(out);
                restored.encode(out);
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(AdminRequest::Engine(Admin::decode(r)?)),
            1 => Ok(AdminRequest::Export { step: Admin::decode(r)?, key: String::decode(r)? }),
            2 => Ok(AdminRequest::Status),
            3 => Ok(AdminRequest::RestoreBase { from: GroupId::decode(r)?, to: GroupId::decode(r)?, replaces: Option::<GroupId>::decode(r)? }),
            4 => Ok(AdminRequest::StoreAgain(Gap { group: GroupId::decode(r)?, damaged: Option::<String>::decode(r)? })),
            5 => Ok(AdminRequest::FreeGroup(FreeId { from: GroupId::decode(r)?, restored: bool::decode(r)? })),
            tag => Err(DecodeError::BadTag { what: "AdminRequest", tag }),
        }
    }
}

impl Wire for AdminReply {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            AdminReply::Done(r) => {
                out.push(0);
                encode_err(r, out);
            }
            AdminReply::Exported(r) => {
                out.push(1);
                match r {
                    Ok(o) => {
                        out.push(0);
                        o.encode(out);
                    }
                    Err(e) => {
                        out.push(1);
                        e.encode(out);
                    }
                }
            }
            AdminReply::Status(s) => {
                out.push(2);
                s.encode(out);
            }
            AdminReply::Restored(r) => {
                out.push(3);
                match r {
                    Ok((index, term)) => {
                        out.push(0);
                        index.encode(out);
                        term.encode(out);
                    }
                    Err(e) => {
                        out.push(1);
                        e.encode(out);
                    }
                }
            }
            AdminReply::Free(r) => {
                out.push(4);
                match r {
                    Ok(group) => {
                        out.push(0);
                        group.encode(out);
                    }
                    Err(e) => {
                        out.push(1);
                        e.encode(out);
                    }
                }
            }
        }
    }

    fn decode(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        match r.u8()? {
            0 => Ok(AdminReply::Done(decode_err(r)?)),
            1 => match r.u8()? {
                0 => Ok(AdminReply::Exported(Ok(ObjectRef::decode(r)?))),
                1 => Ok(AdminReply::Exported(Err(String::decode(r)?))),
                tag => Err(DecodeError::BadTag { what: "Exported", tag }),
            },
            2 => Ok(AdminReply::Status(Vec::<GroupStatus>::decode(r)?)),
            3 => match r.u8()? {
                0 => Ok(AdminReply::Restored(Ok((LogIndex::decode(r)?, r.u64()?)))),
                1 => Ok(AdminReply::Restored(Err(String::decode(r)?))),
                tag => Err(DecodeError::BadTag { what: "Restored", tag }),
            },
            4 => match r.u8()? {
                0 => Ok(AdminReply::Free(Ok(GroupId::decode(r)?))),
                1 => Ok(AdminReply::Free(Err(String::decode(r)?))),
                tag => Err(DecodeError::BadTag { what: "Free", tag }),
            },
            tag => Err(DecodeError::BadTag { what: "AdminReply", tag }),
        }
    }
}

/// What [`call`] says of a helper that got the request and has not answered it in
/// time: it may still be at it.
pub const NO_ANSWER: &str = "no answer within";

/// Send one request to the helper at `addr` and wait for the answer.
pub async fn call(addr: &str, request: &AdminRequest, timeout: Duration) -> Result<AdminReply, String> {
    let deadline = tokio::time::Instant::now() + timeout;
    let send = async {
        let mut s = TcpStream::connect(addr).await.map_err(|e| format!("connect {addr}: {e}"))?;
        let mut out = Vec::new();
        frame_into(&plinth_wire::to_bytes(request), &mut out);
        s.write_all(&out).await.map_err(|e| format!("send to {addr}: {e}"))?;
        Ok::<_, String>(s)
    };
    let mut s = tokio::time::timeout_at(deadline, send).await.map_err(|_| format!("connect {addr}: not within {timeout:?}"))??;
    let payload = tokio::time::timeout_at(deadline, read_frame(&mut s)).await.map_err(|_| format!("{addr}: {NO_ANSWER} {timeout:?}"))??;
    let payload = payload.ok_or_else(|| format!("{addr} closed the connection"))?;
    plinth_wire::from_bytes::<AdminReply>(&payload).map_err(|e| format!("bad reply from {addr}: {e:?}"))
}

async fn read_frame(s: &mut TcpStream) -> Result<Option<Vec<u8>>, String> {
    let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
    let mut buf = vec![0u8; 64 << 10];
    loop {
        match frames.next_frame() {
            Ok(Some(p)) => return Ok(Some(p)),
            Ok(None) => {}
            Err(e) => return Err(format!("{e:?}")),
        }
        let n = s.read(&mut buf).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(None);
        }
        frames.push(&buf[..n]);
    }
}

/// One admin request handed to the helper core, with where to answer.
pub type AdminCall = (AdminRequest, oneshot::Sender<AdminReply>);

/// Longest a helper waits for its core to answer one request (exports of
/// large vshards take minutes).
pub const SERVE_TIMEOUT: Duration = Duration::from_secs(1_800);

/// Accept admin connections forever, handing requests to `calls`.
pub async fn serve<T: From<AdminCall> + Send + 'static>(listener: TcpListener, calls: mpsc::Sender<T>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let calls = calls.clone();
        tokio::spawn(async move {
            let _ = serve_conn(stream, calls).await;
        });
    }
}

async fn serve_conn<T: From<AdminCall>>(mut s: TcpStream, calls: mpsc::Sender<T>) -> Result<(), String> {
    let mut frames = FrameReader::new(CLIENT_FRAME_MAX);
    let mut buf = vec![0u8; 64 << 10];
    loop {
        // A request that does not decode means the peer is not an admin
        // tool speaking this protocol: drop the connection.
        let request = loop {
            if let Some(p) = frames.next_payload().map_err(|e| format!("{e:?}"))? {
                break plinth_wire::from_bytes::<AdminRequest>(p).map_err(|e| format!("{e:?}"))?;
            }
            let n = s.read(&mut buf).await.map_err(|e| e.to_string())?;
            if n == 0 {
                return Ok(());
            }
            frames.push(&buf[..n]);
        };
        let (tx, rx) = oneshot::channel();
        calls.send(T::from((request, tx))).await.map_err(|_| "helper is shutting down".to_string())?;
        let answer = tokio::select! {
            answer = tokio::time::timeout(SERVE_TIMEOUT, rx) => answer,
            // The caller is gone, or does not wait for its answer: whoever
            // works on it hears that (`oneshot::Sender::is_closed`).
            _ = s.read(&mut buf) => return Ok(()),
        };
        let reply = match answer {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => AdminReply::Done(Err("helper dropped the request".into())),
            Err(_) => AdminReply::Done(Err("timed out in the helper".into())),
        };
        let mut out = Vec::new();
        frame_into(&plinth_wire::to_bytes(&reply), &mut out);
        s.write_all(&out).await.map_err(|e| e.to_string())?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use plinth_core::control::Role;
    use plinth_core::{MoveUnit, VShardId};

    fn round<T: Wire + PartialEq + std::fmt::Debug>(v: T) {
        let bytes = plinth_wire::to_bytes(&v);
        assert_eq!(plinth_wire::from_bytes::<T>(&bytes), Ok(v));
    }

    #[test]
    fn requests_round_trip() {
        round(AdminRequest::Engine(Admin::Freeze { group: GroupId(1), unit: MoveUnit::VShard(VShardId(2)), epoch: 3 }));
        round(AdminRequest::Status);
        let (group, unit) = (GroupId(1), MoveUnit::VShard(VShardId(2)));
        round(AdminRequest::Export { step: Admin::Export { group, unit, epoch: 3 }, key: "move/v2/3".into() });
        round(AdminRequest::Export { step: Admin::ExportLive { group, unit, epoch: 3, base: None }, key: "move/v2/3b".into() });
        let base = Some(ObjectRef { key: "move/v2/3b".into(), len: 9, crc: 7 });
        round(AdminRequest::Export { step: Admin::ExportLive { group, unit, epoch: 3, base }, key: "move/v2/3d".into() });
        round(AdminRequest::StoreAgain(Gap::lost(GroupId(7))));
        round(AdminRequest::StoreAgain(Gap { group: GroupId(7), damaged: Some("dc1/7/warm/1".into()) }));
        round(AdminRequest::FreeGroup(FreeId { from: GroupId(7), restored: true }));
        round(AdminRequest::RestoreBase { from: GroupId(1), to: GroupId(5), replaces: None });
        round(AdminRequest::RestoreBase { from: GroupId(1), to: GroupId(5), replaces: Some(GroupId(4)) });
        round(AdminRequest::Engine(Admin::RestoreGroup { group: GroupId(5), from: GroupId(1), index: LogIndex(9), term: 4 }));
        round(AdminRequest::Engine(Admin::DropGroup { group: GroupId(1), to: GroupId(5) }));
    }

    #[test]
    fn replies_round_trip() {
        round(AdminReply::Done(Ok(())));
        round(AdminReply::Done(Err("no".into())));
        round(AdminReply::Exported(Ok(ObjectRef { key: "k".into(), len: 3, crc: 4 })));
        round(AdminReply::Exported(Err("x".into())));
        round(AdminReply::Restored(Ok((LogIndex(9), 4))));
        round(AdminReply::Restored(Err("none".into())));
        round(AdminReply::Free(Ok(GroupId(9))));
        round(AdminReply::Free(Err("no store".into())));
        round(AdminReply::Status(vec![GroupStatus {
            group: GroupId(1),
            role: Role::Leader,
            term: 2,
            commit: LogIndex(3),
            applied: LogIndex(3),
            first_index: LogIndex(1),
            learner_match: None,
            loading: false,
            load: 0,
            hot: vec![],
            keep_warm: vec![],
            warm_floor: None,
            snap_floor: None,
            snap_whole: None,
            dead_blocks: None,
            dead_goes_on: false,
            trim_stopped: false,
            tail_guard: false,
            tail_unguarded: 0,
            applies: false,
            replicas: 0,
            members: Some(plinth_core::control::Members { voters: vec![plinth_core::NodeId(1)], learners: vec![plinth_core::NodeId(9)] }),
            frozen: vec![(plinth_core::MoveUnit::Key(plinth_core::Key::new(0, 7)), 3)],
            strays: vec![VShardId(4)],
            state_bytes: 0,
        }]));
    }

    #[test]
    fn bad_tags_are_errors() {
        assert!(matches!(plinth_wire::from_bytes::<AdminRequest>(&[plinth_wire::VERSION, 9]), Err(DecodeError::BadTag { .. })));
        assert!(matches!(plinth_wire::from_bytes::<AdminReply>(&[plinth_wire::VERSION, 9]), Err(DecodeError::BadTag { .. })));
        assert!(matches!(plinth_wire::from_bytes::<AdminReply>(&[plinth_wire::VERSION, 0, 7]), Err(DecodeError::BadTag { .. })));
        assert!(plinth_wire::from_bytes::<AdminRequest>(&[plinth_wire::VERSION]).is_err());
    }

    struct Call(AdminCall);
    impl From<AdminCall> for Call {
        fn from(c: AdminCall) -> Self {
            Call(c)
        }
    }

    #[tokio::test]
    async fn serve_and_call() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, mut rx) = mpsc::channel::<Call>(4);
        tokio::spawn(serve(listener, tx));
        tokio::spawn(async move {
            while let Some(Call((req, reply))) = rx.recv().await {
                let r = match req {
                    AdminRequest::Status => AdminReply::Status(vec![]),
                    _ => AdminReply::Done(Err("nope".into())),
                };
                let _ = reply.send(r);
            }
        });
        let t = Duration::from_secs(2);
        assert_eq!(call(&addr, &AdminRequest::Status, t).await, Ok(AdminReply::Status(vec![])));
        let e = AdminRequest::Engine(Admin::JoinGroup { group: GroupId(1) });
        assert_eq!(call(&addr, &e, t).await, Ok(AdminReply::Done(Err("nope".into()))));
        assert!(call("127.0.0.1:1", &AdminRequest::Status, t).await.is_err());
    }

    /// Whoever waits for an answer hears it when the caller is gone: an export
    /// whose mover gave up is no step of its move any more.
    #[tokio::test]
    async fn a_caller_that_gave_up_is_noticed_at_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, mut rx) = mpsc::channel::<Call>(4);
        tokio::spawn(serve(listener, tx));
        let e = call(&addr, &AdminRequest::Status, Duration::from_millis(200)).await.unwrap_err();
        assert!(e.contains(NO_ANSWER), "{e}");
        let Call((_, mut reply)) = rx.recv().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), reply.closed()).await.expect("nobody waits any more");
    }

    /// Only a helper that got the request may still be at it.
    #[tokio::test]
    async fn no_answer_is_told_from_no_helper() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = silent.local_addr().unwrap().to_string();
        let t = Duration::from_millis(50);
        let e = call(&addr, &AdminRequest::Status, t).await.unwrap_err();
        assert!(e.contains(NO_ANSWER), "{e}");
        drop(silent);
        let e = call(&addr, &AdminRequest::Status, t).await.unwrap_err();
        assert!(!e.contains(NO_ANSWER), "{e}");
    }
}
