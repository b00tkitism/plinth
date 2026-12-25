//! Applying the engine's commands (`ShellEngine::apply_cmd`).

use plinth_core::engine::{CoreError, StreamEntry};
use plinth_core::{GroupId, KeyAt, Key, StreamKey, StreamSeq};
use plinth_state::core_apply::Ctx;
use plinth_state::store::{bkey, UnitStatus};
use plinth_state::{Effects, Shell};

use crate::{served, KvCmd, KvItem, KvMode, KvOf, KvReply, INITIAL_BALANCE};

/// Apply one engine command.
pub(crate) fn apply<M: KvMode>(sh: &mut Shell<KvOf<M>>, _ctx: Ctx, cmd: &KvCmd, fx: &mut Effects<KvOf<M>>) -> KvReply {
    match cmd {
        KvCmd::Put { key, value, if_version } => put(sh, *key, *value, *if_version),
        KvCmd::Debit { from, to, group, amount } => debit(sh, *from, *to, *group, *amount, fx),
        KvCmd::Deliver { stream, seq, key, item, unblocks, acked, unresolved, back } => {
            let entry = StreamEntry { seq: *seq, key: *key, item: item.clone(), unblocks: *unblocks };
            // Unless the leader's map names the group of a credit's sender,
            // the one that sent the credit: if the debited key moved since,
            // that group's stream bounce (as for any entry) carries the
            // refund on to the key's new home.
            deliver(sh, *stream, entry, *acked, *unresolved, back.or(Some(stream.src_group)), fx)
        }
        KvCmd::Ack(a) => {
            let moved_home = |b: Key| a.moved.iter().find(|m| m.key == b).map(|m| m.home);
            match sh.outbox.ack(a.stream, a.epoch, a.applied, &a.bounced, moved_home) {
                Ok(()) => KvReply::Done { version: 0 },
                Err(why) => KvReply::Err(CoreError::Invalid(why.into())),
            }
        }
        KvCmd::Merge(_) => KvReply::Err(CoreError::Invalid("kv has no index".into())),
        // The shell applies these itself.
        KvCmd::Core(_) => KvReply::Err(CoreError::Invalid("a core command".into())),
    }
}

/// The refusal of a key not served here (or frozen for a move).
fn moved<M: KvMode>(sh: &Shell<KvOf<M>>) -> KvReply {
    KvReply::Err(CoreError::Moved { epoch: sh.map_epoch })
}

/// True if `key` may change now: served, and its unit (if any) active.
pub(crate) fn writable<M: KvMode>(sh: &Shell<KvOf<M>>, key: Key) -> bool {
    served(sh, key) && sh.units.get(&bkey(key)).is_none_or(|u| u.status == UnitStatus::Active)
}

fn put<M: KvMode>(sh: &mut Shell<KvOf<M>>, key: Key, value: u64, if_version: Option<u64>) -> KvReply {
    if !writable(sh, key) {
        return moved(sh);
    }
    let slot = sh.units.slot(bkey(key));
    let version = slot.get().map_or(0, |u| u.version);
    if if_version.is_some_and(|v| v != version) {
        return KvReply::Conflict { version };
    }
    slot.edit(|u| {
        // The first put creates the key (a blank unit a move or freeze
        // made does not count).
        if u.version == 0 {
            u.balance = INITIAL_BALANCE;
        }
        u.version += 1;
        u.value = value;
        KvReply::Done { version: u.version }
    })
}

fn debit<M: KvMode>(sh: &mut Shell<KvOf<M>>, from: Key, to: KeyAt, group: Option<GroupId>, amount: u64, fx: &mut Effects<KvOf<M>>) -> KvReply {
    if !writable(sh, from) {
        return moved(sh);
    }
    let Some(u) = sh.units.get(&bkey(from)) else { return KvReply::Err(CoreError::NotFound) };
    if u.balance < amount {
        return KvReply::Err(CoreError::Invalid("balance too low".into()));
    }
    let version = u.version;
    sh.units.edit(bkey(from), |u| u.balance -= amount);
    let item = KvItem::Credit { from: KeyAt { key: from, dc: sh.dc }, amount };
    sh.outbox.enqueue(from, to, group, item, &mut fx.outbox);
    KvReply::Done { version }
}

/// One entry of `stream`: the shell keeps the stream's
/// marks, blocks and bounces (`Shell::apply_inbound`); an entry it hands
/// over is taken here, or bounces while its key is not writable here or it
/// was prepared unresolved. A refund goes to `back`.
fn deliver<M: KvMode>(sh: &mut Shell<KvOf<M>>, stream: StreamKey, entry: StreamEntry<KvItem>, acked: StreamSeq, unresolved: bool, back: Option<GroupId>, fx: &mut Effects<KvOf<M>>) -> KvReply {
    let take_it = |sh: &mut Shell<KvOf<M>>, e: &StreamEntry<KvItem>, fx: &mut Effects<KvOf<M>>| {
        (!unresolved && writable(sh, e.key)).then(|| take(sh, e.key, &e.item, back, fx))
    };
    match sh.apply_inbound(stream, entry.seq, acked, std::iter::once(&entry), fx, take_it) {
        Ok(last) => last.unwrap_or(KvReply::Done { version: 0 }),
        Err(why) => KvReply::Err(CoreError::Invalid(why.into())),
    }
}

/// An entry this group takes: a credit to an existing key (one put at
/// least once) adds to its balance, to a missing one goes back as a
/// refund to the group its sender is in; a refund adds; a stamp sets an
/// existing key's value.
fn take<M: KvMode>(sh: &mut Shell<KvOf<M>>, key: Key, item: &KvItem, back: Option<GroupId>, fx: &mut Effects<KvOf<M>>) -> KvReply {
    match item {
        KvItem::Credit { from, amount } => {
            // A unit may stand for a key never put (a move or freeze makes
            // a blank one): only a put creates the key.
            if sh.units.get(&bkey(key)).is_none_or(|u| u.version == 0) {
                sh.outbox.enqueue(key, *from, back, KvItem::Refund { amount: *amount }, &mut fx.outbox);
                return KvReply::Done { version: 0 };
            }
            sh.units.edit(bkey(key), |u| {
                u.balance += amount;
                KvReply::Done { version: u.version }
            })
        }
        KvItem::Refund { amount } => sh.units.edit(bkey(key), |u| {
            u.balance += amount;
            KvReply::Done { version: u.version }
        }),
        KvItem::Stamp { value } => {
            if sh.units.get(&bkey(key)).is_none_or(|u| u.version == 0) {
                return KvReply::Done { version: 0 };
            }
            sh.units.edit(bkey(key), |u| {
                u.value = *value;
                KvReply::Done { version: u.version }
            })
        }
    }
}
