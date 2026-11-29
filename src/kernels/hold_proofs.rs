//! A consumer whose fold is the only full copy (`ForeignPolicy::Hold`), proven with no bound: any number of keys and writes.
//! The unbounded statement for the one thing `fleet_proofs` does not cover: a node that must never be repaired.
//!
//! # What is proven
//!
//! The decision is `protocol::foreign_action` (its `*_spec` table below; the kernel's own `ensures` says the code equals it), called
//! by `repair::run_watch` on every foreign cursor, resume-time or mid-watch, and on a cursor-less fold of another incarnation.
//! Under `Hold` the shell's whole effect is to end the watch with `KvError::Foreign`: it sends the fold no repair request, so
//! no delete, put or cursor commit follows. The proofs below take that effect as the spec of the shell (`foreign_step`).
//!
//! * [`a_held_fold_keeps_every_key_on_a_foreign_cursor`]: whatever repair is armed, whatever the repair would have left, a held
//!   fold and its cursor are exactly what they were.
//! * [`a_held_fold_is_complete_at_its_old_cursor_until_adopted`]: the fleet's invariant (`fleet_proofs::complete`), restated
//!   for a held consumer: a fold of the old stream, complete at its cursor, stays so over every foreign detection and every
//!   restart, for as long as it is not adopted.
//! * [`folding_a_new_stream_over_a_held_fold`], [`a_key_the_new_stream_deletes_is_deleted`]: once adopted
//!   (`protocol::adopted_position`: the resume position before the first revision of the new stream), the fold folds the new
//!   stream normally: a key the new stream wrote is exactly the truth of the new stream, and a key it later deletes is deleted.
//!   A key the new stream never wrote keeps its entry: removing one is the caller's, never the watch's.
//!
//! `protocol::an_adopted_position_is_the_new_streams_and_precedes_it` is the liveness partner of the hold: the resume after an
//! adoption is admitted by the new stream.

use crate::kernels::fleet_proofs::*;
use crate::kernels::protocol::*;
use vstd::prelude::*;

verus! {

/// A consumer's persisted fold and the position of the stream it was folded to.
pub struct Held {
    pub fold: Fold,
    pub cursor: nat,
}

/// What the shell leaves of the fold after one foreign cursor: the repair's result (`repaired`: anything) when the kernel says
/// repair, and the fold untouched for a refusal and for a hold (the watch ends before any request reaches the fold).
pub open spec fn foreign_step(policy: ForeignPolicy, mode: RepairMode, n: Held, repaired: Held) -> Held {
    match foreign_action_spec(policy, mode) {
        ForeignAction::Repair => repaired,
        _ => n,
    }
}

/// THEOREM (a hold never removes a key): on a foreign cursor a held fold, under any armed repair and whatever the repair
/// would have done, keeps every entry and its cursor.
pub proof fn a_held_fold_keeps_every_key_on_a_foreign_cursor(mode: RepairMode, n: Held, repaired: Held, k: nat)
    ensures
        (foreign_step(ForeignPolicy::Hold, mode, n, repaired).fold)(k) == (n.fold)(k),
        foreign_step(ForeignPolicy::Hold, mode, n, repaired).cursor == n.cursor,
{
}

/// The consumer's steps while held: a foreign cursor under any armed repair, and a restart (the persisted fold is what it was).
pub enum HeldAction {
    Foreign { mode: RepairMode },
    Restart,
}

pub open spec fn held_step(a: HeldAction, n: Held, repaired: Held) -> Held {
    match a {
        HeldAction::Foreign { mode } => foreign_step(ForeignPolicy::Hold, mode, n, repaired),
        HeldAction::Restart => n,
    }
}

/// THEOREM (the fleet invariant, for a held consumer): a fold of the old stream that is real and complete at its cursor stays
/// real and complete at that cursor over every foreign detection and restart, however the repair would have changed it, until
/// the caller adopts. (`fleet_proofs::finv` says the same of a node of the current incarnation; a held consumer's incarnation is
/// the dead one, and the invariant is what makes the fold safe to republish from.)
pub proof fn a_held_fold_is_complete_at_its_old_cursor_until_adopted(
    old: Log,
    a: HeldAction,
    n: Held,
    repaired: Held,
)
    requires
        ok_fold(n.fold, old.ops, n.cursor),
    ensures
        ok_fold(held_step(a, n, repaired).fold, old.ops, held_step(a, n, repaired).cursor),
{
}

/// A key is written within the first `b` revisions of `ops`.
pub open spec fn written_by(ops: Seq<Op>, b: nat, k: nat) -> bool {
    exists|j: int| 0 <= j && j < b && #[trigger] ops[j].key == k
}

/// THEOREM (an adopted fold folds the new stream normally): fold the new stream's first `b` writes over a held fold `g`. A key the
/// new stream wrote is exactly the new stream's truth at `b` (a put is the entry, a delete removes it); a key it did not write
/// keeps the held entry.
pub proof fn folding_a_new_stream_over_a_held_fold(g: Fold, ops: Seq<Op>, b: nat, k: nat)
    requires
        b <= ops.len(),
    ensures
        written_by(ops, b, k) ==> fold_range(g, ops, 0, b)(k) == truth(ops, b, k),
        !written_by(ops, b, k) ==> fold_range(g, ops, 0, b)(k) == g(k),
    decreases b,
{
    if b > 0 {
        let prev = (b - 1) as nat;
        folding_a_new_stream_over_a_held_fold(g, ops, prev, k);
        if ops[prev as int].key == k {
            assert(ops[prev as int].key == k);
            assert(written_by(ops, b, k));
        } else {
            if written_by(ops, b, k) {
                let j = choose|j: int| 0 <= j && j < b && #[trigger] ops[j].key == k;
                assert(j < prev as int);
                assert(written_by(ops, prev, k));
            }
            if written_by(ops, prev, k) {
                let j = choose|j: int| 0 <= j && j < prev && #[trigger] ops[j].key == k;
                assert(0 <= j && j < b && ops[j].key == k);
                assert(written_by(ops, b, k));
            }
        }
    }
}

/// No write to `k` in `[c, c2)`: the truth at `c2` is the truth at `c`.
pub proof fn truth_is_stable_without_writes(ops: Seq<Op>, c: nat, c2: nat, k: nat)
    requires
        c <= c2,
        c2 <= ops.len(),
        forall|j: int| c <= j && j < c2 ==> #[trigger] ops[j].key != k,
    ensures
        truth(ops, c2, k) == truth(ops, c, k),
    decreases c2 - c,
{
    if c2 > c {
        let prev = (c2 - 1) as nat;
        assert(ops[prev as int].key != k);
        truth_is_stable_without_writes(ops, c, prev, k);
    }
}

/// THEOREM (a key the new stream deletes is deleted): if revision `r <= b` of the new stream deletes `k` and nothing writes `k`
/// after it up to `b`, the adopted fold, folded to `b`, holds no entry for `k`, whatever it held before.
pub proof fn a_key_the_new_stream_deletes_is_deleted(g: Fold, ops: Seq<Op>, b: nat, r: nat, k: nat)
    requires
        b <= ops.len(),
        1 <= r,
        r <= b,
        ops[(r - 1) as int].key == k,
        !ops[(r - 1) as int].put,
        forall|j: int| r <= j && j < b ==> #[trigger] ops[j].key != k,
    ensures
        fold_range(g, ops, 0, b)(k) is None,
{
    folding_a_new_stream_over_a_held_fold(g, ops, b, k);
    assert(ops[(r - 1) as int].key == k);
    assert(written_by(ops, b, k));
    truth_is_stable_without_writes(ops, r, b, k);
}

} // verus!
