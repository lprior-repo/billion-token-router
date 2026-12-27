//! Lemmas for the shipped `splice`. `splice.sh` appends the function itself.

use std::ops::Range;
use vstd::prelude::*;
use vstd::utf8::encode_utf8;

verus! {

type Edit = (Range<usize>, String);

/// Edits are non-empty, inside `raw`, and no two overlap. Any order.
spec fn apart(raw: Seq<u8>, edits: Seq<Edit>) -> bool {
    &&& forall|i: int| 0 <= i < edits.len() ==> #[trigger] edits[i].0.start < edits[i].0.end <= raw.len()
    &&& forall|i: int, j: int| 0 <= i < edits.len() && 0 <= j < edits.len() && i != j ==>
        #[trigger] edits[i].0.end <= #[trigger] edits[j].0.start || edits[j].0.end <= edits[i].0.start
}

spec fn inside(edits: Seq<Edit>, at: int) -> bool {
    exists|i: int| 0 <= i < edits.len() && #[trigger] edits[i].0.start <= at < edits[i].0.end
}

/// Where each output byte came from: `Some(at)` is `raw[at]`, `None` is replacement text.
spec fn copied(from: int, to: int) -> Seq<Option<int>> {
    Seq::new((to - from) as nat, |k: int| Some(from + k))
}

spec fn end_of(edits: Seq<Edit>, n: int) -> int {
    if n <= 0 { 0 } else { edits[n - 1].0.end as int }
}

spec fn origins(edits: Seq<Edit>, n: int) -> Seq<Option<int>>
    decreases n,
{
    if n <= 0 {
        Seq::empty()
    } else {
        origins(edits, n - 1)
            + copied(end_of(edits, n - 1), edits[n - 1].0.start as int)
            + Seq::new(encode_utf8(edits[n - 1].1@).len(), |k: int| None)
    }
}

/// `made` holds each byte of `raw[..upto]` outside the edits, once, in order, and no byte from inside.
spec fn faithful(raw: Seq<u8>, edits: Seq<Edit>, made: Seq<u8>, from: Seq<Option<int>>, upto: int) -> bool {
    &&& made.len() == from.len()
    &&& forall|k: int| 0 <= k < from.len() && (#[trigger] from[k]) is Some ==> {
        &&& 0 <= from[k]->0 < upto
        &&& made[k] == raw[from[k]->0]
        &&& !inside(edits, from[k]->0)
    }
    &&& forall|j: int, k: int| 0 <= j < k < from.len() && (#[trigger] from[j]) is Some && (#[trigger] from[k]) is Some
        ==> from[j]->0 < from[k]->0
    &&& forall|at: int| 0 <= at < upto && !(#[trigger] inside(edits, at)) ==> from.contains(Some(at))
}

/// TRUSTED: the bytes of a `String` are the UTF-8 encoding of its text.
pub assume_specification[ String::as_bytes ](text: &String) -> (bytes: &[u8])
    ensures
        bytes@ == encode_utf8(text@),
;

/// TRUSTED: the shipped sort line, with what std promises about it.
#[verifier::external_body]
fn sort_by_start(edits: &mut Vec<Edit>) -> (order: Ghost<Seq<int>>)
    ensures
        final(edits).len() == old(edits).len(),
        order@.len() == old(edits).len(),
        forall|i: int| 0 <= i < order@.len() ==> 0 <= #[trigger] order@[i] < order@.len()
            && final(edits)@[i] == old(edits)@[order@[i]],
        forall|i: int, j: int| 0 <= i < j < order@.len() ==> #[trigger] order@[i] != #[trigger] order@[j],
        forall|i: int| 0 <= i < order@.len() ==> #[trigger] order@.contains(i),
        forall|i: int, j: int| 0 <= i <= j < order@.len() ==>
            #[trigger] final(edits)@[i].0.start <= #[trigger] final(edits)@[j].0.start,
{
    edits.sort_unstable_by_key(|(at, _)| at.start);
    Ghost::assume_new()
}

spec fn in_order(raw: Seq<u8>, edits: Seq<Edit>) -> bool {
    &&& forall|i: int| 0 <= i < edits.len() ==> #[trigger] edits[i].0.start < edits[i].0.end <= raw.len()
    &&& forall|i: int, j: int| 0 <= i < j < edits.len() ==>
        #[trigger] edits[i].0.end <= #[trigger] edits[j].0.start
}

proof fn sorting_changes_no_edit(raw: Seq<u8>, given: Seq<Edit>, sorted: Seq<Edit>, order: Seq<int>)
    requires
        apart(raw, given),
        sorted.len() == given.len(),
        order.len() == given.len(),
        forall|i: int| 0 <= i < order.len() ==> 0 <= #[trigger] order[i] < order.len()
            && sorted[i] == given[order[i]],
        forall|i: int, j: int| 0 <= i < j < order.len() ==> #[trigger] order[i] != #[trigger] order[j],
        forall|i: int| 0 <= i < order.len() ==> #[trigger] order.contains(i),
        forall|i: int, j: int| 0 <= i <= j < order.len() ==>
            #[trigger] sorted[i].0.start <= #[trigger] sorted[j].0.start,
    ensures
        in_order(raw, sorted),
        forall|at: int| inside(sorted, at) == inside(given, at),
{
    assert forall|i: int| 0 <= i < sorted.len() implies
        #[trigger] sorted[i].0.start < sorted[i].0.end <= raw.len() by {
        assert(sorted[i] == given[order[i]]);
        assert(given[order[i]].0.start < given[order[i]].0.end);
    }
    assert forall|i: int, j: int| 0 <= i < j < sorted.len() implies
        #[trigger] sorted[i].0.end <= #[trigger] sorted[j].0.start by {
        assert(order[i] != order[j]);
        assert(given[order[i]].0.end <= given[order[j]].0.start
            || given[order[j]].0.end <= given[order[i]].0.start);
        assert(sorted[i].0.start <= sorted[j].0.start);
        assert(sorted[j].0.start < sorted[j].0.end);
    }
    assert forall|at: int| inside(sorted, at) == inside(given, at) by {
        if inside(sorted, at) {
            let i = choose|i: int| 0 <= i < sorted.len() && #[trigger] sorted[i].0.start <= at < sorted[i].0.end;
            assert(given[order[i]].0.start <= at);
        }
        if inside(given, at) {
            let i = choose|i: int| 0 <= i < given.len() && #[trigger] given[i].0.start <= at < given[i].0.end;
            assert(order.contains(i));
            let k = choose|k: int| 0 <= k < order.len() && order[k] == i;
            assert(sorted[k] == given[order[k]]);
            assert(sorted[k].0.start <= at);
        }
    }
}

/// One round of the loop: the gap up to edit `n`, then its replacement text.
proof fn one_more_edit(raw: Seq<u8>, edits: Seq<Edit>, made: Seq<u8>, n: int)
    requires
        in_order(raw, edits),
        0 <= n < edits.len(),
        faithful(raw, edits, made, origins(edits, n), end_of(edits, n)),
    ensures
        end_of(edits, n) <= edits[n].0.start,
        faithful(raw, edits,
            made + raw.subrange(end_of(edits, n), edits[n].0.start as int) + encode_utf8(edits[n].1@),
            origins(edits, n + 1), end_of(edits, n + 1)),
{
    let gap = raw.subrange(end_of(edits, n), edits[n].0.start as int);
    if n > 0 {
        assert(edits[n - 1].0.end <= edits[n].0.start);
    }
    the_gap_is_outside(raw, edits, made, origins(edits, n), n, edits[n].0.start as int);
    let from = origins(edits, n) + copied(end_of(edits, n), edits[n].0.start as int);
    let blank = Seq::new(encode_utf8(edits[n].1@).len(), |k: int| None::<int>);
    let all = origins(edits, n + 1);
    assert(all =~= from + blank);
    assert forall|at: int| 0 <= at < end_of(edits, n + 1) && !(#[trigger] inside(edits, at))
        implies all.contains(Some(at)) by {
        if at >= edits[n].0.start {
            assert(edits[n].0.start <= at < edits[n].0.end);
        }
        assert(from.contains(Some(at)));
        let k = choose|k: int| 0 <= k < from.len() && from[k] == Some(at);
        assert(all[k] == Some(at));
    }
    assert(edits[n].0.start < edits[n].0.end);
}

/// Copying `raw[end_of(n)..to]` keeps the output faithful while no edit starts before `to`.
proof fn the_gap_is_outside(raw: Seq<u8>, edits: Seq<Edit>, made: Seq<u8>, from: Seq<Option<int>>, n: int, to: int)
    requires
        in_order(raw, edits),
        0 <= n <= edits.len(),
        end_of(edits, n) <= to <= raw.len(),
        n < edits.len() ==> to <= edits[n].0.start,
        faithful(raw, edits, made, from, end_of(edits, n)),
    ensures
        faithful(raw, edits, made + raw.subrange(end_of(edits, n), to), from + copied(end_of(edits, n), to), to),
{
    let start = end_of(edits, n);
    let all = from + copied(start, to);
    assert forall|at: int| start <= at < to implies !(#[trigger] inside(edits, at)) by {
        if inside(edits, at) {
            let i = choose|i: int| 0 <= i < edits.len() && #[trigger] edits[i].0.start <= at < edits[i].0.end;
            if i < n - 1 {
                assert(edits[i].0.end <= edits[n - 1].0.start);
                assert(edits[n - 1].0.start < edits[n - 1].0.end);
            } else if i > n {
                assert(edits[n].0.end <= edits[i].0.start);
                assert(edits[n].0.start < edits[n].0.end);
            }
        }
    }
    assert forall|at: int| 0 <= at < to && !(#[trigger] inside(edits, at)) implies all.contains(Some(at)) by {
        if at < start {
            let k = choose|k: int| 0 <= k < from.len() && from[k] == Some(at);
            assert(all[k] == Some(at));
        } else {
            assert(all[from.len() + at - start] == Some(at));
        }
    }
}

/// What the caller gets: some map from output bytes to raw bytes that is faithful over all of `raw`.
spec fn spliced(raw: Seq<u8>, edits: Seq<Edit>, made: Seq<u8>) -> bool {
    exists|from: Seq<Option<int>>| faithful(raw, edits, made, from, raw.len() as int)
}

proof fn the_tail_completes_it(raw: Seq<u8>, given: Seq<Edit>, sorted: Seq<Edit>, made: Seq<u8>, done: int)
    requires
        in_order(raw, sorted),
        forall|at: int| inside(sorted, at) == inside(given, at),
        done == end_of(sorted, sorted.len() as int) <= raw.len(),
        faithful(raw, sorted, made, origins(sorted, sorted.len() as int), done),
    ensures
        spliced(raw, given, made + raw.subrange(done, raw.len() as int)),
{
    let n = sorted.len() as int;
    the_gap_is_outside(raw, sorted, made, origins(sorted, n), n, raw.len() as int);
    let from = origins(sorted, n) + copied(done, raw.len() as int);
    assert(faithful(raw, given, made + raw.subrange(done, raw.len() as int), from, raw.len() as int));
}
