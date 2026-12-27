#!/bin/sh
# Puts one fault at a time into a copy and expects the check to fail.
# The worktree is never edited. Optional argument: kani, verus or tla.
set -eu
cd "$(dirname "$0")"
here=$PWD
copy=$(mktemp -d "${TMPDIR:-/tmp}/verify-faults.XXXXXX")
trap 'rm -rf "$copy"' EXIT
missed=0

# fault NAME FILE FROM TO EXPECTED COMMAND...
fault() {
    name=$1 file=$2 from=$3 to=$4 expected=$5
    shift 5
    rm -rf "$copy/src" "$copy/verify"
    mkdir -p "$copy/src/scrub" "$copy/verify"
    cp ../src/scrub/span.rs "$copy/src/scrub/"
    cp -r Cargo.toml Cargo.lock memchr src verus tla "$copy/verify/"
    FROM=$from TO=$to perl -0pi -e 's/\Q$ENV{FROM}\E/$ENV{TO}/ or die "no such text\n"' "$copy/$file"
    if (cd "$copy/verify" && "$@") >"$copy/log" 2>&1; then
        echo "MISSED  $name"
        missed=1
    elif grep -qF -- "$expected" "$copy/log"; then
        echo "caught  $name: $(grep -F -- "$expected" "$copy/log" | head -1)"
    else
        echo "BROKEN  $name: failed for another reason"
        grep -m 4 -E 'Error:|VERIFICATION' "$copy/log" || true
        tail -15 "$copy/log"
        missed=1
    fi
}
span=src/scrub/span.rs
harness() { cargo kani --output-format terse --harness "$1"; }
spliced() { verus/splice.sh >splice.rs && verus splice.rs; }
queue() { verus --no-cheating verus/queue.rs; }
model() {
    cd tla
    tlc -workers 2 -noGenerateSpecTE -lncheck final -metadir "$copy/tlc" -config "${1:-HoldFlush.cfg}" "${2:-Bounds.tla}"
}

if [ "${1:-kani}" = kani ]; then
    failed='VERIFICATION:- FAILED'
    fault 'floor returns at' $span '.find(|at| text.is_char_boundary(*at))' '.next()' "$failed" harness floor_
    fault 'word_start one short' $span 'at + c.len_utf8())' 'at + 1)' "$failed" harness word_start_
    fault 'whole_chars keeps a cut char' $span 'e.error_len().is_none()' 'e.error_len().is_some()' "$failed" harness whole_chars_
    fault 'literal_across looks one byte too far back' $span 'literal.len().saturating_sub(1)' 'literal.len()' "$failed" harness literal_across_
    fault 'changed counts the suffix over the prefix' $span '&mut before[prefix..].chars().rev()' '&mut before.chars().rev()' "$failed" harness changed_
    fault 'number_groups_start eats a space too many' $span 'end = from;' 'end = from.saturating_sub(1);' "$failed" harness number_groups_
    fault 'an extension may take nothing' $span 'phone.len() < text.len() && ends_in_phone' 'ends_in_phone' "$failed" harness before_extension_
    fault 'splice repeats the edited bytes' $span 'done = at.end;' 'done = at.start;' "$failed" harness splice_
    fault 'string_end stops on the quote' $span 'return at;' 'return at - 1;' "$failed" harness string_end_stops_
    fault 'string_end steps past a backslash' $span 'at = bytes.len().min(at + 1);' 'at += 1;' "$failed" harness string_end_on_
    fault 'open_token starts one early' $span '(from.max(bytes.len() - run)..bytes.len())' '(from.max(bytes.len() - run)..bytes.len()).map(|at| at.saturating_sub(1))' "$failed" harness open_token_
fi
if [ "${1:-verus}" = verus ]; then
    fault 'splice repeats the edited bytes' $span 'done = at.end;' 'done = at.start;' 'error: invariant not satisfied' spliced
    fault 'a line costs 255' verify/verus/queue.rs 'LINE_COST: usize = 256' 'LINE_COST: usize = 255' 'error: postcondition not satisfied' queue
fi
if [ "${1:-tla}" = tla ]; then
    tla=verify/tla/HoldFlush.tla cfg=verify/tla/HoldFlush.cfg
    fault 'a flush sends an incomplete key' $cfg 'MarkIncomplete = TRUE' 'MarkIncomplete = FALSE' 'Invariant NoSecretLeaves is violated' model
    fault 'the forced release keeps too little' $cfg 'Overlap = 2' 'Overlap = 1' 'Invariant NoSecretLeaves is violated' model
    fault 'a flush does not skip the rest' $cfg 'SkipAfterFlush = TRUE' 'SkipAfterFlush = FALSE' 'Invariant NoSecretLeaves is violated' model
    fault 'a flush forgets half an end line' $cfg 'KeepEndTail = TRUE' 'KeepEndTail = FALSE' 'Invariant CleanTextIsKept is violated' model
    fault 'lines leave in the wrong order' $tla 'out[c] \o TextOf(lines, c)' 'TextOf(lines, c) \o out[c]' 'Invariant CleanTextKeepsItsOrder is violated' model
    fault 'a secret is cut without a mark' $tla '<<Mark>> \o Clean' '<<>> \o Clean' 'Invariant EverySecretLeavesAMark is violated' model
    fault 'the queue cap is ignored' $tla 'Cost(x.queue) > MaxQueued' 'Cost(x.queue) > 2 * MaxQueued' 'Invariant MemoryIsBounded is violated' model
    fault 'a line is decided too early' $tla '!.u = @ - (stop - start)' '!.u = 0' 'Invariant CleanTextIsKept is violated' model
    fault 'groups of a spaced number are released' $tla 'IF UsePii THEN NumberGroupsStart(held, base) ELSE base' 'base' 'Invariant NoSecretLeaves is violated' model HoldFlushWide.cfg BoundsNumbers.tla
    fault 'a flush sends half a number' $tla 'UsePii /\ OpenNumber(joined) # 0' 'FALSE' 'Invariant NoSecretLeaves is violated' model HoldFlushWide.cfg BoundsNumbers.tla
    fault 'the start of a literal is released' $tla 'LiteralStart(held, lo)' 'lo' 'Invariant NoSecretLeaves is violated' model HoldFlush.cfg BoundsLiterals.tla
    fault 'nobody has to settle after the end' $tla '/\ \A c \in Channels : WF_vars(SettleOne(c))' '' 'Temporal propert' model
fi
exit $missed
