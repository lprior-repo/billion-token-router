#!/bin/sh
# Writes a Verus file whose `splice` is the text of src/scrub/span.rs plus proof
# annotations. Every line it touches must be there exactly once, or it stops.
set -eu
cd "$(dirname "$0")"
source=${1:-../../src/scrub/span.rs}
body=$(sed -n '/^pub(super) fn splice(/,/^}/p' "$source")

once() {
    [ "$(printf '%s\n' "$body" | grep -cF -- "$1")" = 1 ] || {
        echo "splice.sh: the shipped splice no longer has one line with: $1" >&2
        exit 1
    }
}
once 'pub(super) fn splice(raw: &[u8], mut edits: Vec<Edit>, out: &mut Vec<u8>) {'
once '    edits.sort_unstable_by_key(|(at, _)| at.start);'
once '    let mut done = 0;'
once '    for (at, text) in edits {'
once '    out.extend_from_slice(&raw[done..]);'

cat splice_proof.rs
printf '%s\n' "$body" | awk '
/^pub\(super\) fn splice/ {
    sub(/^pub\(super\) /, ""); sub(/ \{$/, ""); print
    print "    requires"
    print "        apart(raw@, edits@),"
    print "    ensures"
    print "        final(out)@.len() >= old(out)@.len(),"
    print "        final(out)@.take(old(out)@.len() as int) == old(out)@,"
    print "        spliced(raw@, edits@, final(out)@.skip(old(out)@.len() as int)),"
    print "{"
    print "    let ghost given = edits@;"
    print "    let ghost before = out@;"
    next
}
/edits.sort_unstable_by_key/ {
    print "    let order = sort_by_start(&mut edits);"
    print "    let ghost sorted = edits@;"
    print "    proof { sorting_changes_no_edit(raw@, given, sorted, order@); }"
    print "    let ghost mut made = Seq::<u8>::empty();"
    next
}
/for \(at, text\) in edits \{/ {
    print "    for (at, text) in it: edits"
    print "        invariant"
    print "            in_order(raw@, sorted),"
    print "            it.elements == sorted,"
    print "            0 <= it.pos <= sorted.len(),"
    print "            done == end_of(sorted, it.pos),"
    print "            done <= raw.len(),"
    print "            out@ =~= before + made,"
    print "            faithful(raw@, sorted, made, origins(sorted, it.pos), done as int),"
    print "    {"
    print "        proof {"
    print "            one_more_edit(raw@, sorted, made, it.pos);"
    print "            made = made + raw@.subrange(done as int, at.start as int) + encode_utf8(text@);"
    print "        }"
    next
}
/&raw\[done\.\.\]/ {
    sub(/done\.\.\]/, "done..raw.len()]"); print
    print "    proof {"
    print "        the_tail_completes_it(raw@, given, sorted, made, done as int);"
    print "        assert(out@.skip(before.len() as int) =~= made + raw@.subrange(done as int, raw.len() as int));"
    print "        assert(out@.take(before.len() as int) =~= before);"
    print "    }"
    next
}
{ print }'
printf '\n} // verus!\nfn main() {}\n'
