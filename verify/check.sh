#!/bin/sh
# Every formal check. Stops at the first one that fails.
set -eu
cd "$(dirname "$0")"
mkdir -p out
cargo test --locked
cargo kani --output-format terse
verus/splice.sh >out/splice.rs
# Two std calls are trusted, marked TRUSTED in splice_proof.rs. No more may appear.
[ "$(grep -cE 'external|assume|admit' out/splice.rs)" = 3 ]
(cd out && verus splice.rs && verus --no-cheating ../verus/queue.rs)
cd tla
for run in "HoldFlush.cfg Bounds.tla" "HoldFlush.cfg BoundsLiterals.tla" "HoldFlushWide.cfg BoundsNumbers.tla"; do
    tlc -workers 2 -noGenerateSpecTE -lncheck final -metadir ../out/tlc -config $run
done
