#!/bin/sh
# Every formal check. Stops at the first one that fails.
set -eu
cd "$(dirname "$0")"
mkdir -p out
cargo test --locked
(cd flux && cargo flux check --offline)
rustc --edition 2024 verus/history.rs -o out/history-gen
(cd .. && verify/out/history-gen)
(cd out && verus --no-cheating history.rs)
(cd tla && tlc -workers 2 -noGenerateSpecTE -lncheck final -metadir ../out/tlc-history -config History.cfg History.tla)
if [ "${1:-}" = history ]; then
    exec cargo kani -Z stubbing -j 1 --output-format terse --harness 'history::'
fi
rustc --edition 2024 verus/admission.rs -o out/admission-gen
(cd .. && verify/out/admission-gen)
(cd out && verus --no-cheating admission.rs)
cargo kani -Z stubbing --output-format terse
verus/splice.sh >out/splice.rs
# Two std calls are trusted, marked TRUSTED in splice_proof.rs. No more may appear.
[ "$(grep -cE 'external|assume|admit' out/splice.rs)" = 3 ]
(cd out && verus splice.rs && verus --no-cheating ../verus/queue.rs)
cd tla
for run in "HoldFlush.cfg Bounds.tla" "HoldFlush.cfg BoundsLiterals.tla" "HoldFlushWide.cfg BoundsNumbers.tla" "Admission.cfg Admission.tla" "Pages.cfg Pages.tla" "Pacing.cfg Pacing.tla" "Probe.cfg Probe.tla" "Scheduler.cfg Scheduler.tla"; do
    tlc -workers 2 -noGenerateSpecTE -lncheck final -metadir ../out/tlc -config $run
done
