.PHONY: all verify verify-all verify-formal soak install install-macos bench profile dst mutants fuzz baseline baseline-build bench-scrub scrub-dst history-dst

all:
	cargo build --locked --release

verify:
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked --workspace --release
	! cargo tree --locked -p ai-deals-core -e normal --prefix none | grep -qE '^(tokio|reqwest|hyper|mio|socket2|axum|ureq) '

verify-all: override MAKEOVERRIDES =
verify-all: verify
	env -u DST_SEED $(MAKE) dst DST_SEEDS=100000
	env -u DST_SEED $(MAKE) scrub-dst DST_SEEDS=20000
	env -u DST_SEED $(MAKE) history-dst DST_SEEDS=8
	$(MAKE) soak
	$(MAKE) verify-formal

soak:
	cargo test --locked --release --test soak -- --include-ignored --test-threads=1
	cargo test --locked --release --test burst soak:: -- --include-ignored --test-threads=1
	cargo test --locked --release --test supervisor rolling_upgrade_at_cloud_capacity -- --ignored --exact

dst:
	DST_SEEDS=$${DST_SEEDS:-100000} cargo test --locked --release -p ai-deals-core --test dst -- --nocapture

history-dst:
	DST_SEEDS=$${DST_SEEDS:-8} cargo test --locked --release --lib observation::store::dst::history_dst -- --exact

scrub-dst:
	DST_SEEDS=$${DST_SEEDS:-20000} cargo test --locked --release --test scrub_dst

bench:
	cargo bench --locked -p ai-deals-core --bench core

bench-scrub:
	cargo bench --locked --bench scrub

baseline-build:
	nice -n 10 cargo build --locked --offline --release --example baseline --target-dir target/baseline -j 2

baseline: baseline-build
	target/baseline/release/examples/baseline suite $(BASELINE_ARGS)

profile:
	bin=$$(cargo bench --locked -p ai-deals-core --bench core --profile profiling --no-run --message-format=json 2>/dev/null | jq -r 'select(.executable != null) | .executable' | tail -1); \
	valgrind --tool=callgrind --callgrind-out-file=/tmp/billion-token-router.callgrind -- $$bin --bench --profile-time 2 $${FILTER:-} >/dev/null && \
	callgrind_annotate --inclusive=no /tmp/billion-token-router.callgrind | head -60

mutants:
	DST_SEEDS=256 cargo mutants --package ai-deals-core -j 3

fuzz:
	cd fuzz && for t in core_ops book_parse wire_body wire_stream scrub_engine scrub_body scrub_stream; do dict=; case $$t in scrub_*) dict=-dict=scrub.dict;; esac; cargo +nightly fuzz run --fuzz-dir . $$t -- $$dict -max_total_time=$${FUZZ_SECS:-120} || exit 1; done

install install-macos:
	sh scripts/install-unix.sh

verify-formal:
	verify/check.sh
