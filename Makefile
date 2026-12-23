.PHONY: all verify install bench profile dst mutants fuzz baseline baseline-build
all:
	cargo build --locked --release

verify:
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked --workspace --release
	! cargo tree --locked -p ai-deals-core -e normal --prefix none | grep -qE '^(tokio|reqwest|hyper|mio|socket2|axum|ureq) '

dst:
	DST_SEEDS=$${DST_SEEDS:-100000} cargo test --locked --release -p ai-deals-core --test dst -- --nocapture

bench:
	cargo bench --locked -p ai-deals-core --bench core

baseline-build:
	nice -n 10 cargo build --locked --offline --release --example baseline --target-dir target/baseline -j 2

baseline: baseline-build
	target/baseline/release/examples/baseline suite $(BASELINE_ARGS)

profile:
	bin=$$(cargo bench --locked -p ai-deals-core --bench core --profile profiling --no-run --message-format=json 2>/dev/null | jq -r 'select(.executable != null) | .executable' | tail -1); \
	valgrind --tool=callgrind --callgrind-out-file=/tmp/ai-deals.callgrind -- $$bin --bench --profile-time 2 $${FILTER:-} >/dev/null && \
	callgrind_annotate --inclusive=no /tmp/ai-deals.callgrind | head -60

mutants:
	DST_SEEDS=256 cargo mutants --package ai-deals-core -j 3

fuzz:
	cd fuzz && for t in core_ops book_parse wire_body wire_stream; do cargo +nightly fuzz run --fuzz-dir . $$t -- -max_total_time=$${FUZZ_SECS:-120} || exit 1; done

install:
	cargo install --locked --path . --root $(HOME)/.local --force
	install -Dm644 systemd/user/ai-deals-router.service $(HOME)/.config/systemd/user/ai-deals-router.service
	-systemctl --user disable --now ai-deals-heartbeat.timer
	rm -f $(HOME)/.config/systemd/user/ai-deals-heartbeat.timer $(HOME)/.config/systemd/user/ai-deals-heartbeat.service
	systemctl --user daemon-reload
	systemctl --user enable --now ai-deals-router.service
	systemctl --user restart ai-deals-router.service
