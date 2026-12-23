.PHONY: all verify install install-macos bench profile dst mutants fuzz baseline baseline-build
UNIT_DIR := $(HOME)/.config/systemd/user
STATE_DIR := $(HOME)/.local/state
UNITS := billion-token-router.service billion-token-router-scan.service billion-token-router-scan.timer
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
	valgrind --tool=callgrind --callgrind-out-file=/tmp/billion-token-router.callgrind -- $$bin --bench --profile-time 2 $${FILTER:-} >/dev/null && \
	callgrind_annotate --inclusive=no /tmp/billion-token-router.callgrind | head -60

mutants:
	DST_SEEDS=256 cargo mutants --package ai-deals-core -j 3

fuzz:
	cd fuzz && for t in core_ops book_parse wire_body wire_stream; do cargo +nightly fuzz run --fuzz-dir . $$t -- -max_total_time=$${FUZZ_SECS:-120} || exit 1; done

install:

install-macos:
	cargo install --locked --path . --root $(HOME)/.local --force
	mkdir -p $(HOME)/Library/LaunchAgents $(HOME)/.local/state/billion-token-router
	sed 's|/Users/REPLACE_ME|$(HOME)|g' launchd/com.surplus.billion-token-router.plist > $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router.plist
	sed 's|/Users/REPLACE_ME|$(HOME)|g' launchd/com.surplus.billion-token-router-scan.plist > $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router-scan.plist
	launchctl bootout gui/$$(id -u) $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router.plist 2>/dev/null || true
	launchctl bootout gui/$$(id -u) $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router-scan.plist 2>/dev/null || true
	launchctl bootstrap gui/$$(id -u) $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router.plist
	launchctl bootstrap gui/$$(id -u) $(HOME)/Library/LaunchAgents/com.surplus.billion-token-router-scan.plist
	launchctl kickstart -k gui/$$(id -u)/com.surplus.billion-token-router
	launchctl kickstart -k gui/$$(id -u)/com.surplus.billion-token-router.scan

install:
	cargo install --locked --path . --root $(HOME)/.local --force
	install -Dm644 -t $(UNIT_DIR) $(addprefix systemd/user/,$(UNITS))
	# Retire the units, binary and state folder from before the rename.
	-systemctl --user disable --now ai-deals-heartbeat.timer
	-systemctl --user disable --now ai-deals.timer
	-systemctl --user disable --now ai-deals-router.service
	cd $(UNIT_DIR) && rm -f ai-deals-router.service ai-deals.service ai-deals.timer ai-deals-heartbeat.service ai-deals-heartbeat.timer
	if [ -x $(HOME)/.local/bin/ai-deals ]; then cargo uninstall --root $(HOME)/.local ai-deals; fi
	if [ -d $(STATE_DIR)/ai-deals ] && [ ! -e $(STATE_DIR)/billion-token-router ]; then mv $(STATE_DIR)/ai-deals $(STATE_DIR)/billion-token-router; fi
	systemctl --user daemon-reload
	systemctl --user enable --now billion-token-router.service billion-token-router-scan.timer
	systemctl --user restart billion-token-router.service
	-systemctl --user start billion-token-router-scan.service
