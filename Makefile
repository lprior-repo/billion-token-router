# Requires rustup target add wasm32-unknown-unknown and wasm-bindgen-cli 0.2.130.
.PHONY: all policy verify
all: policy
	cargo build --locked

policy:
	cargo build --locked --lib --profile policy --target wasm32-unknown-unknown --target-dir target
	wasm-bindgen --target web --out-dir omp/generated --out-name policy target/wasm32-unknown-unknown/policy/ai_deals.wasm

verify: policy
	cargo fmt --check
	cargo clippy --locked --all-targets -- -D warnings
	cargo clippy --locked --lib --target wasm32-unknown-unknown -- -D warnings
	cargo test --locked
	bun test routing.test.ts
