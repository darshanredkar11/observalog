.PHONY: help build build-brain build-ui test test-brain test-ui clippy clean run-brain run-ui start stop

BRAIN_DIR := observalog-brain
UI_DIR := docs/lite/dashboard
DATABASE_URL ?= postgres://$(USER)@localhost:5432/observalog_k8s_soak
LITE_INGEST_TOKEN ?= kiri-k8s-soak-token-0123456789abcdef
LISTEN_ADDR ?= 0.0.0.0:4000
UI_PORT ?= 4173

export CARGO_INCREMENTAL ?= 0

help:
	@echo "ObservaLog Lite native targets (no Docker):"
	@echo "  make build       - Build release Brain binary + production UI dist"
	@echo "  make test        - Run Rust clippy/tests + Playwright dashboard tests"
	@echo "  make clean       - Remove debug Rust target cache and UI dist"
	@echo "  make run-brain   - Run native observalog-brain on $(LISTEN_ADDR)"
	@echo "  make run-ui      - Serve built dashboard UI on 127.0.0.1:$(UI_PORT)"
	@echo "  make stop        - Stop local Brain and UI processes"

build: build-brain build-ui

build-brain:
	cd $(BRAIN_DIR) && CARGO_INCREMENTAL=0 cargo build --release

build-ui:
	cd $(UI_DIR) && npm run build

clippy:
	cd $(BRAIN_DIR) && CARGO_INCREMENTAL=0 cargo clippy --all-targets -- -D warnings

test-brain: clippy
	cd $(BRAIN_DIR) && CARGO_INCREMENTAL=0 cargo test

test-ui: build-ui
	cd $(UI_DIR) && npx playwright test

test: test-brain test-ui

clean:
	rm -rf $(BRAIN_DIR)/target/debug $(UI_DIR)/dist

run-brain:
	cd $(BRAIN_DIR) && DATABASE_URL="$(DATABASE_URL)" LITE_INGEST_TOKEN="$(LITE_INGEST_TOKEN)" LISTEN_ADDR="$(LISTEN_ADDR)" RUST_LOG="$${RUST_LOG:-info}" ./target/release/observalog-brain

run-ui:
	python3 -m http.server $(UI_PORT) --bind 127.0.0.1 --directory $(UI_DIR)/dist

start: build
	@echo "Run 'make run-brain' and 'make run-ui' in separate shells, or launch via supervisor."

stop:
	@pkill -f "target/release/observalog-brain" 2>/dev/null || true
	@pkill -f "http.server $(UI_PORT)" 2>/dev/null || true
