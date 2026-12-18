.PHONY: web bundle test
CARGO := cargo +1.100.0
export AENV_FONT_DIR ?= /usr/share/fonts/truetype/dejavu

# The CLI and Rust crate must use the same wasm-bindgen schema.
WASM_BINDGEN_VERSION = $(shell awk -F '"' '/^name = "wasm-bindgen"$$/ { getline; print $$2; exit }' Cargo.lock)

web:
	$(CARGO) build --locked --profile web --target wasm32-unknown-unknown
	@set -e; \
	cli=wasm-bindgen; \
	if [ "$$($$cli --version 2>/dev/null)" != "wasm-bindgen $(WASM_BINDGEN_VERSION)" ]; then \
		cli=target/tools/bin/wasm-bindgen; \
		if [ "$$($$cli --version 2>/dev/null)" != "wasm-bindgen $(WASM_BINDGEN_VERSION)" ]; then \
			$(CARGO) install --locked --root target/tools --bin wasm-bindgen \
				--version '=$(WASM_BINDGEN_VERSION)' wasm-bindgen-cli; \
		fi; \
	fi; \
	$$cli --target web --out-dir dist --out-name aenv-dashboard target/wasm32-unknown-unknown/web/aenv_dashboard.wasm
	gzip -nkf dist/aenv-dashboard_bg.wasm dist/aenv-dashboard.js
	cp index.html dist/

bundle: web
	cp dist/aenv-dashboard_bg.wasm.gz dist/aenv-dashboard.js.gz ../aenv-cli/src/dashboard/assets/

test:
	$(CARGO) test --locked
	$(CARGO) fmt --check
	$(CARGO) clippy --locked --all-targets -- -D warnings
	$(CARGO) clippy --locked --target wasm32-unknown-unknown -- -D warnings
