# tower — developer task runner.
# Mirrors the quality gate in .github/workflows/ci.yml.
#
# Since the extension-system migration (spec 20) the engine is a single static
# binary with out-of-process *native* sidecar extensions (extensions/*). There is
# no WASM build step, no WASI SDK, and no wasm fixtures. Build workspace binaries
# before tests so the host can locate sidecars under target/debug/.

.DEFAULT_GOAL := help
.PHONY: help
.PHONY: build release
.PHONY: run
.PHONY: test semantic-index-durability-real-disk text-search-benchmark extension-cli-benchmark release-extension-validation-performance
.PHONY: quality fmt fmt-check clippy deny
.PHONY: dist install install-extensions
.PHONY: clean

BIN          := tower
PKG          := core_engine
# Distribution metadata is needed only when constructing an archive name.
VERSION      ?= v$(shell sed -n 's/^version = "\(.*\)"/\1/p' crates/$(PKG)/Cargo.toml | head -1)
HOST_TARGET  = $(shell rustc -vV | sed -n 's/^host: //p')
INSTALL_DIR  ?= $(HOME)/.local/bin

# `install-extensions` knobs.
#   EXTENSIONS  — reference extensions to install (space-separated; manifest dir names).
#   EXT_DEST    — discovery scope to install into. Default: local project scope.
#                 GLOBAL=1 selects the XDG global scope unless EXT_DEST is explicit.
#   EXT_PROFILE — release (default, deployable) or debug (fast, reuses dev build).
EXTENSIONS   ?= ast debug fmt lint lsp semantic_context agent_memory
ifeq ($(GLOBAL),1)
ifneq ($(strip $(XDG_DATA_HOME)),)
EXT_DEST     ?= $(XDG_DATA_HOME)/tower/extensions
else
EXT_DEST     ?= $(HOME)/.local/share/tower/extensions
endif
else
EXT_DEST     ?= .tower/extensions
endif
EXT_PROFILE  ?= release

##@ General
help: ## Show available targets
	@printf '%s\n' 'tower' 'Usage: make [target]'
	@awk -F ':' ' \
		/^##@ / { section = substr($$0, 5) } \
		/^[[:alnum:]_-]+:.*## / { \
			name[++count] = $$1; group[count] = section; \
			sub(/^[^:]+:[^#]*## /, ""); description[count] = $$0; \
			if (length(name[count]) > width) width = length(name[count]); \
		} \
		END { \
			for (i = 1; i <= count; i++) { \
				if (group[i] != group[i-1]) printf "\n%s\n", group[i]; \
				printf "  %-*s  %s\n", width, name[i], description[i]; \
			} \
		}' $(MAKEFILE_LIST)

##@ Build
build: ## Build the workspace (debug) — host + native extensions
	cargo build --workspace

release: ## Build the tower binary (release)
	cargo build --release -p $(PKG)

##@ Development
run: ## Run the MCP server over stdio (cargo run)
	cargo run -p $(PKG)

##@ Tests
# Parallel fixtures copy native sidecars. Prefer disk-backed scratch outside
# the checkout so fixture workspaces don't inherit the project's .towerignore.
ifndef TMPDIR
TEST_TMPDIR_ROOT := $(if $(XDG_CACHE_HOME),$(XDG_CACHE_HOME),$(HOME)/.cache)
test: export TMPDIR := $(TEST_TMPDIR_ROOT)/tower/test-tmp
endif
test: ## Run the workspace test suite (compiles native extensions first)
	mkdir -p "$(TMPDIR)"
	cargo build --workspace --bins
	cargo test --workspace

# Manual durability evidence only. The test preflight rejects /tmp, memory-backed
# filesystems, and missing filesystem/device provenance.
semantic-index-durability-real-disk: ## Run the ignored semantic-index durability check on operator-selected TMPDIR
	cargo test -p semantic_context_extension --test semantic_index_benchmark --release -- --ignored --exact semantic_index_durability_on_real_disk --nocapture

text-search-benchmark: ## Run the ignored release text-search benchmark
	cargo test -p core_engine --test text_search_benchmark --release --locked -- --ignored --exact release_text_search_preserves_results_and_meets_performance_limits --nocapture

extension-cli-benchmark: ## Run the ignored release extension package-check benchmark
	rustc --version --verbose
	cargo --version --verbose
	uname -a
	cargo test -p core_engine --test extension_cli_benchmark --release --locked -- --list --ignored --color never
	cargo test -p core_engine --test extension_cli_benchmark --release --locked -- --exact --ignored --nocapture --format pretty --color never package_check_with_one_hundred_tools_meets_local_budget

release-extension-validation-performance:
	sh scripts/tests/verify_release_extensions.sh --exact release_extension_validation_completes_within_sixty_seconds

##@ Code quality
quality: fmt-check clippy test deny ## Run all CI quality checks locally

fmt: ## Format the workspace
	cargo fmt --all

fmt-check: ## Check formatting
	cargo fmt --all --check

clippy: ## Lint, warnings as errors
	cargo clippy --workspace --all-targets -- -D warnings

deny: ## License & advisory policy
	cargo deny check

##@ Distribution
# Produces the exact assets scripts/install.sh downloads:
#   dist/$(BIN)-$(VERSION)-$(HOST_TARGET).tar.gz  (+ .sha256)
#
# The tarball bundles the host binary AND the reference extensions ($(EXTENSIONS)),
# so a fresh install has AST/LSP/fmt without a source checkout. Layout:
#   ./$(BIN)
#   ./extensions/<name>/extension.toml
#   ./extensions/<name>/<name>_extension   (manifest `command` is dir-relative)
# scripts/install.sh lays the extensions/ tree into the global discovery scope.
dist: release ## Package a release tarball (host + reference extensions) + sha256
	cargo build --release $(addprefix -p ,$(addsuffix _extension,$(EXTENSIONS)))
	@mkdir -p dist
	@set -eu; \
	archive="$(BIN)-$(VERSION)-$(HOST_TARGET).tar.gz"; \
	staging="$$(mktemp -d)"; \
	extracted="$$(mktemp -d)"; \
	trap 'rm -rf "$$staging" "$$extracted"' EXIT; \
	install -m 0755 target/release/$(BIN) "$$staging/$(BIN)"; \
	for ext in $(EXTENSIONS); do \
	  mkdir -p "$$staging/extensions/$$ext"; \
	  install -m 0644 "extensions/$$ext/extension.toml" "$$staging/extensions/$$ext/extension.toml"; \
	  install -m 0755 "target/release/$${ext}_extension" "$$staging/extensions/$$ext/$${ext}_extension"; \
	done; \
	tar -czf "dist/$$archive" -C "$$staging" .; \
	tar -xzf "dist/$$archive" -C "$$extracted"; \
	printf '%s\n' "check_root=\"\$$(mktemp -d)\" && tar -xzf \"dist/$$archive\" -C \"\$$check_root\" && scripts/verify_release_extensions.sh \"\$$check_root\" $(EXTENSIONS)"; \
	validation_timing_file="$${RELEASE_EXTENSION_VALIDATION_TIMING_FILE:-}"; \
	validation_clock="$${RELEASE_EXTENSION_VALIDATION_CLOCK:-}"; \
	if [ -n "$$validation_timing_file" ]; then \
	  [ -n "$$validation_clock" ] || { echo "release validation timing clock is missing" >&2; exit 1; }; \
	  validation_start_ms="$$("$$validation_clock")"; \
	fi; \
	scripts/verify_release_extensions.sh "$$extracted" $(EXTENSIONS); \
	if [ -n "$$validation_timing_file" ]; then \
	  validation_end_ms="$$("$$validation_clock")"; \
	  printf 'monotonic_start_ms=%s\nmonotonic_end_ms=%s\n' \
	    "$$validation_start_ms" "$$validation_end_ms" > "$$validation_timing_file"; \
	fi; \
	( cd dist && (sha256sum "$$archive" 2>/dev/null || shasum -a 256 "$$archive") > "$$archive.sha256" ); \
	echo "dist/$$archive"; \
	echo "dist/$$archive.sha256"

install: release ## Build release and install tower to $(INSTALL_DIR)
	@mkdir -p "$(INSTALL_DIR)"
	install -m 0755 target/release/$(BIN) "$(INSTALL_DIR)/$(BIN)"
	@echo "installed $(BIN) -> $(INSTALL_DIR)/$(BIN)"

# Reference extensions are discovered, not bundled: each must live in a scope as
# <scope>/<name>/extension.toml alongside its native binary (the manifest's
# `command` is resolved relative to the extension directory). This builds them
# and lays out that structure. Restart tower (or reconnect the MCP server) after.
install-extensions: ## Build + install extensions (default: .tower/extensions; GLOBAL=1 selects XDG_DATA_HOME/tower/extensions, falling back to HOME/.local/share/tower/extensions; EXT_DEST overrides those defaults; make install updates only the server, not extensions)
	cargo build $(if $(filter release,$(EXT_PROFILE)),--release,) \
	  $(addprefix -p ,$(addsuffix _extension,$(EXTENSIONS)))
	@echo "installing extensions into $(EXT_DEST)"
	@set -e; for ext in $(EXTENSIONS); do \
	  dest="$(EXT_DEST)/$$ext"; \
	  mkdir -p "$$dest"; \
	  install -m 0644 "extensions/$$ext/extension.toml" "$$dest/extension.toml"; \
	  install -m 0755 "target/$(EXT_PROFILE)/$${ext}_extension" "$$dest/$${ext}_extension"; \
	  echo "installed extension '$$ext' ($(EXT_PROFILE)) -> $$dest"; \
	done
	@echo "reload the relevant shared daemon and reconnect its clients to load the new extensions"

##@ Maintenance
clean: ## Remove build + dist artifacts
	cargo clean
	rm -rf dist
