# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- A user-level `.towerignore` supplies ignore rules for every workspace: `$XDG_CONFIG_HOME/tower/.towerignore`, else `~/.config/tower/.towerignore`. A workspace `.towerignore` overrides those rules, including with `!` negation. When the user file exists, Tower no longer warns about a missing workspace `.towerignore`.
- `tower_find_file` treats a query containing `*` or `?` as a glob and returns only matching paths: `*` and `?` stay within a path segment, `?` and `[...]` match one character (so `caf?.rs` finds `café.rs`), `**` crosses directories (including inside a brace alternative, so `src/{**,gen}/lib.rs` finds `src/lib.rs`), `{a,b}` alternates, and a glob or brace alternative without `/` matches the file name anywhere. An invalid or oversized glob (over 1024 bytes, over 1024 brace alternatives, braces expanding past 16K characters, or too complex to compile) is rejected as invalid arguments.
- `tower_find_file` accepts an optional `limit` (1 to 1000) that keeps the best matches; `total` still counts every match.

### Fixed

- An extension that cannot get agent memory storage is no longer started only to fail with a generic `ProtocolError` and then `Quarantined`. This happens when the `agent_memory` manifest does not declare `agent_memory_storage`, when another extension declares it, or when the workspace root cannot be resolved. The daemon logs one warning naming the extension and the reason, and its tool calls return a tool error naming the extension and the reason, with structured content `extension`, `capability` and `reason` (`not_declared`, `not_permitted` or `workspace_identity_unavailable`).
- Calling an extension tool by name while the daemon is still starting no longer answers "tool not found". A call made before the workspace is prepared or before extension discovery has loaded the declaring extension, or while that extension catches up, now waits for it up to `[daemon] preparation_timeout_secs` (without a limit when unset). Before the workspace is prepared the call shares the daemon's own preparation deadline and answers before the daemon gives up, and a failed preparation is reported as such. If the deadline passes, the call answers with the readiness error (`capability initialization is still in progress`), whose data names the tool and, once discovery has loaded it, its extension. Only names that no loaded extension declares are reported as not found. The wait no longer holds the session, so the session's other requests and other sessions keep being served. `tools/list` is unchanged: such tools appear once ready, announced by `notifications/tools/list_changed`.

### Changed

- The semantic catch-up no longer re-embeds files that did not change: it reuses the stored embeddings of a path when its content hash, chunking fingerprint, embedding model, dimensions and normalized provider endpoint all match, so restarting the daemon over an unchanged workspace makes no provider request. Paths that still need embeddings are sent in requests of up to `[semantic_context.embedding] batch_size` inputs instead of one request per chunk. An explicit `semantic_reindex` still recomputes everything.
- `tower init` keeps an existing `.towerignore` instead of exiting with an error: it prints a note, still creates a missing `.tower/config.toml` and synchronizes the agent instructions, the same way it already treats an existing configuration. This revises FR-020 from #18, which made an existing ignore file stop initialization before the configuration was created, so a repository with a hand-written `.towerignore` could not get its configuration from `tower init`.
- `tower_find_file` ranks an exact file name first (case-sensitive, then case-insensitive), then path suffixes, file-name prefixes, substrings, and fuzzy word matches; within each kind, paths sharing more query words come first. A query word no longer matches through its own short prefixes, so `RefsPushedHandler.php` no longer lists every file whose name starts with `php` or `han`. The response adds `match_kinds` (one per entry in `paths`) and `total`; scoped results carry a `match_kind`, and workspace and dependency hits are ranked together, so an exact dependency name comes before a fuzzy workspace hit.

## [0.1.10] - 2026-12-14

## [0.1.9] - 2026-12-14

### Added

- A user-level configuration is read before the workspace one: `$XDG_CONFIG_HOME/tower/config.toml`, else `~/.config/tower/config.toml`. A key set in both files keeps the workspace value, and tables merge key by key, so a default applies to every workspace until one overrides it.

### Fixed

- Workspace reconciliation skips files and directories deleted while it runs, instead of failing and leaving the index stale until the next attempt. Build tools that create and delete temporary files under a watched directory no longer make every catch-up fail.
- On Linux, a burst of new or removed directories under the workspace triggers one catch-up reconciliation once the watcher goes quiet, instead of one full workspace walk per directory.
- When the watcher falls behind a writer, it skips a file modification that a newer queued modification of the same file supersedes, instead of reading and hashing the whole file once per `write()`. A build writing large artifacts into a watched directory no longer keeps the watcher busy long after it finishes.
- The rustfmt formatter seeded by `tower init` formats each file with the edition `cargo fmt` would use, instead of always using the 2021 edition. The edition comes from `cargo metadata`, so explicit workspace roots, target sources outside the package directory, target-specific editions and legacy `[project]` manifests are honored; without Cargo it is read from `Cargo.toml`. Formatter arguments can use the `{rust_edition}` placeholder.

## [0.1.8] - 2026-12-04

## [0.1.7] - 2026-12-04

## [0.1.6] - 2026-12-03

### Fixed

- Renaming a directory containing an unreadable file now removes obsolete VFS paths and indexes its readable files, including after a daemon restart.

## [0.1.5] - 2026-12-03

### Fixed

- AST symbol searches drop obsolete paths after file and directory renames or deletions, including paths restored from an older cache.
- The LSP bridge delivers watched-file notifications from Tower’s workspace index. With its default watcher settings, `rust-analyzer` now uses Tower’s filtered events and avoids a second set of inotify watches on ignored directories.
- On Linux, directories excluded by `.towerignore` no longer consume inotify watches at daemon startup or when new directories appear.

## [0.1.4] - 2026-11-30

## [0.1.3] - 2026-11-26

## [0.1.2] - 2026-11-26

### Fixed

- Agent memory now works from the normal global, project-local, and explicitly configured extension directories. A local override uses the same project memory as the global extension.
- Tower preserves the configured language server's executable name so rustup can launch `rust-analyzer` from the project's toolchain.

## [0.1.1] - 2026-11-26

### Fixed

- Linux release builds now package the Tower binary and bundled extensions on clean runners. Packaging errors stop publication.
- MCP clients can discover registered tools from extensions without a catch-up dependency, including formatting, linting and debugging.
- Language servers opened for nested projects now resolve document URIs and navigation results against the Tower workspace and apply nested `.towerignore` rules to navigation results.
- Rust debugging with GDB now completes the deferred DAP launch handshake and reports the observed entry stop or a running session when entry stops are disabled.
- One-shot debug probes skip GDB's temporary breakpoint at `main` when the requested breakpoint is elsewhere.
- LSP navigation evaluates `.towerignore` once per result path in each query, reducing the cost of finding many references in the same file.
- Continuing after an acknowledged GDB resume times out now waits for the running program's next stop or exit.
- rr recordings preserve the program exit code and register only finalized traces. GDB replay connects to the recorded process and supports reverse stepping and reverse continue.
- LSP navigation reports a workspace policy error when a result's exclusion rules cannot be evaluated.
- Ignored, untracked filesystem events no longer stage a copy of the workspace index before source file events.

## [0.1.0] - 2026-11-20
