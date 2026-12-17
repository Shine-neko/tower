# Tower

Tower is a Rust core engine that gives MCP clients a fast, shared view of a workspace:
indexed files, content search, safe edits, semantic tools, lint fixes, and debug workflows.

It runs as one daemon per workspace. Each MCP session launched through Tower's stdio entrypoint
connects to that daemon, so multiple agents can inspect and edit the same project through the same
persisted index.

Architecture: **Domain-Driven Design + Hexagonal Architecture + Microkernel**.

## Why Tower

| Capability                      | What it gives clients                                                                                                                     |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| **Persistent workspace index**  | Fast file lookup and directory listing from a `sled`-backed VFS.                                                                          |
| **Parallel text search**        | Rayon-backed grep across indexed file contents.                                                                                           |
| **Dependency source search**    | Opt-in, bounded search of explicitly configured, read-only source roots.                                                                  |
| **Optional command execution**  | Host-owned, allowlisted direct commands with workspace-contained working directories and bounded output.                                  |
| **Safe mutations**              | Atomic writes and CAS-style `expected_version` checks for agent-safe edits.                                                               |
| **Path rename**                 | Preview or move indexed files and directories, with optional language-server reference updates.                                           |
| **Reference-aware safe delete** | Check references before deleting a declaration and apply validated backend cleanup edits safely.                                          |
| **Shared daemon**               | One watcher, index, and extension registry per workspace; many MCP clients.                                                               |
| **Native sidecar extensions**   | Out-of-process extension binaries that contribute `tower_<ext>_*` MCP tools.                                                              |
| **Shared LSP sessions**         | Reuses one language-server process across verified Cargo, Go, TypeScript, and JavaScript workspaces while isolating independent projects. |
| **Semantic workflows**          | AST outline/symbol tools, LSP navigation including type hierarchies, lint fixes, and opt-in DAP debugging.                                |
| **Semantic code retrieval**     | Opt-in embedding search, related files, and token-bounded task context from a local SQLite index.                                         |
| **Project agent memory**        | Explicit, durable project-scoped records with compact search, timeline, and task-context retrieval.                                       |
| **No runtime VM**               | Native binaries only; no JVM, Node, WASM runtime, or container required at runtime.                                                       |

## Quick Start

### Install

Install the latest stable release on Linux (x86_64 or ARM64) or macOS (Apple Silicon).

```bash
curl -fsSL https://raw.githubusercontent.com/awf-project/tower/main/scripts/install.sh | sh
tower --version
```

The installer writes `tower` to `$HOME/.local/bin` and installs the bundled extensions.
To pin a release, pass its tag to the installer.

```bash
curl -fsSL https://raw.githubusercontent.com/awf-project/tower/main/scripts/install.sh \
  | TOWER_VERSION=v0.1.0 sh
```

Use `TOWER_VERSION=dev` for the latest development build or `TOWER_INSTALL_DIR` to choose
the binary directory.

To build from source instead:

```bash
git clone https://github.com/awf-project/tower.git
cd tower
cargo build --workspace --bins
```

The main binary is `target/debug/tower`.

To install the server and extensions for use across projects, run from this checkout:

```bash
make install
make install-extensions GLOBAL=1
```

`make install` updates only the server. See [extension installation](https://docs.awf-project.ai/tower/getting-started/installation/#install-extensions)
for destination overrides and reloading running daemons.

### Initialize a Workspace

Run this once at the project root you want Tower to index:

```bash
tower init
```

This creates:

| File                 | Purpose                                                                      |
| -------------------- | ---------------------------------------------------------------------------- |
| `.towerignore`       | Authoritative ignore rules for the Tower index, independent of `.gitignore`. |
| `.tower/config.toml` | Local Tower configuration, including formatter/linter/debug settings.        |

The generated configuration uses the canonical `[extensions]` and
`[formatter.tools.<id>]` sections. **BREAKING:** an existing `[plugins]` section now
prevents startup and requires manual migration. `tower init` never overwrites an
existing configuration or ignore file: it keeps the existing file, prints a note, and still
creates the other one when it is missing; see
[Configuration](https://docs.awf-project.ai/tower/user-guide/workspace-configuration/) for the schema and migration steps.

After scaffolding succeeds, `tower init` also synchronizes concise Tower MCP guidance in one
root-level agent instruction file. It updates `AGENTS.md` when present, otherwise `CLAUDE.md` when
present, and otherwise creates `AGENTS.md`. Only Tower's marked guidance block is replaced; the
rest of the selected file and the unselected instruction file are preserved. To refresh guidance
without creating or changing `.towerignore` or `.tower/config.toml`, run:

```bash
tower init --sync-instructions
```

If synchronization fails after scaffolding, the completed scaffold is preserved; correct the
instruction target and rerun the same command to recover.

### CLI Flags

| Flag                  | Description                                                                                   |
| --------------------- | --------------------------------------------------------------------------------------------- |
| `--sync-instructions` | With `tower init`, refresh agent guidance only; does not create or modify Tower config files. |

### Extension Development Commands

| Command                                                                   | Description                                                                               |
| ------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `tower extension new <NAME> <PATH>`                                       | Generate a Rust extension in a new or empty directory.                                    |
| `tower extension check <PATH>`                                            | Validate a package directory without launching its executable.                            |
| `tower extension link <PATH> --workspace-dir <PATH>`                      | Link the package to the selected workspace. Restart its daemon to discover the extension. |
| `tower extension watch <NAME> <PATH> --artifact <PATH> -- <BUILD_ARG>...` | Watch, build, validate, and safely activate one local extension in the foreground.        |

Create and validate a starter extension in a directory outside the Tower repository.

```bash
tower extension new weather ./weather
cd ./weather
cargo build
tower extension check .
```

`new` generates the source files and manifest. Run `cargo build` to create the debug executable
that `extension.toml` declares in `command[0]`. Both `check` and `link` require that executable.
If you see `E_EXT_PACKAGE_EXECUTABLE` immediately after `new`, build the project and retry.

To assemble and validate the same release package layout used by distribution, run:

```bash
make dist
```

`make dist` builds the selected bundled extensions, places each manifest beside its executable,
re-extracts the tarball, and runs the archive's own `tower extension check` against every selected
package before writing the checksum. For a previously extracted archive, validate it directly with:

```bash
scripts/verify_release_extensions.sh <extracted-root> ast debug fmt lint lsp semantic_context agent_memory
```

This check is static: it validates package contents without launching extension sidecars or the
daemon. The extension list defaults to the `EXTENSIONS` selection in `Makefile`.

For `link`, the first path identifies the package containing `extension.toml`. Always pass
the target workspace explicitly, for example `tower extension link . --workspace-dir ../editor` from the project directory.
The global option also works before `extension`.

To rebuild a local extension after source changes, provide its manifest name, source directory,
staged artifact path, and direct build arguments. Repeat `--watch` for additional build inputs;
the build runs without a shell:

```bash
tower extension watch weather ./weather \
  --artifact ./target/debug/weather_extension \
  --watch ./weather/src -- cargo build --manifest-path ./weather/Cargo.toml
```

The foreground watcher groups rapid changes, validates each staged candidate, and activates it only
when the workspace is explicitly dedicated to extension development and the daemon safety checks
pass. Otherwise, it retains the validated candidate and prints manual activation guidance.

Links are stored as canonical package roots in the workspace configuration and are revalidated when
the daemon starts. The equivalent configuration shape is:

```toml
[extensions]
linked = ["/path/to/external-extension"]
```

Extension watch policy is configured per workspace. Automatic daemon restart is disabled by default;
enable it only for a dedicated development workspace:

```toml
[extension_watch]
dedicated_workspace = true
grouping_interval_ms = 200
restart_attempt_limit = 3
```

`grouping_interval_ms` must be positive, and `restart_attempt_limit` controls the shared activation
and rollback retry budget.

A workspace configuration is not the only source. Tower also reads a user-level file,
`$XDG_CONFIG_HOME/tower/config.toml`, so a default set once applies to every workspace. When
`XDG_CONFIG_HOME` is unset, empty, or relative, Tower reads `~/.config/tower/config.toml` instead. A
key present in both files takes the workspace value, and tables merge key by key. Unknown keys are
rejected in either file, and the error names the file that holds the key.

Tower reads a user-level ignore file the same way: `$XDG_CONFIG_HOME/tower/.towerignore`, or
`~/.config/tower/.towerignore` when `XDG_CONFIG_HOME` is unset, empty, or relative. Its patterns use
the same syntax as a workspace `.towerignore` and apply to every workspace. Rules in a workspace
`.towerignore`, including `!` negation, override the user-level rules.

Some checks run only after the two files are merged: a dependency root outside the workspace, or
the LSP supervision margin. When one of them fails, the error names the workspace file, because the
merged value has no single owner. Relative `[[dependencies.roots]]` paths resolve against the
workspace root, including when the user-level file sets them.

Tower does not impose a finite duration limit on operations by default. Configure an explicit
positive timeout when a bounded operation is required; shutdown, cancellation, crash detection,
and child-process cleanup safeguards remain bounded independently. See
[operation timeout migration](https://docs.awf-project.ai/tower/user-guide/workspace-configuration/#operation-timeout-migration) if
you relied on a previous implicit limit.

Secrets and generated output should be excluded in `.towerignore` before exposing a workspace to an
agent. If the workspace `.towerignore` is missing and no user-level `.towerignore` exists, Tower
warns and indexes all non-hidden files except `.git/`.

### Connect an MCP Client

Tower's MCP entrypoint is the `mcp` subcommand:

```bash
tower mcp
```

Most MCP clients do not store that as one shell string. Configure the executable and arguments in the
shape your client expects. In JSON-like configs, that usually means:

```json
{
  "command": "tower",
  "args": ["mcp"]
}
```

If the client provides a CLI for registering MCP servers, pass `tower` as the command and `mcp` as
its argument using that client's syntax.

The `mcp` subcommand connects to the workspace daemon, spawning it if needed. The daemon owns the
index, watcher, storage, and loaded extensions, then exits after its configured idle timeout when no
clients remain.

On a cold start, MCP initialization can complete while workspace preparation and extension catch-up
continue. Use `tower status` to inspect workspace, AST, and LSP readiness. Workspace-dependent
calls wait up to the configured preparation deadline; see
[configuration](https://docs.awf-project.ai/tower/user-guide/workspace-configuration/) and
[MCP readiness errors](https://docs.awf-project.ai/tower/reference/mcp-tool-reference/#daemon-startup-and-readiness).

Useful local checks:

```bash
tower status
tower status --json
tower shutdown
```

`tower status` prints a summary line, then one line per extension with its state and the number of
tools it declares:

```text
tower daemon: up 29s, 0 client(s), 609 file(s) indexed, 23 extension tool(s)
  extension ast: ready, 2 tool(s)
  extension semantic_context: catching up, 3 tool(s)
  extension agent_memory: quarantined (extension crashed), 4 tool(s)
  extension lint: disabled by config, 0 tool(s)
```

The first line keeps its format for scripts. An extension is `ready`, `catching up` (its tools stay
hidden until catch-up completes), `disabled by config`, `failed to spawn`, `quarantined` after
repeated faults, `failed` when catch-up failed, `unavailable`, or `stopping`. `tower status --json`
prints the whole snapshot, including daemon lifecycle, workspace, AST and LSP readiness, and an
`extension_states` array of `{"name", "state", "tools"}` objects (`quarantined` and `spawn_failed`
add a `reason`, `failed` adds a `failure_class`), so scripts can check readiness without MCP.

Commands that resolve a workspace use the following priority. `extension link` requires
`--workspace-dir` and skips both fallbacks.

| Priority | Mechanism                          |
| -------- | ---------------------------------- |
| 1        | `--workspace-dir <path>`           |
| 2        | `TOWER_WORKSPACE=/path/to/project` |
| 3        | current working directory          |

#### Example: Codex

From the root of the workspace you want Tower to index:

```bash
codex mcp add tower -- tower --workspace-dir "$PWD" mcp
codex mcp list
```

This registers Tower globally in Codex and fixes its workspace to the current directory at
registration time. Starting Codex in another directory does not change that workspace.

Start a new Codex session and use `/mcp` to verify that Tower is connected.

## Core Concepts

**The index is Tower-owned.** Tower persists workspace metadata under `.tower/db/`, watches file
changes, reconciles the eligible filesystem inventory at every daemon startup,
and serves file/search tools from the repaired index.

**`.towerignore` is the source of truth.** Tower does not inherit `.gitignore`. This keeps the agent
visibility policy explicit and project-local. A user-level `.towerignore` under the Tower config
directory supplies defaults for every workspace; workspace rules override it, including with `!`
negation. On Linux, Tower registers an inotify watch on the
workspace root and each eligible directory. Excluded subtrees consume no watches. Tower updates
these subscriptions when directories move or the applicable `.towerignore` changes.
Language servers such as `rust-analyzer` can register file patterns with Tower through LSP.
Tower forwards matching workspace events, including changes to manifests like `Cargo.toml`.

**Dependency search is opt-in per query.** Configure source roots in `.tower/config.toml`, then pass
`scope: {"workspace": true, "dependencies": true}` to `tower_find_file` or `tower_search_text`.
Omitting `scope` keeps the existing workspace-only response. Dependency results carry read-only
locators. See [searching dependency sources](https://docs.awf-project.ai/tower/user-guide/search-configured-dependency-roots/).

**Edits are CAS-aware.** Mutating tools can use an `expected_version` token returned by
`tower_read_file` to reject writes when a file changed since it was read.

**Extensions are native sidecars.** Extension binaries are discovered at startup, supervised by the
host, and exposed as namespaced MCP tools such as `tower_ast_get_outline` or
`tower_lint_check`. A failed extension is skipped or quarantined without taking down the daemon.

**Semantic retrieval is opt-in.** Set `[semantic_context] enabled = true` in
`.tower/config.toml` and provide a compatible embedding service. Tower defaults to a local
OpenAI-compatible Ollama endpoint when enabled; it does not start or install the service.
See [semantic retrieval](https://docs.awf-project.ai/tower/user-guide/retrieve-semantic-code-context/) for setup and examples.

**Agent memory is explicit.** The first-party `agent_memory` sidecar stores structured project
knowledge when a client calls `tower_memory_remember`; it does not capture transcripts automatically.
Search returns compact hits, and `tower_memory_get` retrieves full records by ID. See
[project agent memory](https://docs.awf-project.ai/tower/user-guide/project-agent-memory/) for setup, privacy, and recovery behavior.

## Tool Surface

Core native tools are always available. `tower_run_command` appears when enabled in `[shell]`;
extension tools appear when their sidecars are installed and enabled.

| Area               | Examples                                                                                                                                                                   |
| ------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Files and search   | `tower_read_file`, `tower_list_dir`, `tower_find_file`, `tower_search_text`                                                                                                |
| Safe mutations     | `tower_create_file`, `tower_edit_range`, `tower_global_replace`, `tower_delete_file`, `tower_rename_path`, `tower_safe_delete_symbol`                                      |
| AST                | `tower_ast_get_outline`, `tower_ast_find_symbols`, `tower_ast_read_symbol`                                                                                                 |
| LSP                | `tower_lsp_diagnostics`, `tower_lsp_definition`, `tower_lsp_references`, `tower_lsp_hover`, `tower_lsp_implementations`, `tower_lsp_type_hierarchy`                        |
| Semantic retrieval | `tower_semantic_reindex`, `tower_semantic_search`, `tower_semantic_related_files`, `tower_semantic_context_for_task`                                                       |
| Agent memory       | `tower_memory_remember`, `tower_memory_update`, `tower_memory_forget`, `tower_memory_search`, `tower_memory_timeline`, `tower_memory_get`, `tower_memory_context_for_task` |
| Lint               | `tower_lint_check`, `tower_lint_fix`                                                                                                                                       |
| Debug              | `tower_debug_launch`, `tower_debug_eval_at`, `tower_debug_record_and_find_origin`                                                                                          |
| Command execution  | `tower_run_command` (opt-in; configured allowlist only)                                                                                                                    |
| Cross-project      | `tower_list_projects`, `tower_query_project`                                                                                                                               |

See [the MCP tool reference](https://docs.awf-project.ai/tower/reference/mcp-tool-reference/) for the full wire protocol, tool schemas, responses, and
stable error codes.

## Documentation

The [Tower documentation](https://docs.awf-project.ai/tower/) includes the getting-started guide,
MCP and extension references, development guides, and architecture decisions.

## Development

The merge gate is:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace --bins
cargo test --workspace
cargo deny check
```

Or run the project wrapper:

```bash
make quality
```

## License

[EUPL-1.2](LICENSE).
