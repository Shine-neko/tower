# Contributing to Tower

## Issues

Search the [issue tracker](https://github.com/awf-project/tower/issues) before opening a new issue. For a bug, include the Tower version or commit, your operating system, your Rust version, and the steps to reproduce the problem. Describe what you expected and what happened. For a feature request, describe the problem, your proposed solution, and any alternatives you considered.

## Development setup

Install Make and use rustup to install Rust. The repository’s [toolchain file](rust-toolchain.toml) selects the compiler, rustfmt, and Clippy. The workspace and new extension projects require Rust 1.100.1 or later. When updating the pinned toolchain, keep `workspace.package.rust-version` in [Cargo.toml](Cargo.toml) aligned with it. Install `cargo-deny` with `cargo install --locked cargo-deny` for the dependency checks.

Fork `awf-project/tower` on GitHub and replace `your-username` with your account name.

```bash
git clone https://github.com/your-username/tower.git
cd tower
make build
```

## Checks before opening a pull request

`make test` builds the native sidecar binaries before running the Cargo workspace tests. Integration tests launch these binaries from `target/debug/`. Use `make fmt` to apply formatting changes.

`make quality` runs the formatting check, Clippy with warnings treated as errors, the workspace tests, and the license and security advisory checks.

## Pull requests

1. Create a feature branch in your fork and keep the change focused.
2. Add tests for new behavior or a regression test for a bug fix. Run `make quality` from the repository root.
3. Use [Conventional Commits](https://www.conventionalcommits.org/) with a short imperative subject.
4. Push your branch and open a pull request. Explain the change, link any related issue, and list the checks you ran.

When behavior changes, update the relevant guides. Guides and architecture decision records live under `content/tower/` in the [shared AWF documentation repository](https://github.com/awf-project/awf-project.github.io/tree/main/content/tower). Run `make check` from that repository’s root and link the documentation pull request to the code change.
