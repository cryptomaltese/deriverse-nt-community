# Contributing

Contributions are pull requests on this repository, against `main`. A
maintainer reviews a pull request here and merges it here. Issues are welcome
too.

## Local development

```sh
cargo build --locked
cargo test --locked
```

That builds and tests the adapter. The repository is a Cargo workspace whose
other package, `examples/quoter`, depends on NautilusTrader's Hyperliquid
client; `--workspace` covers both, as CI does:

```sh
cargo test --locked --workspace
```

Rust 1.100.0 or newer: the manifest's `rust-version` is the floor, and CI
installs exactly that version. `Cargo.lock` is committed and CI builds with
`--locked`, so a change that moves a dependency carries its lockfile change.

The suite is hermetic — live network probes are `#[ignore]`d. Please keep it
that way: no test may require network access, credentials, or funded accounts
unless it is `#[ignore]`d with a reason string.

## How a pull request lands

- CI must be green: the `build-test` job checks formatting (`cargo fmt --all --
  --check`) and lint (`cargo clippy --workspace --all-targets --locked -- -D
  warnings`), builds every target of the workspace, checks the adapter alone
  (`cargo check -p deriverse-nt --all-targets --locked`, so a dependency of the
  quoter cannot supply a feature the adapter's manifest lacks) and runs the
  tests. The `advisories` job checks the locked dependencies against the
  RustSec database, which changes on its own: if it fails on a pull request
  that moves no dependency, that is for a maintainer to sort out. `deny.toml`
  lists the advisories the job ignores, each with its reason.
- On a first contribution, CI runs once a maintainer has approved the run.
- A pull request is merged by rebase or by squash, never with a merge commit,
  so your commits keep you as their author.

## Before a release or a live run

- Read the tags of
  [`deriverse/drv-smart-contract-common`](https://github.com/deriverse/drv-smart-contract-common/tags)
  newer than the one `Cargo.toml` pins. Of the venue's five program upgrades
  from September to November 2026, three came one to five days after a new
  tag and two had no new tag before them: a new tag can announce a change,
  and the absence of one does not rule a change out. The slot of the
  program's last change is in its program-data account.

To report a vulnerability, do not open an issue or a pull request: see
[SECURITY.md](SECURITY.md).
