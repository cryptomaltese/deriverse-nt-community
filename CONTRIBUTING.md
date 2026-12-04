# Contributing

Contributions are pull requests on this repository, against `main`. A
maintainer reviews a pull request here and merges it here. Issues are welcome
too.

## Local development

```sh
cargo build --locked
cargo test --locked
```

Rust 1.99.1 or newer: the manifest's `rust-version` is the floor, and CI
installs exactly that version. `Cargo.lock` is committed and CI builds with
`--locked`, so a change that moves a dependency carries its lockfile change.

The suite is hermetic — live network probes are `#[ignore]`d. Please keep it
that way: no test may require network access, credentials, or funded accounts
unless it is `#[ignore]`d with a reason string.

## How a pull request lands

- CI must be green: the `build-test` job checks formatting (`cargo fmt --all --
  --check`) and lint (`cargo clippy --all-targets --locked -- -D warnings`),
  builds every target and runs the tests. The `advisories` job checks the locked dependencies against the
  RustSec database, which changes on its own: if it fails on a pull request
  that moves no dependency, that is for a maintainer to sort out.
- On a first contribution, CI runs once a maintainer has approved the run.
- A pull request is merged by rebase or by squash, never with a merge commit,
  so your commits keep you as their author.

To report a vulnerability, do not open an issue or a pull request: see
[SECURITY.md](SECURITY.md).
