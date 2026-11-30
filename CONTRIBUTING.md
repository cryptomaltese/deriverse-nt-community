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
