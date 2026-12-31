# Contributing to stair

Thanks for helping. This page covers how to build, test and send a change.

## Build and test

You need a stable Rust toolchain and `cargo-nextest`.

```sh
cargo check --workspace -j 4
cargo nextest run --workspace -j 4
cargo clippy --workspace --all-targets -j 4 -- -D warnings
cargo fmt -- --check
```

Tests marked `#[ignore]` need a live Postgres. Run them only against a
throwaway database you own, with the variables the test names.

## Developer Certificate of Origin (DCO)

stair uses the [DCO](https://developercertificate.org/), not a CLA. Every
commit needs a sign-off line that matches the commit author:

```text
Signed-off-by: Your Name <you@example.com>
```

Add it with `git commit -s`. To fix a missed sign-off, run
`git commit --amend -s` or `git rebase --signoff main`. A pull request with an
unsigned commit does not merge.

## Send a change

1. Open an issue first for anything beyond a small fix, so we agree on the shape.
2. Branch from `main`. Keep the change focused; one concern per pull request.
3. Add or update tests. Run the four commands above.
4. Open a pull request and fill in its checklist.

## How decisions are made

The maintainers listed in `.github/CODEOWNERS` decide. We aim for rough
consensus in the issue or pull request. If there is none, the maintainers
choose and write the reason in the thread. Changes to a public interface, a
wire format, or the security model need a maintainer's written approval.

## Security

Do not report a vulnerability in a public issue. Follow `SECURITY.md`.

## Conduct

Everyone follows `CODE_OF_CONDUCT.md`.
