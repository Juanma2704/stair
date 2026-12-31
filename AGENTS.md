# stair

Open-source backend for apps and AI agents: Rust server (Table API, controller, worker), CLI, MCP
server, and TypeScript and Python SDKs. Start with `README.md` and
`docs/architecture.md`.

## Where changes are made

This repository is a published copy. Agents do not commit to it: it changes only by an export from the private development repository. Open an issue or a pull request, and an accepted change ships with the next export, keeping your name.

## Commands

- Typecheck: `cargo check --workspace -j 4`
- Lint: `cargo clippy --workspace --all-targets -j 4 -- -D warnings`
- Format check: `cargo fmt -- --check`
- Test one crate: `cargo nextest run -p <crate> -j 4`
- Test all: `cargo nextest run --workspace -j 4`
- Docs: `npm run build` in `docs/` (fails on a dead link)

## Rules

- Never log or commit secrets, tokens or credentials.
- Tests marked `#[ignore]` need a throwaway Postgres you own.
- See `CONTRIBUTING.md` for sign-off and pull requests.
