# Security policy

## Report a vulnerability

Report privately through GitHub security advisories:
<https://github.com/Juanma2704/stair/security/advisories/new>

Do not open a public issue or pull request for a vulnerability. Do not include
real credentials or customer data in a report.

We credit reporters in the advisory unless you ask us not to.

## Supported versions

| Version | Supported |
|---------|-----------|
| 0.1.x   | Yes       |
| Older   | No        |

Only the latest 0.1.x release gets security fixes.

## Known issues

These findings are known and not yet fixed. Plan around them; do not report
them again.

- **No request limits or security headers on the Table API (backlog B1).** There
  is no concurrency limit, no per-credential rate limit on token mint and
  organization create, and no request timeout. Authenticated replies do not yet
  carry `nosniff` and `no-store`. Put the Table API behind a reverse proxy that
  enforces limits and adds these headers.
- **Hardening batch (backlog B2).**
  - The worker query token can read the whole organization.
  - The JWKS response body has no size cap.
  - Statements using `reg*` casts are not refused.
  - The CLI accepts a remote `http://` endpoint.
  - The MCP pin check accepts a token with no `org_id` claim.
  - Some crates do not yet set `#![forbid(unsafe_code)]`.

The quick-start stack binds its internal listeners to loopback. Do not expose
them, and do not expose the Table API to the internet without TLS.
