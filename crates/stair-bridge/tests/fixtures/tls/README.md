Test-only TLS fixtures for `tls.rs` (ticket 29, V70). Never used outside tests.

- `ca.cert`: self-signed test CA (its key was deleted after signing).
- `localhost.cert`, `localhost.pk8`: leaf for `DNS:localhost`.
- `other.invalid.cert`, `other.invalid.pk8`: leaf for `DNS:other.invalid`.

Valid 100 years from 2026-12-16, generated once with `openssl req` and `openssl x509 -req`; the `.cert` files are PEM certificates and the `.pk8` files PKCS#8 PEM keys (the extensions dodge the repo ignore of `*.pem` and `*.key`).
