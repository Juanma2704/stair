// SPDX-License-Identifier: Apache-2.0
//! The one place that builds a Postgres TLS connector (P13.7 ticket 29, A2-D6).
//!
//! Under [`SslMode::Required`](crate::SslMode) the connector trusts the system store plus the
//! extra roots a process installed at start, and still checks the chain and the host name. The
//! roots are process-wide, so every TLS connection the process opens to Postgres gets them,
//! however its `PgConfig` was built. They only add trust anchors.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use native_tls::{Certificate, TlsConnector};
use serde::Deserialize;
use serde::de::value::{Error as DeError, StrDeserializer};

use crate::SslMode;

/// Path of a PEM file of extra trust anchors for Postgres TLS.
pub const ROOT_CERT_ENV: &str = "STAIR_ORG_PG_SSLROOTCERT";
const SSL_MODE_ENV: &str = "STAIR_ORG_PG_SSLMODE";
const PEM_BEGIN: &str = "-----BEGIN CERTIFICATE-----";
const PEM_END: &str = "-----END CERTIFICATE-----";

static INSTALLED: OnceLock<OrgRoots> = OnceLock::new();

/// Why roots could not be loaded or installed. Text names the path, never file contents.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// `STAIR_ORG_PG_SSLROOTCERT` is set but `STAIR_ORG_PG_SSLMODE` is not `required`.
    #[error("{ROOT_CERT_ENV} needs {SSL_MODE_ENV}=required")]
    NeedsRequired,
    /// The file cannot be read.
    #[error("cannot read {}", .0.display())]
    Unreadable(PathBuf),
    /// The file holds no PEM certificate.
    #[error("no certificate in {}", .0.display())]
    NoCertificate(PathBuf),
    /// A certificate block in the file does not parse.
    #[error("unparsable certificate in {}", .0.display())]
    Unparsable(PathBuf),
    /// [`install`] ran twice in one process.
    #[error("extra TLS roots are already installed")]
    AlreadyInstalled,
    /// The TLS library refused to build a connector.
    #[error("cannot build a TLS connector")]
    Connector,
}

/// Parsed PEM trust anchors and the file they came from.
pub struct OrgRoots {
    path: PathBuf,
    certificates: Vec<Certificate>,
}

impl fmt::Debug for OrgRoots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrgRoots")
            .field("path", &self.path)
            .field("count", &self.certificates.len())
            .finish()
    }
}

impl OrgRoots {
    /// Reads every `CERTIFICATE` block of the PEM file at `path`.
    ///
    /// # Errors
    ///
    /// [`TlsError::Unreadable`], [`TlsError::NoCertificate`] or [`TlsError::Unparsable`].
    pub fn load(path: &Path) -> Result<Self, TlsError> {
        let pem = std::fs::read_to_string(path).map_err(|_| TlsError::Unreadable(path.into()))?;
        let certificates = pem
            .split(PEM_END)
            .filter_map(|chunk| chunk.find(PEM_BEGIN).map(|start| &chunk[start..]))
            .map(|block| {
                Certificate::from_pem(format!("{block}{PEM_END}").as_bytes())
                    .map_err(|_| TlsError::Unparsable(path.into()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if certificates.is_empty() {
            return Err(TlsError::NoCertificate(path.into()));
        }
        Ok(Self {
            path: path.into(),
            certificates,
        })
    }
}

/// Keeps `roots` for the rest of the process.
///
/// # Errors
///
/// [`TlsError::AlreadyInstalled`] on a second call.
pub fn install(roots: OrgRoots) -> Result<(), TlsError> {
    INSTALLED.set(roots).map_err(|_| TlsError::AlreadyInstalled)
}

/// A connector that trusts the system store plus `roots`, with the chain and host name checked.
///
/// # Errors
///
/// [`TlsError::Connector`] when the TLS library cannot build one.
pub fn connector_with(roots: Option<&OrgRoots>) -> Result<TlsConnector, TlsError> {
    let mut builder = TlsConnector::builder();
    for certificate in roots.iter().flat_map(|roots| &roots.certificates) {
        builder.add_root_certificate(certificate.clone());
    }
    builder.build().map_err(|_| TlsError::Connector)
}

/// [`connector_with`] over the installed roots, or none.
///
/// # Errors
///
/// As for [`connector_with`].
pub fn connector() -> Result<TlsConnector, TlsError> {
    connector_with(INSTALLED.get())
}

/// Start-up step of every binary that reaches the org server: with `STAIR_ORG_PG_SSLROOTCERT`
/// set, require `STAIR_ORG_PG_SSLMODE=required` (unset is `disabled`), load the file and
/// [`install`] it. With it unset or blank, nothing changes.
///
/// # Errors
///
/// [`TlsError`] when the mode is not `required`, the file is unusable, or roots are installed.
pub fn install_from_env() -> Result<(), TlsError> {
    install_from(
        std::env::var(ROOT_CERT_ENV).ok().as_deref(),
        std::env::var(SSL_MODE_ENV).ok().as_deref(),
    )
}

fn install_from(root_cert: Option<&str>, ssl_mode: Option<&str>) -> Result<(), TlsError> {
    let Some(path) = root_cert.map(str::trim).filter(|path| !path.is_empty()) else {
        return Ok(());
    };
    let required = ssl_mode.is_some_and(|raw| {
        SslMode::deserialize(StrDeserializer::<DeError>::new(raw.trim())) == Ok(SslMode::Required)
    });
    if !required {
        return Err(TlsError::NeedsRequired);
    }
    // `stair-server all` runs this once for each role, with the same file each time.
    if INSTALLED
        .get()
        .is_some_and(|roots| roots.path == Path::new(path))
    {
        return Ok(());
    }
    match install(OrgRoots::load(Path::new(path))?) {
        // Another role installed the same file meanwhile.
        Err(TlsError::AlreadyInstalled)
            if INSTALLED
                .get()
                .is_some_and(|roots| roots.path == Path::new(path)) =>
        {
            Ok(())
        }
        done => done,
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::sync::{Mutex, PoisonError};
    use std::thread;

    use native_tls::{Identity, TlsAcceptor};

    use super::*;

    /// Held by the tests that read or set the process-wide roots, so their order and threads do
    /// not change what each one sees.
    static ROOTS: Mutex<()> = Mutex::new(());

    /// The installed roots, by address: one install per process, so an unchanged address means
    /// nothing was installed.
    fn installed() -> Option<*const OrgRoots> {
        INSTALLED.get().map(std::ptr::from_ref)
    }

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/tls")
            .join(name)
    }

    /// Writes `contents` to a file unique to this process and `name`; the OS cleans the temp dir.
    fn scratch(name: &str, contents: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("pg_tls_{}_{name}", std::process::id()));
        std::fs::write(&path, contents).expect("write scratch");
        path
    }

    fn test_ca() -> OrgRoots {
        OrgRoots::load(&fixture("ca.cert")).expect("test CA")
    }

    /// Serves one TLS handshake with the `leaf` fixture; returns the loopback port.
    fn serve_once(leaf: &str) -> u16 {
        let identity = Identity::from_pkcs8(
            &std::fs::read(fixture(&format!("{leaf}.cert"))).expect("leaf cert"),
            &std::fs::read(fixture(&format!("{leaf}.pk8"))).expect("leaf key"),
        )
        .expect("identity");
        let acceptor = TlsAcceptor::new(identity).expect("acceptor");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        thread::spawn(move || {
            if let Ok((tcp, _)) = listener.accept()
                && let Ok(mut tls) = acceptor.accept(tcp)
            {
                let _ = tls.write_all(b"x");
                let _ = tls.read(&mut [0u8; 1]);
            }
        });
        port
    }

    /// Whether a handshake to `localhost` against the `leaf` fixture succeeds.
    fn handshake(roots: Option<&OrgRoots>, leaf: &str) -> bool {
        let port = serve_once(leaf);
        let tcp = std::net::TcpStream::connect(("127.0.0.1", port)).expect("connect");
        let connector = connector_with(roots).expect("connector");
        connector.connect("localhost", tcp).is_ok()
    }

    #[test]
    fn pg_tls_installed_root_trusts_the_provider_chain() {
        assert!(handshake(Some(&test_ca()), "localhost"));
    }

    #[test]
    fn pg_tls_without_the_root_refuses_the_chain() {
        assert!(!handshake(None, "localhost"));
    }

    #[test]
    fn pg_tls_root_still_checks_the_host_name() {
        assert!(!handshake(Some(&test_ca()), "other.invalid"));
    }

    #[test]
    fn pg_tls_debug_shows_path_and_count_only() {
        let shown = format!("{:?}", test_ca());
        assert!(shown.contains("ca.cert") && shown.contains("count: 1"));
        assert!(!shown.contains("CERTIFICATE") && !shown.contains("MII"));
    }

    #[test]
    fn pg_tls_load_reads_every_certificate_of_a_bundle() {
        let ca = std::fs::read_to_string(fixture("ca.cert")).expect("ca");
        let leaf = std::fs::read_to_string(fixture("localhost.cert")).expect("leaf");
        let bundle = scratch("bundle", &format!("{ca}\n{leaf}"));
        assert!(format!("{:?}", OrgRoots::load(&bundle).expect("bundle")).contains("count: 2"));
    }

    #[test]
    fn pg_tls_load_refuses_a_missing_file_and_a_file_without_certificates() {
        let missing = OrgRoots::load(Path::new("/no/such/roots.pem")).expect_err("missing");
        assert!(matches!(missing, TlsError::Unreadable(_)));
        let secret = "marker-not-a-certificate";
        let junk = scratch("junk", secret);
        let none = OrgRoots::load(&junk).expect_err("no certificate");
        assert!(matches!(none, TlsError::NoCertificate(_)));
        assert!(!none.to_string().contains(secret));
        let broken = scratch("broken", &format!("{PEM_BEGIN}\n{secret}\n{PEM_END}\n"));
        let err = OrgRoots::load(&broken).expect_err("unparsable");
        assert!(matches!(err, TlsError::Unparsable(_)));
        assert!(!err.to_string().contains(secret));
    }

    #[test]
    fn pg_tls_start_refuses_a_root_file_unless_the_mode_is_required() {
        let ca = fixture("ca.cert");
        let ca = ca.to_str().expect("utf-8 path");
        for mode in [
            None,
            Some("disabled"),
            Some("verify-ca"),
            Some("verify-full"),
            Some("preferred"),
            Some("bogus"),
        ] {
            let err = install_from(Some(ca), mode).expect_err("refused");
            assert!(matches!(err, TlsError::NeedsRequired), "{mode:?}");
        }
    }

    #[test]
    fn pg_tls_start_without_a_root_file_changes_nothing() {
        let _roots = ROOTS.lock().unwrap_or_else(PoisonError::into_inner);
        let before = installed();
        install_from(None, None).expect("unset");
        install_from(Some("  "), Some("disabled")).expect("blank");
        assert_eq!(installed(), before);
    }

    #[test]
    fn pg_tls_start_refuses_a_missing_root_file_under_required() {
        let err = install_from(Some("/no/such/roots.pem"), Some("required")).expect_err("missing");
        assert!(matches!(err, TlsError::Unreadable(_)));
    }

    #[test]
    fn pg_tls_install_works_once_and_a_second_call_errs() {
        let _roots = ROOTS.lock().unwrap_or_else(PoisonError::into_inner);
        let ca = fixture("ca.cert");
        install_from(ca.to_str(), Some("required")).expect("first");
        assert!(connector().is_ok());
        install_from(ca.to_str(), Some("required")).expect("the same file again");
        let second = install(test_ca()).expect_err("second install");
        assert!(matches!(second, TlsError::AlreadyInstalled));
    }
}
