// SPDX-License-Identifier: Apache-2.0
//! What `stair-server` says when authentication is off (P13.7 OS-6, AS-1).

use std::net::SocketAddr;

use stair_table::AuthMode;

/// Under `off` the Table API checks no credential: say so, with the address it listens on.
pub(crate) fn warn_unauthenticated(mode: AuthMode, listen: SocketAddr) {
    if mode == AuthMode::Off {
        tracing::warn!(%listen, "authentication is off: no credential is checked on this address");
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct LogBuf(Arc<Mutex<Vec<u8>>>);

    impl io::Write for LogBuf {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn logged(mode: AuthMode, listen: SocketAddr) -> String {
        let buf = LogBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || warn_unauthenticated(mode, listen));
        String::from_utf8(buf.0.lock().expect("log buffer").clone()).expect("utf8")
    }

    /// V40 and SV2.
    #[test]
    fn server_off_warns_with_the_address_and_enforce_stays_quiet() {
        let open: SocketAddr = "0.0.0.0:8080".parse().expect("addr");

        let off = logged(AuthMode::Off, open);

        assert!(off.contains("WARN"), "{off}");
        assert!(off.contains("0.0.0.0:8080"), "{off}");
        assert!(off.contains("no credential is checked"), "{off}");
        assert!(logged(AuthMode::Enforce, open).is_empty());
    }
}
