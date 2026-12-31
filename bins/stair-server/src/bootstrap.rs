// SPDX-License-Identifier: Apache-2.0
//! The bootstrap admin token (P13.7 D6, PD10, OS-7). It is a global service token named
//! `bootstrap`, minted through the controller's own credential RPCs: the catalog lock belongs to
//! the running controller, so `admin-token --rotate` cannot open the catalog beside it. The
//! plaintext exists in the mint reply and one 0600 file; the one `WARN` line on first start names
//! the file, never the token.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use stair_bridge::{CONTROL_TOKEN_TABLE_API, Secret, SecretError, SecretName, SecretSource};
use stair_control::leader::{AddressError, Controllers};
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::pb::control::{
    ListServiceTokensRequest, MintServiceTokenRequest, RevokeServiceTokenRequest,
};
use stair_control::{Credential, CredentialClient};
use stair_rt::CancellationToken;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Status};

const FILE_ENV: &str = "STAIR_BOOTSTRAP_TOKEN_FILE";
const DEFAULT_FILE: &str = "/var/lib/stair/admin-token";
const TOKEN_NAME: &str = "bootstrap";
/// How long first start waits for the controller to answer, as the Table API does for its config.
const CONTROLLER_ATTEMPTS: u32 = 60;
const CONTROLLER_RETRY: Duration = Duration::from_secs(1);

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("control token: {0}")]
    ControlToken(#[from] SecretError),
    #[error("controller url: {0}")]
    Address(#[from] AddressError),
    #[error("controller call failed: {0}")]
    Control(#[from] Status),
    #[error("token file {path}: {source}")]
    File { path: PathBuf, source: io::Error },
    #[error("runtime: {0}")]
    Runtime(#[from] io::Error),
}

/// `STAIR_BOOTSTRAP_TOKEN_FILE`, or `/var/lib/stair/admin-token`.
pub(crate) fn token_file() -> PathBuf {
    match std::env::var_os(FILE_ENV) {
        Some(path) if !path.is_empty() => PathBuf::from(path),
        _ => PathBuf::from(DEFAULT_FILE),
    }
}

pub(crate) struct GlobalToken {
    pub(crate) id: String,
    pub(crate) name: String,
}

/// The three credential calls the bootstrap needs.
pub(crate) trait TokenControl {
    async fn global_tokens(&self) -> Result<Vec<GlobalToken>, Status>;
    /// The new token's text.
    async fn mint(&self, name: &str) -> Result<Secret<String>, Status>;
    async fn revoke(&self, id: String) -> Result<(), Status>;
}

/// On an empty catalog (no global token) mints `bootstrap`, writes the file and logs the token
/// once. Waits for the controller to answer; returns early when `stop` is cancelled.
pub(crate) async fn first_start(
    control: &impl TokenControl,
    file: &Path,
    stop: &CancellationToken,
) -> Result<(), Error> {
    let Some(tokens) = list_when_up(control, stop).await? else {
        return Ok(());
    };
    if !tokens.is_empty() {
        return Ok(());
    }
    issue(control, file).await?;
    tracing::warn!(file = %file.display(), "bootstrap admin token written; read it from this file");
    Ok(())
}

/// Mints a new `bootstrap`, writes it to the file, then revokes the old ones, so there is never a
/// moment with no admin token. The token itself is only in the file.
pub(crate) async fn rotate(control: &impl TokenControl, file: &Path) -> Result<(), Error> {
    let old: Vec<_> = control
        .global_tokens()
        .await?
        .into_iter()
        .filter(|token| token.name == TOKEN_NAME)
        .collect();
    issue(control, file).await?;
    for token in old {
        control.revoke(token.id).await?;
    }
    Ok(())
}

async fn issue(control: &impl TokenControl, file: &Path) -> Result<Secret<String>, Error> {
    let token = control.mint(TOKEN_NAME).await?;
    write_token_file(file, token.expose()).map_err(|source| Error::File {
        path: file.to_owned(),
        source,
    })?;
    Ok(token)
}

async fn list_when_up(
    control: &impl TokenControl,
    stop: &CancellationToken,
) -> Result<Option<Vec<GlobalToken>>, Error> {
    let mut attempt = 1;
    loop {
        match control.global_tokens().await {
            Ok(tokens) => return Ok(Some(tokens)),
            Err(status) if attempt == CONTROLLER_ATTEMPTS => return Err(status.into()),
            Err(_) => attempt += 1,
        }
        tokio::select! {
            () = stop.cancelled() => return Ok(None),
            () = tokio::time::sleep(CONTROLLER_RETRY) => {}
        }
    }
}

/// A new 0600 file renamed over `path`, so a file that existed with looser rights is replaced.
fn write_token_file(path: &Path, token: &str) -> io::Result<()> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(".new");
    let temp = PathBuf::from(temp);
    match fs::remove_file(&temp) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let written = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .and_then(|mut file| file.write_all(token.as_bytes()))
        .and_then(|()| fs::rename(&temp, path));
    if written.is_err() {
        let _ = fs::remove_file(&temp);
    }
    written
}

#[derive(Clone)]
pub(crate) struct ControlAuth(CredentialClient);

impl Interceptor for ControlAuth {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        self.0.intercept().call(request)
    }
}

/// A lazy channel to the leader among the addresses in `url`, and the control-token interceptor
/// the roles call each other with.
pub(crate) fn control_channel(url: &str) -> Result<(Channel, ControlAuth), Error> {
    let secrets = SecretSource::from_env();
    let token = secrets.resolve(&SecretName::parse(CONTROL_TOKEN_TABLE_API)?)?;
    let channel = Controllers::parse(url)?.channel();
    let credentials = CredentialClient::new(channel.clone(), Credential::new(token.into_inner()));
    Ok((channel, ControlAuth(credentials)))
}

/// The controller over gRPC, as the Table API reaches it.
pub(crate) struct GrpcControl(StairControlClient<InterceptedService<Channel, ControlAuth>>);

impl GrpcControl {
    pub(crate) fn connect(controller_url: &str) -> Result<Self, Error> {
        let (channel, auth) = control_channel(controller_url)?;
        Ok(Self(StairControlClient::with_interceptor(channel, auth)))
    }
}

impl TokenControl for GrpcControl {
    async fn global_tokens(&self) -> Result<Vec<GlobalToken>, Status> {
        let reply = self
            .0
            .clone()
            .list_service_tokens(ListServiceTokensRequest {
                org_id: None,
                kind: None,
            })
            .await?
            .into_inner();
        Ok(reply
            .tokens
            .into_iter()
            .map(|token| GlobalToken {
                id: token.id,
                name: token.name,
            })
            .collect())
    }

    async fn mint(&self, name: &str) -> Result<Secret<String>, Status> {
        let reply = self
            .0
            .clone()
            .mint_service_token(MintServiceTokenRequest {
                org_id: None,
                name: name.to_owned(),
                role: None,
                kind: None,
                key_id: None,
                max_live: None,
            })
            .await?
            .into_inner();
        Ok(Secret::new(reply.token))
    }

    async fn revoke(&self, id: String) -> Result<(), Status> {
        self.0
            .clone()
            .revoke_service_token(RevokeServiceTokenRequest { id, kind: None })
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use super::*;

    /// A catalog of global tokens that mints `stair-svc-global.<name>.<n>`.
    #[derive(Default)]
    struct FakeControl {
        tokens: Mutex<Vec<(String, String)>>,
        minted: Mutex<u32>,
    }

    impl TokenControl for FakeControl {
        async fn global_tokens(&self) -> Result<Vec<GlobalToken>, Status> {
            let tokens = self.tokens.lock().expect("tokens");
            Ok(tokens
                .iter()
                .map(|(id, name)| GlobalToken {
                    id: id.clone(),
                    name: name.clone(),
                })
                .collect())
        }

        async fn mint(&self, name: &str) -> Result<Secret<String>, Status> {
            let mut minted = self.minted.lock().expect("minted");
            *minted += 1;
            let id = format!("id-{minted}");
            let text = format!("stair-svc-global.{name}.secret{minted}marker");
            self.tokens
                .lock()
                .expect("tokens")
                .push((id, name.to_owned()));
            Ok(Secret::new(text))
        }

        async fn revoke(&self, id: String) -> Result<(), Status> {
            self.tokens
                .lock()
                .expect("tokens")
                .retain(|(held, _)| *held != id);
            Ok(())
        }
    }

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

    fn capture() -> (LogBuf, tracing::subscriber::DefaultGuard) {
        let buf = LogBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        (buf, tracing::subscriber::set_default(subscriber))
    }

    fn lines(buf: &LogBuf) -> Vec<String> {
        String::from_utf8(buf.0.lock().expect("log buffer").clone())
            .expect("utf8")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("stair-bootstrap-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("scratch dir");
        dir.join("admin-token")
    }

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).expect("file").permissions().mode() & 0o777
    }

    /// V41 (against a fake controller), V43.
    #[tokio::test]
    async fn bootstrap_first_start_mints_once_writes_0600_and_logs_one_line() {
        let (logs, _guard) = capture();
        let file = scratch("first");
        let control = FakeControl::default();
        let stop = CancellationToken::new();

        first_start(&control, &file, &stop).await.expect("first");
        first_start(&control, &file, &stop).await.expect("second");

        let token = fs::read_to_string(&file).expect("token file");
        assert_eq!(token, "stair-svc-global.bootstrap.secret1marker");
        assert_eq!(mode(&file), 0o600);
        assert_eq!(
            *control.minted.lock().expect("minted"),
            1,
            "second start mints nothing"
        );
        let logged = lines(&logs);
        assert!(
            logged.iter().all(|line| !line.contains("secret1marker")),
            "the token is in no log line"
        );
        let warns = logged.iter().filter(|line| line.contains("WARN")).count();
        assert_eq!(warns, 1, "first start logs one WARN line, naming the file");
    }

    #[tokio::test]
    async fn bootstrap_first_start_leaves_a_catalog_with_a_global_token_alone() {
        let file = scratch("existing");
        let control = FakeControl::default();
        control
            .tokens
            .lock()
            .expect("tokens")
            .push(("id-0".to_owned(), "ops".to_owned()));

        first_start(&control, &file, &CancellationToken::new())
            .await
            .expect("start");

        assert!(!file.exists());
        assert_eq!(*control.minted.lock().expect("minted"), 0);
    }

    /// V42 (against a fake controller).
    #[tokio::test]
    async fn bootstrap_rotate_revokes_the_old_token_and_writes_a_new_one() {
        let (logs, _guard) = capture();
        let file = scratch("rotate");
        let control = FakeControl::default();
        first_start(&control, &file, &CancellationToken::new())
            .await
            .expect("first");
        control
            .tokens
            .lock()
            .expect("tokens")
            .push(("id-ops".to_owned(), "ops".to_owned()));
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).expect("loosen");

        rotate(&control, &file).await.expect("rotate");

        assert_eq!(
            fs::read_to_string(&file).expect("token file"),
            "stair-svc-global.bootstrap.secret2marker"
        );
        assert_eq!(mode(&file), 0o600);
        let held: Vec<_> = control.tokens.lock().expect("tokens").clone();
        assert_eq!(
            held,
            [
                ("id-ops".to_owned(), "ops".to_owned()),
                ("id-2".to_owned(), TOKEN_NAME.to_owned())
            ],
            "only the bootstrap token was replaced"
        );
        assert!(
            lines(&logs)
                .iter()
                .all(|line| !line.contains("secret2marker")),
            "rotate never logs the token"
        );
    }

    #[test]
    fn bootstrap_token_file_write_leaves_no_temp_file() {
        let file = scratch("temp");
        write_token_file(&file, "one").expect("write");
        let mut temp = file.as_os_str().to_owned();
        temp.push(".new");
        assert!(!PathBuf::from(temp).exists());
        assert_eq!(fs::read_to_string(&file).expect("read"), "one");
    }
}
