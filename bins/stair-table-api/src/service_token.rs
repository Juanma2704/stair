// SPDX-License-Identifier: Apache-2.0
//! A global service token for a named in-deployment service (the integration layer's egress), minted through the
//! controller and kept in a 0600 file the deploy reads. The name must also be listed as
//! `service:<name>` in `STAIR_SUPERADMINS`: that listing is what gives a global token reach.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use stair_bridge::{CONTROL_TOKEN_TABLE_API, SecretName, SecretSource};
use stair_control::pb::control::stair_control_client::StairControlClient;
use stair_control::pb::control::{
    ListServiceTokensRequest, MintServiceTokenRequest, RevokeServiceTokenRequest,
};
use stair_control::{Credential, CredentialClient};

use crate::{ControlAuth, RunError, controller_channel};

fn controller_error(status: tonic::Status) -> RunError {
    RunError::Controller(status.to_string())
}

/// Mints global token `name` into `file` unless the file holds one the controller still lists.
/// A replaced token is revoked after the new one is written, so the file never names a dead one.
/// Returns whether a token was written.
pub async fn ensure_global_token(
    controller_url: &str,
    name: &str,
    file: &Path,
) -> Result<bool, RunError> {
    let secrets = SecretSource::from_env();
    let token = secrets.resolve(&SecretName::parse(CONTROL_TOKEN_TABLE_API)?)?;
    let channel = controller_channel(controller_url)?;
    let credentials = CredentialClient::new(channel.clone(), Credential::new(token.into_inner()));
    let mut control = StairControlClient::with_interceptor(channel, ControlAuth(credentials));

    let old: Vec<String> = control
        .list_service_tokens(ListServiceTokensRequest {
            org_id: None,
            kind: None,
        })
        .await
        .map_err(controller_error)?
        .into_inner()
        .tokens
        .into_iter()
        .filter(|token| token.name == name)
        .map(|token| token.id)
        .collect();
    let on_disk = fs::read_to_string(file).is_ok_and(|text| !text.trim().is_empty());
    if on_disk && !old.is_empty() {
        return Ok(false);
    }

    let minted = control
        .mint_service_token(MintServiceTokenRequest {
            org_id: None,
            name: name.to_owned(),
            role: None,
            kind: None,
            key_id: None,
            max_live: None,
        })
        .await
        .map_err(controller_error)?
        .into_inner();
    write_private(file, &minted.token)?;
    for id in old {
        control
            .revoke_service_token(RevokeServiceTokenRequest { id, kind: None })
            .await
            .map_err(controller_error)?;
    }
    Ok(true)
}

/// A new 0600 file renamed over `path`, so a file that existed with looser rights is replaced.
fn write_private(path: &Path, text: &str) -> Result<(), RunError> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(".new");
    let temp = std::path::PathBuf::from(temp);
    let _ = fs::remove_file(&temp);
    let written = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .and_then(|mut out| out.write_all(text.as_bytes()))
        .and_then(|()| fs::rename(&temp, path));
    if written.is_err() {
        let _ = fs::remove_file(&temp);
    }
    Ok(written?)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn write_private_replaces_a_looser_file_with_a_0600_one() {
        let dir = std::env::temp_dir().join(format!("svc-token-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("token");
        fs::write(&file, "old").unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();

        write_private(&file, "stair-svc-global.integrations.s").unwrap();

        assert_eq!(
            fs::read_to_string(&file).unwrap(),
            "stair-svc-global.integrations.s"
        );
        assert_eq!(
            fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600
        );
        fs::remove_dir_all(&dir).unwrap();
    }
}
