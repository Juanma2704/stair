// SPDX-License-Identifier: Apache-2.0
//! Per-instance limits (D3, D4, D7, D10).

use std::time::Duration;

const FIVE_GIB: u64 = 5 * 1024 * 1024 * 1024;
const MAX_DOWNLOAD_SECS: u64 = 600;
/// S3 refuses to presign past 7 days; a longer upload TTL would fail after the row is committed.
const MAX_UPLOAD_URL_SECS: u64 = 7 * 24 * 60 * 60;
/// Keeps `now() + window` far from the SQL interval limit.
const MAX_REGISTER_WINDOW_SECS: u64 = 365 * 24 * 60 * 60;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSettings {
    /// Default and ceiling 5 GiB (D3).
    pub max_file_bytes: u64,
    /// Default 24 h (D4).
    pub register_window: Duration,
    /// Default 60 s (D7).
    pub upload_url_ttl: Duration,
    /// Default 300 s (D7).
    pub download_url_ttl: Duration,
    /// Default and ceiling 600 s (D7).
    pub download_url_max: Duration,
    /// Default 100 (D10).
    pub pending_cap: u32,
}

impl Default for FileSettings {
    fn default() -> Self {
        Self {
            max_file_bytes: FIVE_GIB,
            register_window: Duration::from_secs(24 * 60 * 60),
            upload_url_ttl: Duration::from_secs(60),
            download_url_ttl: Duration::from_secs(300),
            download_url_max: Duration::from_secs(MAX_DOWNLOAD_SECS),
            pending_cap: 100,
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("file setting refused: {0}")]
pub struct SettingsError(&'static str);

impl FileSettings {
    /// Refuses `max_file_bytes` of 0 or over 5 GiB, `download_url_max` over 600 s,
    /// `download_url_ttl` over `download_url_max`, `upload_url_ttl` over 7 days, `register_window`
    /// over 365 days, and any zero duration or cap.
    pub fn validated(self) -> Result<Self, SettingsError> {
        if self.max_file_bytes == 0 || self.max_file_bytes > FIVE_GIB {
            return Err(SettingsError("max_file_bytes"));
        }
        if self.download_url_max > Duration::from_secs(MAX_DOWNLOAD_SECS) {
            return Err(SettingsError("download_url_max"));
        }
        if self.download_url_ttl > self.download_url_max {
            return Err(SettingsError("download_url_ttl"));
        }
        if self.upload_url_ttl > Duration::from_secs(MAX_UPLOAD_URL_SECS) {
            return Err(SettingsError("upload_url_ttl"));
        }
        if self.register_window > Duration::from_secs(MAX_REGISTER_WINDOW_SECS) {
            return Err(SettingsError("register_window"));
        }
        let zero = [
            self.register_window,
            self.upload_url_ttl,
            self.download_url_ttl,
            self.download_url_max,
        ]
        .contains(&Duration::ZERO);
        if zero || self.pending_cap == 0 {
            return Err(SettingsError("zero duration or cap"));
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_validate() {
        assert_eq!(
            FileSettings::default().validated(),
            Ok(FileSettings::default())
        );
    }

    #[test]
    fn refusals() {
        let base = FileSettings::default;
        let cases = [
            FileSettings {
                max_file_bytes: 0,
                ..base()
            },
            FileSettings {
                max_file_bytes: FIVE_GIB + 1,
                ..base()
            },
            FileSettings {
                download_url_max: Duration::from_secs(601),
                ..base()
            },
            FileSettings {
                download_url_ttl: Duration::from_secs(601),
                ..base()
            },
            FileSettings {
                download_url_max: Duration::from_secs(100),
                download_url_ttl: Duration::from_secs(101),
                ..base()
            },
            FileSettings {
                upload_url_ttl: Duration::ZERO,
                ..base()
            },
            FileSettings {
                register_window: Duration::ZERO,
                ..base()
            },
            FileSettings {
                pending_cap: 0,
                ..base()
            },
            FileSettings {
                upload_url_ttl: Duration::from_secs(MAX_UPLOAD_URL_SECS + 1),
                ..base()
            },
            FileSettings {
                register_window: Duration::from_secs(MAX_REGISTER_WINDOW_SECS + 1),
                ..base()
            },
        ];
        for case in cases {
            assert!(case.clone().validated().is_err(), "{case:?}");
        }
    }
}
