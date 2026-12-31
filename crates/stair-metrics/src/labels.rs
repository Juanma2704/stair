// SPDX-License-Identifier: Apache-2.0
//! Label values shared by more than one crate.

use prometheus_client::encoding::EncodeLabelSet;

/// Declares a closed set of label values with their snake_case text: the enum, `as_str`, and its
/// `EncodeLabelValue`. A derived `EncodeLabelValue` would print the variant name as written.
#[macro_export]
macro_rules! label_values {
    (
        $(#[$meta:meta])*
        $vis:vis enum $name:ident {
            $($(#[$variant_meta:meta])* $variant:ident => $text:literal),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
        $vis enum $name {
            $($(#[$variant_meta])* $variant),+
        }

        impl $name {
            /// The label value.
            #[allow(dead_code, reason = "not every set is read outside its encoder")]
            $vis const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }
        }

        impl $crate::prometheus_client::encoding::EncodeLabelValue for $name {
            fn encode(
                &self,
                encoder: &mut $crate::prometheus_client::encoding::LabelValueEncoder,
            ) -> ::std::result::Result<(), ::std::fmt::Error> {
                $crate::prometheus_client::encoding::EncodeLabelValue::encode(&self.as_str(), encoder)
            }
        }
    };
}

label_values! {
    /// How an operation ended. Every measured operation counts both arms (architecture D3).
    pub enum Outcome {
        /// It did what was asked.
        Ok => "ok",
        /// It failed.
        Error => "error",
    }
}

impl Outcome {
    /// `Ok` for `Ok(_)`, `Error` for `Err(_)`.
    pub fn of<T, E>(result: &Result<T, E>) -> Self {
        if result.is_ok() {
            Outcome::Ok
        } else {
            Outcome::Error
        }
    }
}

/// A label set with only an outcome.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct OutcomeLabels {
    /// How it ended.
    pub outcome: Outcome,
}

impl OutcomeLabels {
    /// The label set of `result`.
    pub fn of<T, E>(result: &Result<T, E>) -> Self {
        OutcomeLabels {
            outcome: Outcome::of(result),
        }
    }
}

/// Which build this process is (P13.6 PD19): `open` without the kernel, `enterprise` with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Edition {
    /// The default build.
    Open,
    /// The build with the `kernel` feature.
    Enterprise,
}

impl Edition {
    /// The label value.
    pub fn as_str(self) -> &'static str {
        match self {
            Edition::Open => "open",
            Edition::Enterprise => "enterprise",
        }
    }
}
