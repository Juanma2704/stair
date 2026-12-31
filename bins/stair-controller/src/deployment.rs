// SPDX-License-Identifier: Apache-2.0
//! The one deployment flag now lives in `stair-rt`, so the Table API reads the same value
//! (P13.6 AM-9); this module keeps the controller's import path.

pub use stair_rt::Deployment;
