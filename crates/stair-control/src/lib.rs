// SPDX-License-Identifier: Apache-2.0
//! Wire layer for the Stair control plane: generated `.proto` types, the
//! newtypes that cover their plain ids, the controller-facing client half
//! of the control stream (ticket 2), the worker-side session half
//! (ticket 3), and the fake-worker test harness behind `test-util`
//! (ticket 4) — `impl/phases/phase-1/PHASE1_P1.1_WIRE_STAIR_CONTROL.md`.

pub mod backoff;
pub mod client;
pub mod credentials;
pub mod ids;
pub mod leader;
pub mod pb;
pub mod service;
pub mod session;
#[cfg(feature = "test-util")]
pub mod testing;
pub mod usage;

#[cfg(feature = "test-util")]
pub use client::open_control_stream_over_channel;
pub use client::{
    ConfiguredEndpoint, ConnectError, ControlStreamError, ControlStreamResponses,
    ControlStreamSender, StreamClosed, open_control_stream, reconnect_future,
};
pub use credentials::{
    AccessTokenLookup, Credential, CredentialClient, FetchError, ServiceHash, TokenHashes, ct_eq,
};
pub use ids::{AssignmentVersion, ResourceGroup, ScopeId, TaskId, TermId, WorkerId};
pub use service::WorkerControlService;
pub use session::{
    Continue, RESPONSE_CHANNEL_CAPACITY, ResponseChannelFull, ResponseSender, SessionExit,
    SessionHandler, WorkerSession, WorkerSessionState,
};
