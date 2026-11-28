// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! The matrix-rust-sdk implementation of `matrix-rtc-core`'s `MatrixBackend`.
//!
//! [`SdkMatrixBackend`] turns a `matrix_sdk::Client` into the backend the core and
//! the call layer drive: it sends, subscribes and reads through the SDK, and
//! hands back DTOs so neither depends on SDK types. Everything that does not
//! need the SDK lives in `matrix-rtc-core` (the Element Call dialects and
//! feeder) or `matrix-rtc-call` (transport selection and call orchestration).

mod rtc_requests;
mod recipient_scope;
pub use recipient_scope::{CallKeyRecipients, CallRecipientKeys};
pub mod sdk;

pub use sdk::{refresh_user_keys, FreshUserKeys, SdkMatrixBackend, TimelineIngest, timeline_ingest_from_raw};
