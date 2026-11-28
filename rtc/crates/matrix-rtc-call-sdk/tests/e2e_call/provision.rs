// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! On-the-fly user provisioning against a disposable test homeserver.
//!
//! This helper requires client-server registration with dummy authentication.
//! It does not implement shared-secret registration; use a dedicated test
//! deployment rather than enabling open registration on a production server.

use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

pub struct Credentials {
    pub user: String,
    pub password: String,
    /// The C-S API URL of the homeserver the user lives on.
    pub homeserver: String,
}

/// A suffix unique per test run, so reruns against a long-lived stack never
/// collide on usernames.
pub fn run_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before the epoch")
        .as_nanos();
    format!("{nanos:x}")
}

/// Register a fresh throwaway user `{prefix}-{suffix}`.
pub async fn register_user(
    http: &reqwest::Client,
    homeserver: &str,
    prefix: &str,
    suffix: &str,
) -> Result<Credentials, Box<dyn Error>> {
    let user = format!("{prefix}-{suffix}");
    let password = format!("test-{suffix}");

    let response = http
        .post(format!(
            "{}/_matrix/client/v3/register",
            homeserver.trim_end_matches('/')
        ))
        .json(&serde_json::json!({
            "username": user,
            "password": password,
            "auth": {"type": "m.login.dummy"},
            // The test logs in itself (it wants a fresh device + sync service),
            // so skip the access token this call would otherwise mint.
            "inhibit_login": true,
        }))
        .send()
        .await?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!("registration of {user} failed: {status} {body}").into());
    }

    println!("[provision] registered {user}");
    Ok(Credentials {
        user,
        password,
        homeserver: homeserver.to_owned(),
    })
}
