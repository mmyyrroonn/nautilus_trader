// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Credential validation and environment resolution for Arcus accounts.

use std::sync::Arc;

use nautilus_core::string::secret::SecretString;
use zeroize::Zeroizing;

use crate::{
    common::{consts::ARCUS_MAX_SUBACCOUNT_ID, enums::ArcusEnvironment},
    signing::ArcusSigner,
};

/// Validates a 20-byte Ethereum master address and subaccount index (`0..=9`).
///
/// # Errors
///
/// Returns an error for malformed hex syntax or a subaccount outside `0..=9`.
pub fn validate_address(address: &str, account_index: u8) -> anyhow::Result<()> {
    anyhow::ensure!(
        account_index <= ARCUS_MAX_SUBACCOUNT_ID,
        "Arcus account index must be 0 through {ARCUS_MAX_SUBACCOUNT_ID}"
    );
    validate_eth_address(address)
}

/// Validates a 20-byte hexadecimal Ethereum address (`0x` + 40 hex digits).
///
/// # Errors
///
/// Returns an error if the address is not 42 characters starting with `0x`/`0X` followed by ASCII hex.
pub fn validate_eth_address(address: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        address.len() == 42
            && address.as_bytes()[0] == b'0'
            && matches!(address.as_bytes()[1], b'x' | b'X')
            && address.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit),
        "Invalid Arcus Ethereum address"
    );
    Ok(())
}

/// Validates the case-sensitive client identifier accepted by Arcus.
///
/// # Errors
///
/// Returns an error for invalid length or characters outside `[A-Za-z0-9_-]{1,36}`.
pub fn validate_client_id(id: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !id.is_empty()
            && id.len() <= 36
            && id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
        "Arcus client ID must contain 1 through 36 ASCII letters, digits, hyphens or underscores"
    );
    Ok(())
}

/// Resolves and normalizes the owning Ethereum address from config or environment.
///
/// # Errors
///
/// Returns an error if the address is absent or malformed.
pub fn resolve_address(
    configured: Option<&str>,
    environment: ArcusEnvironment,
) -> anyhow::Result<String> {
    let var = format!("{}_ADDRESS", environment.env_prefix());
    let address = configured
        .map(str::to_owned)
        .or_else(|| std::env::var(&var).ok())
        .ok_or_else(|| anyhow::anyhow!("Arcus address is required ({var})"))?;
    validate_eth_address(&address)?;
    Ok(address.to_ascii_lowercase())
}

/// Resolves the Ed25519 signer and checks any explicitly supplied public key.
///
/// # Errors
///
/// Returns an error for missing or malformed secrets or a mismatched public key.
pub fn resolve_signer(
    api_secret: Option<&SecretString>,
    api_key: Option<&str>,
    environment: ArcusEnvironment,
) -> anyhow::Result<Arc<ArcusSigner>> {
    let secret_var = format!("{}_API_SECRET", environment.env_prefix());
    let seed = Zeroizing::new(
        api_secret
            .map(|secret| secret.expose_secret().to_owned())
            .or_else(|| std::env::var(&secret_var).ok())
            .ok_or_else(|| {
                anyhow::anyhow!("Arcus Ed25519 API secret is required ({secret_var})")
            })?,
    );
    let signer = ArcusSigner::from_seed_hex(&seed)?;
    let key_var = format!("{}_API_KEY", environment.env_prefix());

    if let Some(key) = api_key
        .map(str::to_owned)
        .or_else(|| std::env::var(&key_var).ok())
    {
        anyhow::ensure!(
            key.trim_start_matches("0x")
                .trim_start_matches("0X")
                .eq_ignore_ascii_case(signer.api_key().trim_start_matches("0x")),
            "Arcus API key does not match the Ed25519 seed"
        );
    }

    Ok(Arc::new(signer))
}
