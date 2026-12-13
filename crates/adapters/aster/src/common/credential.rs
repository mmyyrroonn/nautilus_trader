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

//! Aster API credential resolution.

use std::fmt::Debug;

use nautilus_core::string::secret::REDACTED;
use zeroize::Zeroizing;

use crate::{common::enums::AsterEnvironment, signing::AsterEip712Signer};

/// Mainnet environment variable holding the Aster API wallet private key.
pub const ASTER_MAINNET_SIGNER_PRIVATE_KEY_ENV: &str = "ASTER_MAINNET_SIGNER_PRIVATE_KEY";

/// Mainnet environment variable holding the Aster API wallet (signer) address.
pub const ASTER_MAINNET_SIGNER_ADDRESS_ENV: &str = "ASTER_MAINNET_SIGNER_ADDRESS";

/// Mainnet environment variable holding the Aster master account (user) address.
pub const ASTER_MAINNET_USER_ADDRESS_ENV: &str = "ASTER_MAINNET_USER_ADDRESS";

/// Testnet environment variable holding the Aster API wallet private key.
pub const ASTER_TESTNET_SIGNER_PRIVATE_KEY_ENV: &str = "ASTER_TESTNET_SIGNER_PRIVATE_KEY";

/// Testnet environment variable holding the Aster API wallet (signer) address.
pub const ASTER_TESTNET_SIGNER_ADDRESS_ENV: &str = "ASTER_TESTNET_SIGNER_ADDRESS";

/// Testnet environment variable holding the Aster master account (user) address.
pub const ASTER_TESTNET_USER_ADDRESS_ENV: &str = "ASTER_TESTNET_USER_ADDRESS";

/// Returns `(private_key_var, signer_address_var, user_address_var)` for `environment`.
#[must_use]
pub const fn credential_env_vars(
    environment: AsterEnvironment,
) -> (&'static str, &'static str, &'static str) {
    match environment {
        AsterEnvironment::Mainnet => (
            ASTER_MAINNET_SIGNER_PRIVATE_KEY_ENV,
            ASTER_MAINNET_SIGNER_ADDRESS_ENV,
            ASTER_MAINNET_USER_ADDRESS_ENV,
        ),
        AsterEnvironment::Testnet => (
            ASTER_TESTNET_SIGNER_PRIVATE_KEY_ENV,
            ASTER_TESTNET_SIGNER_ADDRESS_ENV,
            ASTER_TESTNET_USER_ADDRESS_ENV,
        ),
    }
}

/// Resolved Aster signing credentials.
///
/// Holds the EIP-712 signer alongside the `user` and `signer` addresses included in every signed
/// V3 request. The private key is never exposed via [`Debug`].
#[derive(Clone)]
pub struct AsterCredential {
    signer: AsterEip712Signer,
    signer_address: String,
    user_address: String,
}

impl Debug for AsterCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AsterCredential))
            .field("user_address", &self.user_address)
            .field("signer_address", &self.signer_address)
            .field("signer_private_key", &REDACTED)
            .finish()
    }
}

impl AsterCredential {
    /// Resolves credentials from config values, falling back to environment-specific variables.
    ///
    /// # Errors
    ///
    /// Returns an error if no private key can be found, if the key is malformed, or if an
    /// explicit signer address does not match the address derived from the key.
    pub fn resolve(
        config_private_key: Option<&str>,
        config_signer_address: Option<&str>,
        config_user_address: Option<&str>,
        environment: AsterEnvironment,
    ) -> anyhow::Result<Self> {
        Self::resolve_with_env(
            config_private_key,
            config_signer_address,
            config_user_address,
            environment,
            |key| std::env::var(key).ok(),
        )
    }

    /// Resolves credentials against a caller-supplied environment lookup.
    ///
    /// # Errors
    ///
    /// Returns an error if no private key can be found, if the key is malformed, or if an
    /// explicit signer address does not match the address derived from the key.
    pub fn resolve_with_env<F>(
        config_private_key: Option<&str>,
        config_signer_address: Option<&str>,
        config_user_address: Option<&str>,
        environment: AsterEnvironment,
        env_lookup: F,
    ) -> anyhow::Result<Self>
    where
        F: Fn(&str) -> Option<String>,
    {
        let (pk_env, signer_env, user_env) = credential_env_vars(environment);

        let resolve_value = |configured: Option<&str>, env_key: &str| {
            configured
                .map(str::to_string)
                .filter(|value| !value.trim().is_empty())
                .or_else(|| env_lookup(env_key).filter(|value| !value.trim().is_empty()))
        };

        let private_key =
            Zeroizing::new(resolve_value(config_private_key, pk_env).ok_or_else(|| {
                anyhow::anyhow!(
                    "Aster signer private key not found: set `signer_private_key` on the \
                     execution client config or the `{pk_env}` environment variable"
                )
            })?);

        let signer = AsterEip712Signer::for_environment(private_key.trim(), environment)?;
        let derived_address = signer.address_hex();

        if let Some(configured) = resolve_value(config_signer_address, signer_env)
            && !addresses_equal(&configured, &derived_address)
        {
            anyhow::bail!(
                "Aster signer address mismatch: configured {configured}, but the private key \
                 derives {derived_address}"
            );
        }

        let user_address = resolve_value(config_user_address, user_env).map_or_else(
            || derived_address.clone(),
            |value| value.trim().to_lowercase(),
        );

        Ok(Self {
            signer,
            signer_address: derived_address,
            user_address,
        })
    }

    /// Returns the EIP-712 signer.
    #[must_use]
    pub const fn signer(&self) -> &AsterEip712Signer {
        &self.signer
    }

    /// Returns the API wallet (signer) address, lowercase and `0x`-prefixed.
    #[must_use]
    pub fn signer_address(&self) -> &str {
        &self.signer_address
    }

    /// Returns the master account (user) address, lowercase and `0x`-prefixed.
    #[must_use]
    pub fn user_address(&self) -> &str {
        &self.user_address
    }

    /// Returns whether the signer address and the user address are the same wallet.
    #[must_use]
    pub fn is_self_signed(&self) -> bool {
        addresses_equal(&self.signer_address, &self.user_address)
    }
}

fn addresses_equal(left: &str, right: &str) -> bool {
    left.trim().eq_ignore_ascii_case(right.trim())
}

#[cfg(test)]
mod tests {
    use ahash::AHashMap;
    use rstest::rstest;

    use super::*;

    const TEST_PRIVATE_KEY: &str =
        "0xff3bdd43534543d421f05aec535965b5050ad6ac15345435345435453495e771";
    const TEST_ADDRESS: &str = "0xb67f9a782d3678a0bac50c22eacbb4924fe9d4cf";

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: AHashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |key: &str| map.get(key).cloned()
    }

    fn empty_env() -> impl Fn(&str) -> Option<String> {
        |_: &str| None
    }

    #[rstest]
    fn test_resolve_from_config_derives_addresses() {
        let credential = AsterCredential::resolve_with_env(
            Some(TEST_PRIVATE_KEY),
            None,
            None,
            AsterEnvironment::Mainnet,
            empty_env(),
        )
        .unwrap();

        assert_eq!(credential.signer_address(), TEST_ADDRESS);
        assert_eq!(credential.user_address(), TEST_ADDRESS);
        assert!(credential.is_self_signed());
        assert_eq!(credential.signer().chain_id(), 1666);
    }

    #[rstest]
    fn test_resolve_uses_environment_specific_vars_without_cross_bleed() {
        let master = "0x1111111111111111111111111111111111111111";
        let lookup = env(&[
            (ASTER_MAINNET_SIGNER_PRIVATE_KEY_ENV, TEST_PRIVATE_KEY),
            (ASTER_MAINNET_SIGNER_ADDRESS_ENV, TEST_ADDRESS),
            (ASTER_MAINNET_USER_ADDRESS_ENV, master),
        ]);

        let mainnet =
            AsterCredential::resolve_with_env(None, None, None, AsterEnvironment::Mainnet, &lookup)
                .unwrap();
        assert_eq!(mainnet.user_address(), master);
        assert_eq!(mainnet.signer().chain_id(), 1666);

        let testnet_err =
            AsterCredential::resolve_with_env(None, None, None, AsterEnvironment::Testnet, &lookup)
                .unwrap_err()
                .to_string();
        assert!(
            testnet_err.contains(ASTER_TESTNET_SIGNER_PRIVATE_KEY_ENV),
            "{testnet_err}"
        );
    }

    #[rstest]
    fn test_resolve_rejects_mismatched_signer_address() {
        let error = AsterCredential::resolve_with_env(
            Some(TEST_PRIVATE_KEY),
            Some("0x4444444444444444444444444444444444444444"),
            None,
            AsterEnvironment::Mainnet,
            empty_env(),
        )
        .unwrap_err()
        .to_string();

        assert!(error.contains("signer address mismatch"), "{error}");
    }

    #[rstest]
    fn test_debug_redacts_private_key() {
        let credential = AsterCredential::resolve_with_env(
            Some(TEST_PRIVATE_KEY),
            None,
            None,
            AsterEnvironment::Mainnet,
            empty_env(),
        )
        .unwrap();
        let rendered = format!("{credential:?}");
        assert!(rendered.contains(REDACTED), "{rendered}");
        assert!(!rendered.contains("ff3bdd43"), "{rendered}");
    }
}
