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

//! Ed25519 credential storage, environment resolution, and Backpack request signing.

use std::{collections::HashMap, fmt, sync::Arc};

use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signer, SigningKey};
use nautilus_core::string::secret::{REDACTED, SecretString};
use zeroize::Zeroizing;

use crate::{
    common::consts::{
        BACKPACK_API_KEY_VAR, BACKPACK_API_SECRET_VAR, BACKPACK_MAINNET_API_KEY_VAR,
        BACKPACK_MAINNET_API_SECRET_VAR,
    },
    signing::{
        BackpackParameters, BackpackReceiveWindow, canonical_rest_payload,
        canonical_ws_subscribe_payload,
    },
};

/// Ed25519 Backpack Exchange API credential backed by a zeroized 32-byte seed.
///
/// `Debug` and `Display` always redact key material.
#[derive(Clone)]
pub struct BackpackCredential {
    seed: Arc<Zeroizing<[u8; 32]>>,
    verifying_key: String,
}

impl fmt::Debug for BackpackCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(BackpackCredential))
            .field("credential", &REDACTED)
            .finish()
    }
}

impl fmt::Display for BackpackCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl BackpackCredential {
    /// Builds a credential from a base64-encoded 32-byte Ed25519 seed and optional verifying key.
    ///
    /// When `api_key` is provided, it must match the base64 Ed25519 verifying key derived from
    /// `api_secret`. Error messages never include raw secret or key material.
    ///
    /// # Errors
    ///
    /// Returns an error if `api_secret` is not canonical 32-byte base64 or if a provided
    /// `api_key` does not match the derived verifying key.
    pub fn new(api_key: Option<&str>, api_secret: &str) -> anyhow::Result<Self> {
        let secret_trimmed = api_secret.trim();
        let decoded = Zeroizing::new(
            STANDARD
                .decode(secret_trimmed)
                .map_err(|_| anyhow::anyhow!("Backpack API secret must be valid base64"))?,
        );
        if decoded.len() != 32 || secret_trimmed.len() != 44 {
            anyhow::bail!("Backpack API secret must decode to a canonical 32-byte Ed25519 seed");
        }

        let mut bytes = Zeroizing::new([0_u8; 32]);
        bytes.copy_from_slice(&decoded);
        let verifying_key =
            STANDARD.encode(SigningKey::from_bytes(&bytes).verifying_key().as_bytes());

        if let Some(provided_key) = api_key.map(str::trim).filter(|k| !k.is_empty())
            && provided_key != verifying_key
        {
            anyhow::bail!(
                "Backpack API key does not match the Ed25519 verifying key derived from API secret"
            );
        }

        Ok(Self {
            seed: Arc::new(bytes),
            verifying_key,
        })
    }

    /// Resolves credentials from explicit config values, falling back to
    /// `BACKPACK_MAINNET_API_{KEY,SECRET}` and then `BACKPACK_API_{KEY,SECRET}`.
    ///
    /// # Errors
    ///
    /// Returns an error if no API secret is available or if credentials fail validation.
    pub fn resolve(
        api_key: Option<&SecretString>,
        api_secret: Option<&SecretString>,
    ) -> anyhow::Result<Self> {
        let resolved_secret = resolve_secret(
            api_secret,
            &[BACKPACK_MAINNET_API_SECRET_VAR, BACKPACK_API_SECRET_VAR],
        )
        .ok_or_else(|| {
            anyhow::anyhow!(
                "missing Backpack API secret: provide api_secret or set {BACKPACK_MAINNET_API_SECRET_VAR}"
            )
        })?;

        let resolved_key = resolve_secret(
            api_key,
            &[BACKPACK_MAINNET_API_KEY_VAR, BACKPACK_API_KEY_VAR],
        );

        Self::new(
            resolved_key.as_ref().map(|v| v.as_str()),
            resolved_secret.as_str(),
        )
    }

    /// Returns whether an API secret is present in config or environment variables.
    #[must_use]
    pub fn is_available(api_secret: Option<&SecretString>) -> bool {
        resolve_secret(
            api_secret,
            &[BACKPACK_MAINNET_API_SECRET_VAR, BACKPACK_API_SECRET_VAR],
        )
        .is_some()
    }

    /// Returns the base64-encoded Ed25519 verifying key (`X-API-Key`).
    #[must_use]
    pub fn verifying_key(&self) -> &str {
        &self.verifying_key
    }

    /// Produces a base64 Ed25519 signature over `payload`.
    ///
    /// # Errors
    ///
    /// Returns a sanitized error if signing fails.
    pub fn sign(&self, payload: &str) -> anyhow::Result<String> {
        let signing_key = SigningKey::from_bytes(&self.seed);
        let signature = signing_key.sign(payload.as_bytes());
        Ok(STANDARD.encode(signature.to_bytes()))
    }

    /// Signs a REST request and returns the four Backpack authentication headers.
    ///
    /// # Errors
    ///
    /// Returns an error if `timestamp_ms` overflows `i64` or signing fails.
    pub fn rest_headers(
        &self,
        instruction: &str,
        parameters: &BackpackParameters,
        timestamp_ms: u64,
        window: BackpackReceiveWindow,
    ) -> anyhow::Result<HashMap<String, String>> {
        anyhow::ensure!(
            i64::try_from(timestamp_ms).is_ok(),
            "Backpack request timestamp out of range"
        );
        let canonical = canonical_rest_payload(instruction, parameters, timestamp_ms, window);
        let signature = self.sign(&canonical)?;
        Ok(HashMap::from([
            ("X-API-Key".to_string(), self.verifying_key.clone()),
            ("X-Signature".to_string(), signature),
            ("X-Timestamp".to_string(), timestamp_ms.to_string()),
            ("X-Window".to_string(), window.milliseconds().to_string()),
        ]))
    }

    /// Signs a private WebSocket subscription and returns `[verifyingKey, signature, timestamp, window]`.
    ///
    /// All four elements are JSON strings as required by Backpack's WebSocket protocol.
    ///
    /// # Errors
    ///
    /// Returns an error if `timestamp_ms` overflows `i64` or signing fails.
    pub fn ws_subscribe_signature(
        &self,
        timestamp_ms: u64,
        window: BackpackReceiveWindow,
    ) -> anyhow::Result<[String; 4]> {
        anyhow::ensure!(
            i64::try_from(timestamp_ms).is_ok(),
            "Backpack WS timestamp out of range"
        );
        let canonical = canonical_ws_subscribe_payload(timestamp_ms, window);
        let signature = self.sign(&canonical)?;
        Ok([
            self.verifying_key.clone(),
            signature,
            timestamp_ms.to_string(),
            window.milliseconds().to_string(),
        ])
    }
}

fn resolve_secret(explicit: Option<&SecretString>, env_vars: &[&str]) -> Option<Zeroizing<String>> {
    if let Some(value) = explicit {
        let trimmed = value.expose_secret().trim();
        if !trimmed.is_empty() {
            return Some(Zeroizing::new(trimmed.to_string()));
        }
    }

    for var in env_vars {
        if let Ok(value) = std::env::var(var) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                return Some(Zeroizing::new(trimmed.to_string()));
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn test_rfc8032_section_7_1_vector() {
        // Public RFC 8032 section 7.1 test 1 seed (not a live credential)
        let seed = STANDARD.encode([
            0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec,
            0x2c, 0xc4, 0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03,
            0x1c, 0xae, 0x7f, 0x60,
        ]);
        let credential = BackpackCredential::new(None, &seed).unwrap();
        let signature = STANDARD.decode(credential.sign("").unwrap()).unwrap();
        let expected = [
            0xe5, 0x56, 0x43, 0x00, 0xc3, 0x60, 0xac, 0x72, 0x90, 0x86, 0xe2, 0xcc, 0x80, 0x6e,
            0x82, 0x8a, 0x84, 0x87, 0x7f, 0x1e, 0xb8, 0xe5, 0xd9, 0x74, 0xd8, 0x73, 0xe0, 0x65,
            0x22, 0x49, 0x01, 0x55, 0x5f, 0xb8, 0x82, 0x15, 0x90, 0xa3, 0x3b, 0xac, 0xc6, 0x1e,
            0x39, 0x70, 0x1c, 0xf9, 0xb4, 0x6b, 0xd2, 0x5b, 0xf5, 0xf0, 0x59, 0x5b, 0xbe, 0x24,
            0x65, 0x51, 0x41, 0x43, 0x8e, 0x7a, 0x10, 0x0b,
        ];
        assert_eq!(signature, expected);
        assert!(!format!("{credential:?}").contains(&seed));
        assert!(!format!("{credential:?}").contains(credential.verifying_key()));
        assert_eq!(format!("{credential}"), REDACTED);
    }

    #[rstest]
    fn test_matching_and_mismatched_api_key_validation() {
        let seed = STANDARD.encode([7_u8; 32]);
        let derived = BackpackCredential::new(None, &seed).unwrap();
        let key = derived.verifying_key().to_string();

        let matched = BackpackCredential::new(Some(&key), &seed).unwrap();
        assert_eq!(matched.verifying_key(), key);

        let wrong_key = STANDARD.encode([9_u8; 32]);
        let err = BackpackCredential::new(Some(&wrong_key), &seed).unwrap_err();
        assert!(!err.to_string().contains(&seed));
        assert!(!err.to_string().contains(&wrong_key));
    }

    #[rstest]
    fn test_ws_subscribe_signature_all_strings() {
        let seed = STANDARD.encode([7_u8; 32]);
        let cred = BackpackCredential::new(None, &seed).unwrap();
        let sig = cred
            .ws_subscribe_signature(1_614_550_000_000, BackpackReceiveWindow::default())
            .unwrap();
        assert_eq!(sig[0], cred.verifying_key());
        assert_eq!(
            sig[1],
            cred.sign("instruction=subscribe&timestamp=1614550000000&window=5000")
                .unwrap()
        );
        assert_eq!(sig[2], "1614550000000");
        assert_eq!(sig[3], "5000");
    }

    #[rstest]
    fn test_malformed_secret_never_leaks_in_error() {
        for bad in ["not-secret-key-material", "", "YWJj", "a\n"] {
            let err = BackpackCredential::new(None, bad).unwrap_err();
            if !bad.is_empty() {
                assert!(!err.to_string().contains(bad));
            }
        }
        assert!(BackpackCredential::new(None, &STANDARD.encode([1_u8; 64])).is_err());
    }
}
