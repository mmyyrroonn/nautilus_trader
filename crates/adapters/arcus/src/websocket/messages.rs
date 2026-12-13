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

//! Events and subscription identity helpers for Arcus WebSocket streams.

use serde_json::Value;

/// Events preserve connection boundaries so consumers can invalidate cached state.
#[derive(Debug)]
pub enum ArcusWsEvent {
    Connected,
    Disconnected,
    Ready,
    Message { epoch: u64, value: Value },
    Error(String),
}

pub(crate) const SUBSCRIPTION_IDENTITY_FIELDS: [&str; 6] = [
    "channel",
    "id",
    "accountIndex",
    "market",
    "sigFigs",
    "roundStep",
];

pub(crate) fn validate_subscription(subscription: &Value) -> anyhow::Result<()> {
    anyhow::ensure!(
        subscription
            .get("channel")
            .and_then(Value::as_str)
            .is_some(),
        "Arcus subscription requires a channel"
    );
    Ok(())
}

pub(crate) fn subscription_identity(mut subscription: Value) -> Value {
    if let Some(object) = subscription.as_object_mut() {
        object.remove("type");
    }
    subscription
}

pub(crate) fn same_subscription(left: &Value, right: &Value) -> bool {
    SUBSCRIPTION_IDENTITY_FIELDS
        .iter()
        .all(|field| left.get(*field) == right.get(*field))
}
