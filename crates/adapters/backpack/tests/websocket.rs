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

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use futures_util::{SinkExt, StreamExt};
use nautilus_backpack::{
    common::{consts::BACKPACK_VENUE, credential::BackpackCredential},
    http::{models::BackpackMarket, parse::parse_perp_instrument},
    signing::BackpackReceiveWindow,
    websocket::{client::BackpackWebSocketClient, messages::BackpackWsMessage},
};
use nautilus_core::UnixNanos;
use nautilus_network::websocket::TransportBackend;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message as TgMessage};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_private_ws_signs_subscribe_and_decodes_events() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seen_subs = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen_clone = Arc::clone(&seen_subs);

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        while let Some(Ok(TgMessage::Text(text))) = ws.next().await {
            let v: Value = serde_json::from_str(&text).unwrap();
            assert!(
                v["id"].is_string(),
                "Backpack WS request id must be a string, got {:?}",
                v["id"]
            );
            let method = v["method"].as_str().unwrap();
            seen_clone.lock().unwrap().push(v.clone());

            if method == "SUBSCRIBE" {
                let params = v["params"].as_array().unwrap();
                if params
                    .iter()
                    .any(|p| p.as_str() == Some("account.invalidTopic"))
                {
                    let err_ack = json!({
                        "id": v["id"],
                        "error": {"code": 4005, "message": "Invalid stream"}
                    });
                    ws.send(TgMessage::Text(err_ack.to_string().into()))
                        .await
                        .unwrap();
                    continue;
                }

                let sig_arr = v["signature"].as_array().unwrap();
                assert_eq!(sig_arr.len(), 4);
                let vk_b64 = sig_arr[0].as_str().unwrap();
                let sig_b64 = sig_arr[1].as_str().unwrap();
                let ts_str = sig_arr[2].as_str().unwrap();
                let win_str = sig_arr[3].as_str().unwrap();

                let canonical =
                    format!("instruction=subscribe&timestamp={ts_str}&window={win_str}");
                let vk_bytes: [u8; 32] = STANDARD.decode(vk_b64).unwrap().try_into().unwrap();
                let sig_bytes: [u8; 64] = STANDARD.decode(sig_b64).unwrap().try_into().unwrap();
                let vk = VerifyingKey::from_bytes(&vk_bytes).unwrap();
                vk.verify(canonical.as_bytes(), &Signature::from_bytes(&sig_bytes))
                    .expect("private WS Ed25519 signature invalid");

                let ack = json!({"id": v["id"], "error": null});
                ws.send(TgMessage::Text(ack.to_string().into()))
                    .await
                    .unwrap();

                // Send an orderAccepted event for single-dot RWA symbol.
                let order_ev = json!({
                    "stream": "account.orderUpdate",
                    "data": {
                        "e": "orderAccepted",
                        "E": 1_790_915_525_118_154_u64,
                        "T": 1_790_915_525_118_046_u64,
                        "s": "NVDA.US_USDC_PERP",
                        "c": 42,
                        "S": "Bid",
                        "o": "LIMIT",
                        "f": "GTC",
                        "q": "0.10",
                        "p": "120.00",
                        "r": false,
                        "X": "New",
                        "i": "ord-rwa-1",
                        "z": "0",
                        "Z": "0"
                    }
                });
                ws.send(TgMessage::Text(order_ev.to_string().into()))
                    .await
                    .unwrap();
            } else if method == "UNSUBSCRIBE" {
                let sig_arr = v["signature"].as_array().unwrap();
                assert_eq!(
                    sig_arr.len(),
                    1,
                    "private UNSUBSCRIBE requires [verifyingKey]"
                );
                let ack = json!({"id": v["id"], "error": null});
                ws.send(TgMessage::Text(ack.to_string().into()))
                    .await
                    .unwrap();
            }
        }
    });

    let seed = STANDARD.encode([22_u8; 32]);
    let cred = BackpackCredential::new(None, &seed).unwrap();
    let expected_vk = cred.verifying_key().to_string();
    let mut client = BackpackWebSocketClient::new(
        format!("ws://{addr}"),
        Some(cred),
        BackpackReceiveWindow::default(),
        TransportBackend::Tungstenite,
        10,
        None,
    );

    let rwa_json = r#"{"baseSymbol":"NVDA.US","filters":{"price":{"maxPrice":"5000","minPrice":"0.01","tickSize":"0.01"},"quantity":{"maxQuantity":null,"minQuantity":"0.01","stepSize":"0.01"}},"fundingInterval":3600000,"marketType":"PERP","orderBookState":"Open","quoteSymbol":"USDC","symbol":"NVDA.US_USDC_PERP","visible":true}"#;
    let m: BackpackMarket = serde_json::from_str(rwa_json).unwrap();
    let inst = parse_perp_instrument(&m, *BACKPACK_VENUE, UnixNanos::from(1)).unwrap();
    client.cache_instrument(inst, Some(3_600_000));

    client.connect(CancellationToken::new()).await.unwrap();
    let mut rx = client.take_receiver().unwrap();
    client
        .subscribe(vec!["account.orderUpdate".to_string()])
        .await
        .unwrap();

    let msg = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    match msg {
        BackpackWsMessage::OrderUpdate(ord) => {
            assert_eq!(ord.e, "orderAccepted");
            assert_eq!(ord.s, "NVDA.US_USDC_PERP");
            assert_eq!(ord.i, "ord-rwa-1");
            assert_eq!(ord.c, Some(42));
        }
        other => panic!("expected OrderUpdate, got {other:?}"),
    }

    // Rejected subscription must surface an error rather than silently succeeding.
    assert!(
        client
            .subscribe(vec!["account.invalidTopic".to_string()])
            .await
            .is_err()
    );

    // Private unsubscribe must send [verifyingKey] and await ACK.
    client
        .unsubscribe(vec!["account.orderUpdate".to_string()])
        .await
        .unwrap();

    {
        let seen = seen_subs.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2]["signature"][0].as_str(), Some(expected_vk.as_str()));
    }
    client.disconnect().await;
}
