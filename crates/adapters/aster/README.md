# nautilus-aster

Native Rust [Aster DEX](https://www.asterdex.com) USD-M perpetuals adapter for [NautilusTrader](https://nautilustrader.io).

## Features

- Self-contained market-data client (`AsterDataClient`) built on `nautilus-network` (`HttpClient` + `WebSocketClient` with `sockudo-ws`):
  - Public REST (`/fapi/v1/exchangeInfo`, `/fapi/v1/depth`, `/fapi/v1/premiumIndex`, `/fapi/v1/fundingRate`, `/fapi/v1/aggTrades`, `/fapi/v1/klines`).
  - Public WebSocket (`<symbol>@bookTicker`, `<symbol>@aggTrade`, `<symbol>@depth@100ms` with REST snapshot `lastUpdateId`/`U`/`u`/`pu` sync, `<symbol>@markPrice@1s`, `<symbol>@kline_<interval>`).
  - Enforces Aster domain rules: rejects `subscribe_book_depth` (Aster has no `depth10` subscription) and defaults `InstrumentProviderConfig.load_all` to `false` with `update_instruments_interval_mins = 0` to protect aggressively rate-limited `exchangeInfo`.
- Native execution client (`AsterExecutionClient`) for Aster Futures V3:
  - EIP-712 typed-data signing (`AsterSignTransaction` domain, chain ID `1666` mainnet / `714` testnet) via `alloy`.
  - Signed V3 REST (`/fapi/v3/order`, `/fapi/v3/allOpenOrders`, `/fapi/v3/openOrders`, `/fapi/v3/allOrders`, `/fapi/v3/userTrades`, `/fapi/v3/balance`, `/fapi/v3/account`, `/fapi/v3/positionRisk`, `/fapi/v3/leverage`, `/fapi/v3/listenKey`, `/fapi/v3/commissionRate`, `/fapi/v3/positionSide/dual`).
  - Private User Data Stream (`wss://<base>/<listenKey>`, 30-minute keepalive, automatic reconnect on `listenKeyExpired` or drop, `ORDER_TRADE_UPDATE` & `ACCOUNT_UPDATE`).
