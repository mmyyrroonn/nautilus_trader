# nautilus-backpack

Native Rust [NautilusTrader](https://nautilustrader.io) integration adapter for
[Backpack Exchange](https://backpack.exchange) USDC perpetual futures.

## Scope

- **Market Data (`BackpackDataClient`)**: USDC perpetual discovery (including single-dot
  RWA symbols such as `NVDA.US_USDC_PERP`), REST depth/tickers/markPrices/trades/fundingRates,
  and public WebSocket streams (`bookTicker`, `depth` with REST snapshot + `U`/`u` sequence sync,
  `trade`, `markPrice`).
- **Execution (`BackpackExecutionClient`)**: Ed25519 canonical query signing, order submission,
  cancellation, cancel-all, cross-margin collateral/capital account state, open order / order
  history / fill history / position reconciliation, and connection-bound re-signed private
  WebSocket streams (`account.orderUpdate`, `account.positionUpdate`, `account.balanceUpdate`).
- **Python Facade**: `nautilus_trader.adapters.backpack` exposes `BACKPACK`, `BACKPACK_CLIENT_ID`,
  `BACKPACK_VENUE`, `BackpackEnvironment`, `BackpackDataClientConfig`, `BackpackDataClientFactory`,
  `BackpackExecutionClientConfig`, and `BackpackExecutionClientFactory`.

## Environment Variables

- `BACKPACK_MAINNET_API_KEY` (optional when derivable from secret; validated if supplied)
- `BACKPACK_MAINNET_API_SECRET` (base64-encoded 32-byte Ed25519 seed)
- Fallback aliases: `BACKPACK_API_KEY`, `BACKPACK_API_SECRET`
