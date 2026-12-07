# Rust-owned live runtime

The `run.py live` path launches this Rust runtime. Rust owns both market WebSocket feeds, in-memory
order books, calibration and feature calculation, the order and position state machines, CLOB REST
and User WebSocket traffic, reconciliation, exits, settlement accounting, and the live SQLite ledger.
Python remains as one persistent JSONL strategy worker: Rust sends it feature snapshots and receives
`BUY`/`NO_TRADE` plus direction. It has no feed, order, position, or fill-ledger responsibilities,
and its process environment is cleared of CLOB and exchange credentials.

## Feed and decision flow

1. Rust discovers the active BTC five-minute Polymarket and Binance Predict markets and checks their
   start-time alignment.
2. Rust maintains the two venue books from WebSocket snapshots and updates. A Polymarket update uses
   the latest fresh Binance book already held in memory; stale snapshots are rejected.
3. Rust computes spread, rolling RV10, OU calibration, and closed-market history from SQLite.
4. Rust sends feature snapshots to the persistent strategy worker. Only one request is in flight;
   if updates arrive faster than it responds, Rust keeps the newest snapshot instead of blocking
   feed, User WebSocket, reconciliation, or exit handling.
5. A current `BUY` decision is rechecked against the current market and book before Rust prepares,
   persists, and submits the GTC order.

## Order ownership and recovery

- Rust signs orders through `polymarket_client_sdk_v2`; short-lived signed orders are prepared from
  fresh books. BUY uses the configured best-ask tick offset and GTC; SELL uses FAK at the supported
  floor price.
- The intent and position are persisted before the POST boundary. A restart that finds `POSTING`
  without an order ID searches open orders and account trades using the saved market, token, side,
  size, price, and time. It attaches an order only when the match is unique.
- User WebSocket order/trade events are persisted and trade fills are deduplicated by trade ID.
  A persisted User WebSocket trade updates the position directly; REST order/trade queries run
  afterward as reconciliation and recovery, not as a prerequisite for recognizing the fill.
- The GTC remainder timer starts from the exchange acknowledgement. Cancellation is followed by
  reconciliation; an unknown POST/cancel outcome is never recorded as a confirmed zero fill.
- The independent max-hold clock and Polymarket updates can trigger exits. FAK no-fill retries are
  paced; unresolved orders remain attached to their position while reconciliation continues.
- Runtime positions are stored in `rust_live_positions` and projected to the existing
  `shadow_trades`/`shadow_events` reporting schema. Historical calibration tables are copied from
  `PAIR_DB_PATH` without deleting their source. Discord summaries include realized PnL and collateral
  at `PAIR_DISCORD_PNL_INTERVAL_SECONDS` (default 1800 seconds).

The runtime does not add a global trading lock. Existing per-market ownership rules still prevent a
second entry while that market has a live or unresolved position; same-market retry requires a
confirmed zero-fill result and no remaining exposure.

## Build

From the project root:

```powershell
cargo build --release --manifest-path rust_order_gateway/Cargo.toml
```

The default binary is `rust_order_gateway/target/release/pair_order_gateway.exe` on Windows and
`rust_order_gateway/target/release/pair_order_gateway` on Linux. Set
`PAIR_RUST_ORDER_GATEWAY_BIN` to override it.

## Runtime configuration

Set `PAIR_LIVE_ORDER_ENGINE=rust`, `PAIR_POLYMARKET_WALLET_TYPE` to `EOA`, `POLY_PROXY`,
`GNOSIS_SAFE`, or `DEPOSIT_WALLET`, and `POLYMARKET_WALLET_ADDRESS` for non-EOA accounts. The
launcher may resolve `POLYMARKET_PRIVATE_KEY` through the existing credstore bootstrap; Rust uses
the signer directly and does not need relayer API credentials. `BINANCE_API_KEY` and
`BINANCE_API_SECRET` are used by Rust to subscribe to Binance Predict market data.

The runtime uses the existing `PAIR_LIVE_DB_PATH`, calibration windows, entry/exit thresholds,
minimum shares, GTC lifetime, max-hold, and Discord settings. The Python app is only the launcher for
live mode; the separate strategy worker is started by Rust on demand and stays alive for the runtime.

## Reference implementations

The feed and execution design draws on the supplied [official Polymarket Rust CLOB client](https://github.com/Polymarket/rs-clob-client-v2),
[`poly-bot`](https://github.com/pontiggia/poly-bot) for Tokio/WebSocket event handling, and
[`polymarket-market-maker-bot`](https://github.com/qvallee/polymarket-market-maker-bot) for durable
order intent and ownership reconciliation.
