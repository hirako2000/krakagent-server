# KrakAgent Server

> WebSocket server for autonomous trading agent. Bridges frontend to `kraken` CLI.

This is the server side backing [krakagent-ui](https://github.com/hirako2000/krakagent-ui)

## Stack

- Rust + Tokio (async runtime)
- cron and krono
- sqlx (with SqlLite)

## Prerequisites 

- rust
- kraken-cli

Tested with 1.95.0. Requires [kraken-cli](https://github.com/krakenfx/kraken-cli) CLI binary in PATH.

## Quick Start

```sh
cp .env.example .env 
# then edit .env to set some LLM keys for AI generated strategies
```

```sh
cargo run # or RUST_LOG=debug cargo run
```

## WebSocket API

### Client → Server

E.g of actions: 

| Type | Payload | Response |
|------|---------|----------|
| `ping` | `{}` | `pong` |
| `get_ticker` | `{"pair":"BTC/USD"}` | `ticker` |
| `get_balance` | `{}` | `balance` |
| `get_status` | `{}` | `status` |

etc..

### Server → Client

```json
{ "type": "connected", "client_id": "...", "message": "..." }
{ "type": "pong", "timestamp": "..." }
{ "type": "ticker", "pair": "BTC/USD", "data": {...} }
{ "type": "balance", "data": {...} }
{ "type": "status", "data": {...} }
{ "type": "error", "message": "..." }
```

etc...

## Architecture

Just a summary

```
┌─────────────────────────────────────────┐
│  WebSocketServer                        │
│  ├─ Accept connections                  │
│  ├─ Per-client spawn                    │
│  └─ Message routing → handlers          │
└─────────────────────────────────────────┘
                    │
┌─────────────────────────────────────────┐
│  AppState                               │
│  ├─ Client registr                      │
│  ├─ broadcast()                         │
│  └─ send_to_client()                    │
└─────────────────────────────────────────┘
                    │
┌─────────────────────────────────────────┐
│  CLI Bridge (tokio::process)            │
│  └─ `kraken ticker / balance / ...`   │
└─────────────────────────────────────────┘
```

## Tests

```bash
cargo test
```

## Authentication?

To ease demonstration, there is no autentication mechanism.

## Paper only?

Yes. Given this is experimental, no trade are executed using real balances. Paper trading only.

## Futures?

The focus was to get spot trades working. It could expand to future trading.
