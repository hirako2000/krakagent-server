# KrakAgent Server

> WebSocket server for autonomous trading agent. Bridges frontend to `kraken` CLI.

## Stack

- Rust + Tokio (async runtime)
- tokio-tungstenite (WebSocket)
- serde + serde_json
- anyhow + thiserror

## Quick Start

```bash
cargo run
```

Requires [kraken-cli](https://github.com/krakenfx/kraken-cli) CLI binary in PATH.

## WebSocket API

### Client → Server

| Type | Payload | Response |
|------|---------|----------|
| `ping` | `{}` | `pong` |
| `get_ticker` | `{"pair":"BTC/USD"}` | `ticker` |
| `get_balance` | `{}` | `balance` |
| `get_status` | `{}` | `status` |

### Server → Client

```json
{ "type": "connected", "client_id": "...", "message": "..." }
{ "type": "pong", "timestamp": "..." }
{ "type": "ticker", "pair": "BTC/USD", "data": {...} }
{ "type": "balance", "data": {...} }
{ "type": "status", "data": {...} }
{ "type": "error", "message": "..." }
```

## Architecture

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

## CLI Dependencies

The server expects `kraken` CLI with these subcommands:

- `kraken ticker <pair> -o json`
- `kraken paper balance -o json`
- `kraken paper status -o json`

## Testing

```bash
cargo test
```

### With coverage

cargo tra