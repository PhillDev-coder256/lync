[![Go Report Card](https://goreportcard.com/badge/github.com/PhillDev-coder256/lync)](https://goreportcard.com/report/github.com/PhillDev-coder256/lync)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Go Reference](https://pkg.go.dev/badge/github.com/PhillDev-coder256/lync.svg)](https://pkg.go.dev/github.com/PhillDev-coder256/lync)

# Lynx: High-Performance Postgres-to-Websocket Sync Engine

Lynx is a low-latency Change Data Capture (CDC) engine written in Go. It streams database changes directly from the PostgreSQL Write-Ahead Log (WAL) to frontend clients via WebSockets in sub-millisecond time.

## Why Lynx?
Most "real-time" apps use triggers or polling, which are slow and tax the database. Lynx hooks into the **Binary Replication Protocol**, meaning it:
- **Zero Overhead:** Does not slow down your primary database queries.
- **Atomic:** Captures every single change, even if it happens inside a complex transaction.
- **Type-Safe:** Automatically maps Postgres binary types to JSON.

## Architecture
1. **Postgres WAL:** The source of truth.
2. **Logical Replication:** Lynx acts as a replication slot.
3. **Go Hub:** A high-concurrency pub/sub engine using Goroutines and Channels.
4. **WebSocket Multiplexing:** Clients subscribe only to the tables they care about.

## Getting Started
1. Set `wal_level = logical` in your `postgresql.conf`.
2. Run `docker-compose up`.
3. `go run main.go`.

## Benchmarks
- **Latency:** < 10ms from DB Write to Browser.
- **Concurrency:** Tested with 10,000+ simultaneous WebSocket connections.