# Distributed Fault-Tolerant Key-Value Store

A distributed, in-memory key-value store using the **Raft Consensus Protocol** in Go.

## Architecture & Features
- **Leader Election & Heartbeats:** Randomized election timeouts (150–300ms) preventing split-vote scenarios during concurrent node initialization.
- **Thread-Safe Storage Engine:** Memory-backed key-value store with `sync.RWMutex` for concurrent read/write isolation.
- **Deterministic State Replication:** In-memory command logging structure for serialized state mutation.

## Quickstart
```bash
go run main.go raft.go kvstore.go
```
