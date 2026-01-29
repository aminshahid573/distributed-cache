# Distributed In-Memory Cache

A distributed, in-memory cache system written in Go. Designed for low-latency data access, horizontal scalability, and fault tolerance.
> [Research References](./docs/Research-refrence.md)
## Features

- **Low Latency**: Microsecond-level read operations
- **Horizontal Scaling**: Add nodes to increase capacity
- **Fault Tolerance**: Automatic failover with data replication
- **Eviction Policies**: LRU, LFU, and TTL-based expiration
- **Consistent Hashing**: Minimal data movement during scaling
- **Observability**: Prometheus metrics and structured logging

## Quick Start

### Build

```bash
make build
```

### Run

```bash
./bin/cache-node
```

### Run with Docker

```bash
make docker-build
make docker-run
```

## Configuration

Configuration via flags or environment variables:

| Flag | Env Var | Default | Description |
|------|---------|---------|-------------|
| `--node-id` | `NODE_ID` | (generated) | Unique node identifier |
| `--bind-addr` | `BIND_ADDR` | `0.0.0.0:7000` | Gossip bind address |
| `--grpc-port` | `GRPC_PORT` | `9000` | gRPC API port |
| `--http-port` | `HTTP_PORT` | `8080` | HTTP API port |
| `--max-memory` | `MAX_MEMORY` | `1073741824` | Max memory (bytes) |
| `--eviction-policy` | `EVICTION_POLICY` | `lru` | Eviction policy (lru, lfu) |
| `--log-level` | `LOG_LEVEL` | `info` | Log level |

## API

### HTTP Endpoints

```
GET    /v1/cache/{key}         Get value
PUT    /v1/cache/{key}         Set value
DELETE /v1/cache/{key}         Delete key
GET    /health                 Health check
GET    /ready                  Readiness check
GET    /metrics                Prometheus metrics
```

### gRPC

See `proto/cache/v1/cache.proto` for service definitions.

## Development

```bash
# Run tests
make test

# Run linter
make lint

# Generate protobuf
make proto

# Run with debug logging
make run-dev
```

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Node A    │◄───►│   Node B    │◄───►│   Node C    │
│  (Primary)  │     │  (Replica)  │     │  (Replica)  │
└─────────────┘     └─────────────┘     └─────────────┘
       ▲                   ▲                   ▲
       │                   │                   │
       └───────────────────┴───────────────────┘
                    Gossip Protocol
```

## License

MIT
