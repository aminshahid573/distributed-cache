# Agent Instructions

## 1. Operational Commands

### Build
- **Build All**: `make build-all` (creates `bin/cache-node` and `bin/cache-cli`)
- **Build Node**: `make build` (creates `bin/cache-node`)
- **Clean**: `make clean` (removes `bin/` and coverage files)

### Test
- **Run All Tests**: `make test` (runs with `-race -cover`)
- **Run Specific Test**: `go test -v ./internal/package_name -run TestName`
  - Example: `go test -v ./internal/cache -run TestStore_GetSet`
- **Test Coverage**: `make test-coverage` (generates `coverage.html`)
- **Benchmarks**: `make bench`

### Lint & Format
- **Lint**: `make lint` (uses `golangci-lint`)
- **Format**: `make fmt` (uses `gofmt` and `goimports`)
- **Vet**: `make vet`

### Run
- **Run Node**: `make run`
- **Run Dev Mode**: `make run-dev` (enables debug logging)

## 2. Code Style & Conventions

### General
- **Formatting**: Strictly follow `gofmt` standards. Run `make fmt` before committing.
- **Imports**: Group standard library imports first, then 3rd party/project imports. Use `goimports`.

### Naming
- **Packages**: Short, lowercase, singular (e.g., `cache`, `config`).
- **Interfaces**: End in `-er` (e.g., `Evictor`) or be descriptive (`Store`).
- **Errors**: Prefix with `Err` (e.g., `ErrKeyNotFound`).
- **Receivers**: Use short, consistent abbreviations (e.g., `s *Store`, `n *Node`).

### Error Handling
- **Typed Errors**: Define sentinel errors for known states (e.g., `var ErrKeyNotFound = errors.New(...)`).
- **Wrapping**: Use `fmt.Errorf("...: %w", err)` to wrap errors with context.
- **Return Values**: Use `(value, ok)` for simple lookups (no error allocation). Use `(value, error)` for operations that can fail.

### Concurrency
- **Safety**: All public methods on `Store` and `Node` must be thread-safe.
- **Locking**: Use `sync.RWMutex` for read-heavy structures (like cache shards). Minimize critical sections.
- **Context**: Pass `context.Context` as the first argument to potentially long-running or cancellable methods.
- **Atomics**: Use `sync/atomic` for high-frequency counters (metrics).

### Project Structure
- `cmd/`: Main applications (`node`, `cli`).
- `internal/`: Private application code (cache engine, cluster logic).
- `pkg/`: Public libraries importable by other projects (client SDK).
- `proto/`: Protocol Buffer definitions.

### Testing
- **Unit Tests**: Place in the same package with `_test.go` suffix.
- **Table-Driven**: Use table-driven tests for covering multiple scenarios.
- **Assertions**: Standard library `testing` is primary, but `testify` is allowed for assertions if imported.
- **Race Detection**: Always run tests with `-race`.

---

Distributed In-Memory Cache - Production Implementation Plan
Executive Summary
This plan outlines a phased approach to building a production-grade distributed in-memory cache in Go. The implementation is broken into 6 phases over approximately 8-10 weeks, with clear milestones, dependencies, and acceptance criteria.
---
Phase 0: Foundation & Project Setup (Week 1)
0.1 Repository Structure
distributed-cache/
├── cmd/
│   ├── node/           # Cache node entry point
│   └── cli/            # Admin CLI tool
├── internal/
│   ├── cache/          # Core cache store
│   ├── eviction/       # LRU/LFU/TTL policies
│   ├── cluster/        # Membership & gossip
│   ├── replication/    # Replica sync
│   ├── hash/           # Consistent hashing
│   ├── api/            # gRPC & HTTP handlers
│   ├── config/         # Configuration management
│   ├── metrics/        # Prometheus metrics
│   └── transport/      # Network layer abstraction
├── pkg/
│   └── client/         # Go client SDK
├── proto/              # Protobuf definitions
├── deploy/
│   ├── docker/
│   └── kubernetes/
├── scripts/            # Build, test, deploy scripts
├── test/
│   ├── integration/
│   ├── chaos/          # Failure injection tests
│   └── benchmark/
├── docs/
├── go.mod
├── go.sum
├── Makefile
└── README.md
0.2 Technology Decisions
| Component | Choice | Rationale |
|-----------|--------|-----------|
| HTTP API | net/http (stdlib) | Standard library, no dependencies |
| RPC Framework | gRPC | Required for binary protocol, streaming, codegen - no stdlib alternative |
| Serialization | Protocol Buffers | Required for gRPC, typed, versioned |
| Routing | http.ServeMux (Go 1.22+) | New pattern matching in stdlib |
| JSON | encoding/json (stdlib) | Standard library |
| Logging | log/slog (stdlib, Go 1.21+) | Structured logging in stdlib |
| Config | Environment + flags (stdlib) | flag + os.Getenv, YAML parser only if needed |
| Metrics | Prometheus client | Industry standard, no stdlib alternative |
| Testing | testing (stdlib) + testify | Assertions help, minimal dependency |
| Hashing | xxhash (external) | Performance critical, stdlib hash is slower |
| Memberlist | Optional hashicorp/memberlist | Can implement SWIM ourselves first |
External Dependencies (Minimal)
Required:
- google.golang.org/grpc - gRPC framework
- google.golang.org/protobuf - Protocol buffers
- github.com/prometheus/client_golang - Metrics exposition
- github.com/cespare/xxhash/v2 - Fast hashing for consistent hash ring
Testing only:
- github.com/stretchr/testify - Assertions and mocking
Optional (can implement ourselves):
- github.com/hashicorp/memberlist - SWIM protocol (we'll implement our own first)
Git Commit Strategy
Commits will happen at natural development milestones:
| Milestone | Example Commit Message |
|-----------|----------------------|
| Project initialization | set up project structure and go module |
| Core feature complete | add LRU eviction with memory tracking |
| Tests passing | add unit tests for consistent hash ring |
| Bug fix | fix race condition in cache shard locking |
| Refactor | clean up replication queue to use channels |
| Integration milestone | wire up gRPC handlers with cache store |
| Config/infra | add dockerfile and basic kubernetes manifests |
No conventional commit prefixes (feat:, fix:, etc.) - just plain English descriptions of what was done.
0.3 Deliverables
- [ ] Initialized Go module with dependency management
- [ ] Makefile with targets: build, test, lint, proto, docker
- [ ] Pre-commit hooks (golangci-lint, gofmt)
- [ ] CI pipeline skeleton (GitHub Actions)
- [ ] Base configuration schema
- [ ] Proto file structure with versioning strategy
0.4 Acceptance Criteria
- make build produces working binary
- make test runs with 0 tests (scaffold only)
- make lint passes with no errors
- CI pipeline runs on push
---
Phase 1: Single-Node Cache Engine (Week 2-3)
1.1 Core Cache Store (internal/cache/)
Data Structures
┌─────────────────────────────────────────────────────┐
│                    CacheStore                        │
├─────────────────────────────────────────────────────┤
│  shards []*Shard  (N shards for lock contention)    │
│  config  StoreConfig                                 │
│  metrics *Metrics                                    │
│  evictor Evictor                                     │
└─────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────┐
│                      Shard                           │
├─────────────────────────────────────────────────────┤
│  mu       sync.RWMutex                              │
│  items    map[string]*Entry                         │
│  size     int64  (current memory usage)             │
│  eviction EvictionPolicy                            │
└─────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────┐
│                      Entry                           │
├─────────────────────────────────────────────────────┤
│  Key        string                                   │
│  Value      []byte                                   │
│  Size       int64                                    │
│  TTL        time.Duration                           │
│  ExpiresAt  time.Time                               │
│  CreatedAt  time.Time                               │
│  AccessedAt time.Time                               │
│  AccessCount uint64                                  │
│  Version    uint64                                   │
└─────────────────────────────────────────────────────┘
Key Design Decisions
| Decision | Choice | Trade-off |
|----------|--------|-----------|
| Sharding | 256 shards (configurable) | More shards = less contention, more memory overhead |
| Locking | RWMutex per shard | Reads don't block reads |
| Key hashing | xxhash64 | Fast, good distribution |
| Value storage | []byte | Client handles serialization |
| Memory tracking | Per-entry size estimation | Accuracy vs overhead |
Interface Definition
type Store interface {
    Get(ctx context.Context, key string) ([]byte, error)
    Set(ctx context.Context, key string, value []byte, opts ...SetOption) error
    Delete(ctx context.Context, key string) error
    Exists(ctx context.Context, key string) (bool, error)
    
    // Batch operations
    MGet(ctx context.Context, keys []string) (map[string][]byte, error)
    MSet(ctx context.Context, items map[string][]byte, opts ...SetOption) error
    
    // Metadata
    Stats() StoreStats
    Keys(pattern string, limit int) []string
    
    // Lifecycle
    Close() error
}
1.2 Eviction Policies (internal/eviction/)
LRU Implementation
┌─────────────────────────────────────────────────────┐
│                   LRU Eviction                       │
├─────────────────────────────────────────────────────┤
│  Doubly-linked list for O(1) move-to-front          │
│  Map for O(1) lookup                                 │
│  Evict from tail when memory exceeded               │
└─────────────────────────────────────────────────────┘
Operations:
  Access(key) → Move to head: O(1)
  Evict()     → Remove tail:  O(1)
  Add(key)    → Add to head:  O(1)
LFU Implementation
┌─────────────────────────────────────────────────────┐
│                   LFU Eviction                       │
├─────────────────────────────────────────────────────┤
│  Frequency buckets (linked lists)                    │
│  Min-frequency pointer for O(1) eviction            │
│  Per-key frequency counter                          │
└─────────────────────────────────────────────────────┘
Operations:
  Access(key) → Increment freq, move bucket: O(1)
  Evict()     → Remove from min-freq bucket: O(1)
  Add(key)    → Add to freq-1 bucket:        O(1)
Eviction Interface
type Evictor interface {
    OnAccess(key string)
    OnAdd(key string, size int64)
    OnDelete(key string)
    Evict() (key string, ok bool)
    Len() int
}
1.3 TTL & Expiration
Strategy: Hybrid Lazy + Active
┌─────────────────────────────────────────────────────┐
│              Expiration Strategy                     │
├─────────────────────────────────────────────────────┤
│  LAZY:   Check TTL on Get(), return miss if expired │
│  ACTIVE: Background goroutine scans periodically    │
│          - Scan 20 random keys per shard per tick   │
│          - If >25% expired, scan more aggressively  │
│          - Probabilistic to avoid thundering herd   │
└─────────────────────────────────────────────────────┘
Configuration
type TTLConfig struct {
    DefaultTTL      time.Duration  // 0 = no expiration
    MaxTTL          time.Duration  // Upper bound
    CleanupInterval time.Duration  // Default: 1s
    CleanupBatch    int            // Keys per scan: 20
}
1.4 Memory Management
Memory Estimation
func EstimateEntrySize(key string, value []byte) int64 {
    // Key: string header (16 bytes) + len(key)
    // Value: slice header (24 bytes) + len(value)
    // Entry struct overhead: ~120 bytes
    // Map bucket overhead: ~8 bytes per entry
    const overhead = 168
    return int64(len(key) + len(value) + overhead)
}
Memory Pressure Handling
Memory Thresholds:
├── 0-70%:   Normal operation
├── 70-85%:  Proactive eviction enabled
├── 85-95%:  Aggressive eviction, reject new large values
└── 95%+:    Emergency eviction, reject all writes
1.5 Deliverables
- [ ] CacheStore with sharding
- [ ] LRU eviction policy
- [ ] LFU eviction policy
- [ ] TTL expiration (lazy + active)
- [ ] Memory tracking and limits
- [ ] Comprehensive unit tests (>90% coverage)
- [ ] Benchmarks for Get/Set operations
1.6 Acceptance Criteria
- Single-node cache passes all unit tests
- Get latency < 1μs for 1KB values (benchmarked)
- Set latency < 2μs for 1KB values (benchmarked)
- Memory usage within 5% of configured limit
- Eviction correctly frees memory under pressure
- TTL expiration works within 2x cleanup interval
---
Phase 2: Consistent Hashing & Partitioning (Week 3-4)
2.1 Consistent Hash Ring (internal/hash/)
Design
┌─────────────────────────────────────────────────────┐
│                  Hash Ring                           │
├─────────────────────────────────────────────────────┤
│  Virtual nodes: 150 per physical node (tunable)     │
│  Hash function: xxhash64                            │
│  Ring: sorted slice of uint64 + binary search       │
│  Replication: Walk ring clockwise for N replicas    │
└─────────────────────────────────────────────────────┘
        Node A (vnodes: 0, 4, 8)
              │
    ┌─────────┼─────────┐
    ▼         ▼         ▼
────●─────────●─────────●─────────●─────────●────
    0         4         8        12        16
              ▲                   ▲
              │                   │
        Node B (vnodes: 5, 12)
Interface
type Ring interface {
    // GetNodes returns primary + replica nodes for key
    GetNodes(key string, replicationFactor int) []NodeID
    
    // Membership
    AddNode(node NodeID, weight int) 
    RemoveNode(node NodeID)
    
    // Rebalancing info
    GetMovements(oldRing Ring) []Movement
}
type Movement struct {
    Key       string
    FromNode  NodeID
    ToNode    NodeID
}
2.2 Key Distribution Analysis
Testing Strategy
- Verify uniform distribution across nodes (chi-squared test)
- Measure key movement when adding/removing nodes
- Target: <1/N keys moved when adding Nth node
2.3 Deliverables
- [ ] Consistent hash ring implementation
- [ ] Virtual node support
- [ ] Replica node selection
- [ ] Distribution uniformity tests
- [ ] Movement calculation for rebalancing
2.4 Acceptance Criteria
- Key distribution variance < 10% across nodes
- Adding 1 node to N-node cluster moves < 1/N + 5% keys
- Ring lookup < 500ns (benchmarked)
- Thread-safe ring modifications
---
Phase 3: Cluster Formation & Membership (Week 4-5)
3.1 Cluster Architecture
┌─────────────────────────────────────────────────────────────────┐
│                        CLUSTER                                   │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│   ┌─────────┐      ┌─────────┐      ┌─────────┐                │
│   │ Node A  │◄────►│ Node B  │◄────►│ Node C  │                │
│   │ Primary │      │ Primary │      │ Primary │                │
│   │ Replica │      │ Replica │      │ Replica │                │
│   └─────────┘      └─────────┘      └─────────┘                │
│        ▲                ▲                ▲                      │
│        │                │                │                      │
│        ▼                ▼                ▼                      │
│   ┌─────────────────────────────────────────────────┐          │
│   │              Gossip Protocol                     │          │
│   │  (Membership, Failure Detection, Metadata)      │          │
│   └─────────────────────────────────────────────────┘          │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
3.2 Membership Protocol (internal/cluster/)
Option A: SWIM-based Gossip (Recommended)
┌─────────────────────────────────────────────────────┐
│                 SWIM Protocol                        │
├─────────────────────────────────────────────────────┤
│  Probe: Periodic random node selection              │
│  Ping:  Direct probe to target                      │
│  Ping-Req: Indirect probe via k random members      │
│  Suspect: Mark unresponsive nodes                   │
│  Confirm: Remove after suspicion timeout            │
│  Dissemination: Piggyback on protocol messages      │
└─────────────────────────────────────────────────────┘
Timeline:
  T+0:    Ping Node B
  T+RTT:  No response → Ping-Req via Node C, D
  T+2RTT: No response → Mark B as Suspect
  T+5s:   Still suspect → Mark B as Dead
Option B: Use hashicorp/memberlist
- Pros: Battle-tested, SWIM implementation
- Cons: External dependency, less learning value
Recommendation: Implement simplified SWIM for learning, with option to swap in memberlist for production.
3.3 Node State Machine
                    ┌──────────┐
                    │ JOINING  │
                    └────┬─────┘
                         │ received member list
                         ▼
         ┌───────────────────────────────┐
         │            ALIVE              │
         │  (healthy, serving requests)  │
         └───────────────┬───────────────┘
                         │ missed heartbeats
                         ▼
         ┌───────────────────────────────┐
         │           SUSPECT             │
         │  (may be failing, still try)  │
         └───────────────┬───────────────┘
                    │         │
         recovered  │         │ suspicion timeout
                    ▼         ▼
         ┌─────────┐    ┌──────────┐
         │  ALIVE  │    │   DEAD   │
         └─────────┘    └────┬─────┘
                             │ removed from ring
                             ▼
                        ┌─────────┐
                        │   LEFT  │
                        └─────────┘
3.4 Cluster Configuration
type ClusterConfig struct {
    NodeID          string
    BindAddr        string        // Gossip bind address
    AdvertiseAddr   string        // External address
    Seeds           []string      // Initial nodes to contact
    
    // Failure detection
    ProbeInterval   time.Duration // Default: 1s
    ProbeTimeout    time.Duration // Default: 500ms
    SuspicionMult   int           // Default: 4 (suspicion = mult * log(N) * interval)
    
    // Anti-entropy
    PushPullInterval time.Duration // Default: 30s
}
3.5 Deliverables
- [ ] Node state machine
- [ ] SWIM-style failure detection
- [ ] Gossip dissemination
- [ ] Cluster join/leave protocol
- [ ] Member list synchronization
- [ ] Integration tests with multiple nodes
3.6 Acceptance Criteria
- Node failure detected within 5 seconds
- False positive rate < 1% under normal conditions
- Cluster converges within 10 seconds for 10 nodes
- Graceful shutdown propagates within 2 seconds
- Partition healing correctly reconciles state
---
Phase 4: Replication & Consistency (Week 5-6)
4.1 Replication Model
┌─────────────────────────────────────────────────────────────────┐
│                    REPLICATION FLOW                              │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│   Client                                                         │
│     │                                                            │
│     │ SET key=value                                              │
│     ▼                                                            │
│   ┌─────────────┐                                                │
│   │   Primary   │────────────────────┐                          │
│   │   Node A    │                    │                          │
│   └──────┬──────┘                    │                          │
│          │                           │                          │
│          │ 1. Write locally          │ 2. Async replicate       │
│          ▼                           ▼                          │
│   ┌─────────────┐             ┌─────────────┐                   │
│   │   Local     │             │  Replica    │                   │
│   │   Store     │             │  Node B     │                   │
│   └─────────────┘             └─────────────┘                   │
│          │                           │                          │
│          │ 3. ACK to client          │ 4. Async ACK             │
│          ▼                           ▼                          │
│   ┌─────────────────────────────────────────────┐              │
│   │              Replication Log                 │              │
│   │  (for consistency during failover)          │              │
│   └─────────────────────────────────────────────┘              │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
4.2 Write Path
// Write handling
func (n *Node) HandleSet(ctx context.Context, key string, value []byte) error {
    nodes := n.ring.GetNodes(key, n.replicationFactor)
    primary := nodes[0]
    
    if primary != n.id {
        // Forward to primary
        return n.forwardToPrimary(ctx, primary, key, value)
    }
    
    // We are primary
    version := n.nextVersion()
    
    // 1. Write locally
    if err := n.store.Set(ctx, key, value, WithVersion(version)); err != nil {
        return err
    }
    
    // 2. Async replicate to replicas
    for _, replica := range nodes[1:] {
        n.replicator.Queue(ReplicationEvent{
            Type:    EventSet,
            Key:     key,
            Value:   value,
            Version: version,
            Target:  replica,
        })
    }
    
    // 3. Return success (async replication)
    return nil
}
4.3 Read Path
Read Strategies:
1. READ_LOCAL (default, fastest)
   └── Read from any node that has the key
   └── May return stale data
2. READ_PRIMARY  
   └── Forward to primary node
   └── Consistent but slower
3. READ_QUORUM (not implemented in v1)
   └── Read from majority
   └── Strong consistency
4.4 Conflict Resolution
┌─────────────────────────────────────────────────────┐
│              Last-Writer-Wins (LWW)                 │
├─────────────────────────────────────────────────────┤
│  Each write has a version (lamport timestamp)       │
│  On conflict: highest version wins                  │
│  Ties: node ID as tiebreaker                       │
└─────────────────────────────────────────────────────┘
Version Format:
  [64-bit lamport clock][32-bit node hash]
4.5 Replication Lag Tracking
type ReplicationLag struct {
    Replica        NodeID
    PendingEvents  int64
    OldestPending  time.Duration
    LastAckTime    time.Time
}
// Metrics exposed:
// - cache_replication_queue_size
// - cache_replication_lag_seconds
// - cache_replication_errors_total
4.6 Failover Handling
Primary Failure Scenario:
T+0:    Primary Node A fails
T+3s:   Failure detected via gossip
T+3s:   Ring updated, Replica B becomes new primary
T+3s:   Client requests routed to Node B
T+3s:   Node B serves reads from local replica data
T+10s:  Node A recovers
T+10s:  Node A syncs from Node B (new primary)
T+15s:  Node A rejoins as replica
4.7 Deliverables
- [ ] Async replication queue
- [ ] Write forwarding to primary
- [ ] Version vectors (LWW)
- [ ] Replication lag metrics
- [ ] Failover and recovery
- [ ] Anti-entropy repair
4.8 Acceptance Criteria
- Replication lag < 100ms under normal load
- Failover completes within gossip detection time
- No data loss for acknowledged writes (primary has it)
- Replica can serve reads immediately after promotion
- Recovered nodes resync correctly
---
Phase 5: API Layer & Client SDK (Week 6-7)
5.1 gRPC API (proto/cache/v1/cache.proto)
syntax = "proto3";
package cache.v1;
service CacheService {
  // Basic operations
  rpc Get(GetRequest) returns (GetResponse);
  rpc Set(SetRequest) returns (SetResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
  
  // Batch operations
  rpc MultiGet(MultiGetRequest) returns (MultiGetResponse);
  rpc MultiSet(MultiSetRequest) returns (MultiSetResponse);
  
  // Cluster info
  rpc GetClusterInfo(GetClusterInfoRequest) returns (GetClusterInfoResponse);
  
  // Streaming for bulk operations
  rpc StreamGet(stream GetRequest) returns (stream GetResponse);
}
message GetRequest {
  string key = 1;
  ReadConsistency consistency = 2;
}
message GetResponse {
  bytes value = 1;
  bool found = 2;
  uint64 version = 3;
  int64 ttl_remaining_ms = 4;
}
message SetRequest {
  string key = 1;
  bytes value = 2;
  int64 ttl_ms = 3;          // 0 = no expiration
  uint64 expected_version = 4; // 0 = no CAS, >0 = CAS
}
message SetResponse {
  bool success = 1;
  uint64 version = 2;
  CASResult cas_result = 3;
}
enum ReadConsistency {
  READ_LOCAL = 0;
  READ_PRIMARY = 1;
}
enum CASResult {
  CAS_NOT_APPLIED = 0;
  CAS_SUCCESS = 1;
  CAS_VERSION_MISMATCH = 2;
  CAS_KEY_NOT_FOUND = 3;
}
5.2 HTTP API (RESTful)
Endpoints:
GET    /v1/cache/{key}              → Get value
PUT    /v1/cache/{key}              → Set value
DELETE /v1/cache/{key}              → Delete key
POST   /v1/cache/_mget              → Batch get
POST   /v1/cache/_mset              → Batch set
GET    /v1/cluster/info             → Cluster status
GET    /v1/cluster/nodes            → Node list
GET    /health                      → Health check
GET    /ready                       → Readiness check
GET    /metrics                     → Prometheus metrics
Headers:
  X-Cache-TTL:          TTL in seconds
  X-Cache-Version:      For CAS operations
  X-Cache-Consistency:  local|primary
5.3 Client SDK (pkg/client/)
// Client interface
type Client interface {
    Get(ctx context.Context, key string) ([]byte, error)
    Set(ctx context.Context, key string, value []byte, opts ...Option) error
    Delete(ctx context.Context, key string) error
    
    MGet(ctx context.Context, keys []string) (map[string][]byte, error)
    MSet(ctx context.Context, items map[string][]byte, opts ...Option) error
    
    Close() error
}
// Features:
// - Connection pooling
// - Automatic retry with backoff
// - Circuit breaker
// - Client-side consistent hashing (optional)
// - Cluster topology awareness
5.4 Request Routing
┌─────────────────────────────────────────────────────┐
│                  Request Router                      │
├─────────────────────────────────────────────────────┤
│  1. Client sends request to any node                │
│  2. Node hashes key → determines primary            │
│  3. If local: handle directly                       │
│  4. If remote: forward to primary                   │
│  5. Return response to client                       │
└─────────────────────────────────────────────────────┘
Optimization: Smart client routes directly to primary
5.5 Deliverables
- [ ] Protobuf definitions
- [ ] gRPC server implementation
- [ ] HTTP REST API
- [ ] Request routing/forwarding
- [ ] Go client SDK
- [ ] Connection pooling
- [ ] Retry and circuit breaker
5.6 Acceptance Criteria
- gRPC latency < 500μs P99 (local network)
- HTTP latency < 1ms P99 (local network)
- Client handles node failures gracefully
- Proper error codes and messages
- API versioning works correctly
---
Phase 6: Observability & Production Hardening (Week 7-8)
6.1 Metrics (internal/metrics/)
┌─────────────────────────────────────────────────────┐
│              Prometheus Metrics                      │
├─────────────────────────────────────────────────────┤
│                                                      │
│  OPERATIONS:                                         │
│  ├── cache_operations_total{op,status}              │
│  ├── cache_operation_duration_seconds{op}           │
│  ├── cache_hits_total                               │
│  ├── cache_misses_total                             │
│  └── cache_hit_ratio (gauge, computed)              │
│                                                      │
│  MEMORY:                                             │
│  ├── cache_memory_bytes                             │
│  ├── cache_memory_limit_bytes                       │
│  ├── cache_entries_total                            │
│  └── cache_evictions_total{reason}                  │
│                                                      │
│  REPLICATION:                                        │
│  ├── cache_replication_queue_size                   │
│  ├── cache_replication_lag_seconds                  │
│  └── cache_replication_errors_total                 │
│                                                      │
│  CLUSTER:                                            │
│  ├── cache_cluster_nodes_total{state}               │
│  ├── cache_cluster_partitions                       │
│  └── cache_gossip_messages_total{type}              │
│                                                      │
│  NETWORK:                                            │
│  ├── cache_grpc_requests_total{method,code}         │
│  ├── cache_grpc_request_duration_seconds{method}    │
│  └── cache_connections_active                       │
│                                                      │
└─────────────────────────────────────────────────────┘
6.2 Logging
// Structured logging with zerolog
log.Info().
    Str("node_id", nodeID).
    Str("key", key).
    Int64("size", size).
    Dur("latency", latency).
    Msg("cache set completed")
// Log Levels:
// ERROR: Operation failures, unrecoverable errors
// WARN:  Degraded operation, retries, timeouts
// INFO:  Significant events (startup, failover, config changes)
// DEBUG: Detailed operation tracing (disabled in prod)
6.3 Health Checks
// Health check response
type HealthStatus struct {
    Status     string            `json:"status"`      // healthy, degraded, unhealthy
    Node       string            `json:"node"`
    Cluster    ClusterHealth     `json:"cluster"`
    Store      StoreHealth       `json:"store"`
    Checks     map[string]Check  `json:"checks"`
}
// Kubernetes probes
// /health   → Liveness (is process alive?)
// /ready    → Readiness (can accept traffic?)
6.4 Graceful Shutdown
Shutdown Sequence:
1. Receive SIGTERM/SIGINT
2. Stop accepting new connections
3. Set readiness probe to fail
4. Wait for in-flight requests (timeout: 30s)
5. Announce leaving cluster via gossip
6. Wait for replication queue to drain
7. Close connections
8. Exit
6.5 Security
┌─────────────────────────────────────────────────────┐
│                 Security Measures                    │
├─────────────────────────────────────────────────────┤
│                                                      │
│  TRANSPORT:                                          │
│  ├── TLS for all node-to-node communication         │
│  ├── TLS for client connections                     │
│  └── Certificate rotation support                   │
│                                                      │
│  AUTHENTICATION:                                     │
│  ├── Token-based auth (static tokens)               │
│  └── mTLS option for service-to-service             │
│                                                      │
│  AUTHORIZATION:                                      │
│  └── Basic ACL (read-only vs read-write tokens)     │
│                                                      │
└─────────────────────────────────────────────────────┘
6.6 Configuration Management
# config.yaml
node:
  id: "node-1"              # Auto-generated if empty
  bind_addr: "0.0.0.0:7000"
  advertise_addr: ""        # Auto-detect
cluster:
  seeds: ["node-2:7000", "node-3:7000"]
  replication_factor: 2
cache:
  max_memory: "1GB"
  default_ttl: "1h"
  eviction_policy: "lru"    # lru, lfu
api:
  grpc_port: 9000
  http_port: 8080
security:
  tls_enabled: false
  tls_cert: ""
  tls_key: ""
  auth_token: ""
observability:
  metrics_port: 9090
  log_level: "info"
  log_format: "json"
6.7 Deliverables
- [ ] Prometheus metrics exporter
- [ ] Structured logging
- [ ] Health/readiness endpoints
- [ ] Graceful shutdown
- [ ] TLS support
- [ ] Token authentication
- [ ] Configuration file support
- [ ] Environment variable overrides
6.8 Acceptance Criteria
- All critical operations have metrics
- Logs are structured and include correlation IDs
- Health checks accurately reflect node state
- Shutdown completes within 30 seconds
- TLS works with self-signed certs (tested)
---
Phase 7: Containerization & Deployment (Week 8-9)
7.1 Docker
# Multi-stage build
FROM golang:1.21-alpine AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /cache-node ./cmd/node
FROM alpine:3.18
RUN apk add --no-cache ca-certificates
COPY --from=builder /cache-node /usr/local/bin/
EXPOSE 7000 8080 9000 9090
ENTRYPOINT ["cache-node"]
7.2 Kubernetes Manifests
# StatefulSet for stable network identities
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: cache
spec:
  serviceName: cache
  replicas: 3
  selector:
    matchLabels:
      app: cache
  template:
    spec:
      containers:
      - name: cache
        image: cache:latest
        ports:
        - containerPort: 7000  # Gossip
        - containerPort: 8080  # HTTP
        - containerPort: 9000  # gRPC
        - containerPort: 9090  # Metrics
        env:
        - name: NODE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: CLUSTER_SEEDS
          value: "cache-0.cache:7000,cache-1.cache:7000,cache-2.cache:7000"
        resources:
          requests:
            memory: "256Mi"
            cpu: "250m"
          limits:
            memory: "1Gi"
            cpu: "1000m"
        readinessProbe:
          httpGet:
            path: /ready
            port: 8080
          initialDelaySeconds: 5
          periodSeconds: 5
        livenessProbe:
          httpGet:
            path: /health
            port: 8080
          initialDelaySeconds: 10
          periodSeconds: 10
---
# Headless service for stable DNS
apiVersion: v1
kind: Service
metadata:
  name: cache
spec:
  clusterIP: None
  selector:
    app: cache
  ports:
  - name: gossip
    port: 7000
  - name: http
    port: 8080
  - name: grpc
    port: 9000
7.3 Deliverables
- [ ] Optimized Dockerfile
- [ ] Docker Compose for local development
- [ ] Kubernetes StatefulSet
- [ ] Headless Service
- [ ] ConfigMap for configuration
- [ ] HorizontalPodAutoscaler (optional)
- [ ] PodDisruptionBudget
---
Phase 8: Testing & Validation (Throughout + Week 9-10)
8.1 Testing Pyramid
                    ┌───────────────┐
                    │   E2E Tests   │  (few)
                    │   Chaos Tests │
                    └───────┬───────┘
                            │
                ┌───────────┴───────────┐
                │  Integration Tests    │  (some)
                │  Multi-node scenarios │
                └───────────┬───────────┘
                            │
        ┌───────────────────┴───────────────────┐
        │            Unit Tests                  │  (many)
        │  Eviction, Hashing, Store, Replication│
        └────────────────────────────────────────┘
8.2 Unit Tests
| Component | Test Cases |
|-----------|------------|
| Cache Store | Get/Set/Delete, TTL expiration, concurrent access, memory limits |
| LRU Eviction | Order maintenance, eviction selection, edge cases |
| LFU Eviction | Frequency tracking, bucket management |
| Consistent Hash | Distribution uniformity, add/remove nodes, replica selection |
| Replication | Queue ordering, conflict resolution, version vectors |
8.3 Integration Tests
// Example: Multi-node replication test
func TestReplicationUnderNodeFailure(t *testing.T) {
    cluster := NewTestCluster(3)
    defer cluster.Shutdown()
    
    // Write to cluster
    client := cluster.Client()
    err := client.Set(ctx, "key", []byte("value"))
    require.NoError(t, err)
    
    // Wait for replication
    time.Sleep(100 * time.Millisecond)
    
    // Kill primary
    primary := cluster.GetPrimary("key")
    cluster.Kill(primary)
    
    // Read should still work
    val, err := client.Get(ctx, "key")
    require.NoError(t, err)
    assert.Equal(t, []byte("value"), val)
}
8.4 Chaos Tests
Failure Scenarios:
├── Node crash during write
├── Node crash during replication
├── Network partition (split brain)
├── Slow node (simulated latency)
├── Memory exhaustion
├── Full cluster restart
├── Rolling restart
└── Clock skew
8.5 Benchmarks
// Benchmark targets
func BenchmarkGet(b *testing.B)      // Target: < 1μs
func BenchmarkSet(b *testing.B)      // Target: < 2μs
func BenchmarkMGet100(b *testing.B)  // Target: < 50μs
func BenchmarkConcurrentAccess(b *testing.B)
func BenchmarkEviction(b *testing.B)
8.6 Load Testing
Load Test Scenarios:
1. Sustained load: 100K ops/sec for 1 hour
2. Spike test: 10K → 500K → 10K ops/sec
3. Soak test: 50K ops/sec for 24 hours
4. Node failure under load
5. Scaling up/down under load
---
Risk Register
| Risk | Impact | Probability | Mitigation |
|------|--------|-------------|------------|
| Memory leaks in cache store | High | Medium | Extensive testing, memory profiling, production limits |
| Split-brain during partition | High | Low | Prefer availability, client-side reconciliation |
| Gossip protocol storms | Medium | Low | Rate limiting, protocol tuning |
| Replication lag under load | Medium | Medium | Backpressure, queue monitoring, alerts |
| Data loss on failover | High | Low | Sync replication option, client retry |
| Clock drift affecting TTL | Low | Low | Use monotonic clocks, relative TTLs |
---
Success Criteria (Production Readiness)
Performance
- [ ] P99 read latency < 1ms
- [ ] P99 write latency < 5ms
- [ ] Throughput > 100K ops/sec per node
- [ ] Memory overhead < 20% of data size
Reliability
- [ ] Failover < 10 seconds
- [ ] No data loss for acknowledged writes
- [ ] Graceful degradation under load
- [ ] Clean recovery from crashes
Operability
- [ ] Comprehensive metrics dashboard
- [ ] Alerting on key metrics
- [ ] Documented runbooks
- [ ] Automated deployment
Quality
- [ ] Unit test coverage > 80%
- [ ] All integration tests passing
- [ ] Chaos tests passing
- [ ] Performance benchmarks documented
---
Timeline Summary
| Week | Phase | Key Deliverables |
|------|-------|------------------|
| 1 | Foundation | Project setup, tooling, CI |
| 2-3 | Single-Node Cache | Store, eviction, TTL |
| 3-4 | Consistent Hashing | Ring, partitioning |
| 4-5 | Cluster | Membership, gossip, failure detection |
| 5-6 | Replication | Async replication, failover |
| 6-7 | API Layer | gRPC, HTTP, client SDK |
| 7-8 | Observability | Metrics, logging, security |
| 8-9 | Deployment | Docker, Kubernetes |
| 9-10 | Testing | Chaos tests, load tests, hardening |
