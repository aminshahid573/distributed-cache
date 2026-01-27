// Package config provides configuration management for the distributed cache.
package config

import (
	"flag"
	"os"
	"strconv"
	"time"
)

// Config holds all configuration for the cache node.
type Config struct {
	// Node configuration
	Node NodeConfig

	// Cluster configuration
	Cluster ClusterConfig

	// Cache configuration
	Cache CacheConfig

	// API configuration
	API APIConfig

	// Security configuration
	Security SecurityConfig

	// Observability configuration
	Observability ObservabilityConfig
}

// NodeConfig holds node-specific configuration.
type NodeConfig struct {
	// ID is the unique identifier for this node.
	// If empty, a UUID will be generated.
	ID string

	// BindAddr is the address to bind for gossip protocol.
	BindAddr string

	// AdvertiseAddr is the address advertised to other nodes.
	// If empty, BindAddr is used.
	AdvertiseAddr string
}

// ClusterConfig holds cluster-related configuration.
type ClusterConfig struct {
	// Seeds is a list of seed nodes to join the cluster.
	Seeds []string

	// ReplicationFactor is the number of replicas for each key.
	ReplicationFactor int

	// ProbeInterval is the interval between failure detection probes.
	ProbeInterval time.Duration

	// ProbeTimeout is the timeout for probe responses.
	ProbeTimeout time.Duration

	// SuspicionMult is the multiplier for suspicion timeout.
	SuspicionMult int
}

// CacheConfig holds cache-specific configuration.
type CacheConfig struct {
	// MaxMemoryBytes is the maximum memory the cache can use.
	MaxMemoryBytes int64

	// DefaultTTL is the default TTL for cache entries.
	// Zero means no expiration.
	DefaultTTL time.Duration

	// EvictionPolicy is the eviction policy to use (lru, lfu).
	EvictionPolicy string

	// ShardCount is the number of shards for the cache store.
	ShardCount int

	// CleanupInterval is the interval for TTL cleanup goroutine.
	CleanupInterval time.Duration
}

// APIConfig holds API-related configuration.
type APIConfig struct {
	// GRPCPort is the port for gRPC API.
	GRPCPort int

	// HTTPPort is the port for HTTP API.
	HTTPPort int

	// MaxRequestSize is the maximum size of a request body.
	MaxRequestSize int64
}

// SecurityConfig holds security-related configuration.
type SecurityConfig struct {
	// TLSEnabled enables TLS for all connections.
	TLSEnabled bool

	// TLSCertFile is the path to the TLS certificate.
	TLSCertFile string

	// TLSKeyFile is the path to the TLS key.
	TLSKeyFile string

	// AuthToken is the token for client authentication.
	// If empty, authentication is disabled.
	AuthToken string
}

// ObservabilityConfig holds observability-related configuration.
type ObservabilityConfig struct {
	// MetricsPort is the port for Prometheus metrics.
	MetricsPort int

	// LogLevel is the log level (debug, info, warn, error).
	LogLevel string

	// LogFormat is the log format (json, text).
	LogFormat string
}

// Default returns a Config with default values.
func Default() *Config {
	return &Config{
		Node: NodeConfig{
			ID:            "",
			BindAddr:      "0.0.0.0:7000",
			AdvertiseAddr: "",
		},
		Cluster: ClusterConfig{
			Seeds:             []string{},
			ReplicationFactor: 2,
			ProbeInterval:     1 * time.Second,
			ProbeTimeout:      500 * time.Millisecond,
			SuspicionMult:     4,
		},
		Cache: CacheConfig{
			MaxMemoryBytes:  1 << 30, // 1GB
			DefaultTTL:      0,       // no expiration
			EvictionPolicy:  "lru",
			ShardCount:      256,
			CleanupInterval: 1 * time.Second,
		},
		API: APIConfig{
			GRPCPort:       9000,
			HTTPPort:       8080,
			MaxRequestSize: 10 << 20, // 10MB
		},
		Security: SecurityConfig{
			TLSEnabled:  false,
			TLSCertFile: "",
			TLSKeyFile:  "",
			AuthToken:   "",
		},
		Observability: ObservabilityConfig{
			MetricsPort: 9090,
			LogLevel:    "info",
			LogFormat:   "json",
		},
	}
}

// Load loads configuration from flags and environment variables.
// Environment variables take precedence over flags.
func Load() (*Config, error) {
	cfg := Default()

	// Define flags
	flag.StringVar(&cfg.Node.ID, "node-id", cfg.Node.ID, "Node ID (env: NODE_ID)")
	flag.StringVar(&cfg.Node.BindAddr, "bind-addr", cfg.Node.BindAddr, "Gossip bind address (env: BIND_ADDR)")
	flag.StringVar(&cfg.Node.AdvertiseAddr, "advertise-addr", cfg.Node.AdvertiseAddr, "Advertise address (env: ADVERTISE_ADDR)")

	flag.IntVar(&cfg.Cluster.ReplicationFactor, "replication-factor", cfg.Cluster.ReplicationFactor, "Replication factor (env: REPLICATION_FACTOR)")

	flag.Int64Var(&cfg.Cache.MaxMemoryBytes, "max-memory", cfg.Cache.MaxMemoryBytes, "Max memory in bytes (env: MAX_MEMORY)")
	flag.StringVar(&cfg.Cache.EvictionPolicy, "eviction-policy", cfg.Cache.EvictionPolicy, "Eviction policy: lru, lfu (env: EVICTION_POLICY)")

	flag.IntVar(&cfg.API.GRPCPort, "grpc-port", cfg.API.GRPCPort, "gRPC port (env: GRPC_PORT)")
	flag.IntVar(&cfg.API.HTTPPort, "http-port", cfg.API.HTTPPort, "HTTP port (env: HTTP_PORT)")

	flag.BoolVar(&cfg.Security.TLSEnabled, "tls-enabled", cfg.Security.TLSEnabled, "Enable TLS (env: TLS_ENABLED)")
	flag.StringVar(&cfg.Security.TLSCertFile, "tls-cert", cfg.Security.TLSCertFile, "TLS cert file (env: TLS_CERT)")
	flag.StringVar(&cfg.Security.TLSKeyFile, "tls-key", cfg.Security.TLSKeyFile, "TLS key file (env: TLS_KEY)")
	flag.StringVar(&cfg.Security.AuthToken, "auth-token", cfg.Security.AuthToken, "Auth token (env: AUTH_TOKEN)")

	flag.IntVar(&cfg.Observability.MetricsPort, "metrics-port", cfg.Observability.MetricsPort, "Metrics port (env: METRICS_PORT)")
	flag.StringVar(&cfg.Observability.LogLevel, "log-level", cfg.Observability.LogLevel, "Log level (env: LOG_LEVEL)")
	flag.StringVar(&cfg.Observability.LogFormat, "log-format", cfg.Observability.LogFormat, "Log format (env: LOG_FORMAT)")

	flag.Parse()

	// Override with environment variables
	cfg.loadFromEnv()

	return cfg, nil
}

func (c *Config) loadFromEnv() {
	if v := os.Getenv("NODE_ID"); v != "" {
		c.Node.ID = v
	}
	if v := os.Getenv("BIND_ADDR"); v != "" {
		c.Node.BindAddr = v
	}
	if v := os.Getenv("ADVERTISE_ADDR"); v != "" {
		c.Node.AdvertiseAddr = v
	}
	if v := os.Getenv("CLUSTER_SEEDS"); v != "" {
		c.Cluster.Seeds = splitSeeds(v)
	}
	if v := os.Getenv("REPLICATION_FACTOR"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			c.Cluster.ReplicationFactor = i
		}
	}
	if v := os.Getenv("MAX_MEMORY"); v != "" {
		if i, err := strconv.ParseInt(v, 10, 64); err == nil {
			c.Cache.MaxMemoryBytes = i
		}
	}
	if v := os.Getenv("EVICTION_POLICY"); v != "" {
		c.Cache.EvictionPolicy = v
	}
	if v := os.Getenv("GRPC_PORT"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			c.API.GRPCPort = i
		}
	}
	if v := os.Getenv("HTTP_PORT"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			c.API.HTTPPort = i
		}
	}
	if v := os.Getenv("TLS_ENABLED"); v != "" {
		c.Security.TLSEnabled = v == "true" || v == "1"
	}
	if v := os.Getenv("TLS_CERT"); v != "" {
		c.Security.TLSCertFile = v
	}
	if v := os.Getenv("TLS_KEY"); v != "" {
		c.Security.TLSKeyFile = v
	}
	if v := os.Getenv("AUTH_TOKEN"); v != "" {
		c.Security.AuthToken = v
	}
	if v := os.Getenv("METRICS_PORT"); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			c.Observability.MetricsPort = i
		}
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		c.Observability.LogLevel = v
	}
	if v := os.Getenv("LOG_FORMAT"); v != "" {
		c.Observability.LogFormat = v
	}
}

func splitSeeds(s string) []string {
	if s == "" {
		return nil
	}
	var seeds []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			seed := s[start:i]
			if seed != "" {
				seeds = append(seeds, seed)
			}
			start = i + 1
		}
	}
	if start < len(s) {
		seeds = append(seeds, s[start:])
	}
	return seeds
}
