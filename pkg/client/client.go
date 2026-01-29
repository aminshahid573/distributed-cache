package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	cachev1 "github.com/aminshahid573/distributed-cache/proto/cache/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client is the cache client.
type Client interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, value []byte, opts ...SetOption) error
	Delete(ctx context.Context, key string) error
	Close() error
}

type client struct {
	config Config
	conn   *grpc.ClientConn
	client cachev1.CacheServiceClient

	// Circuit breaker state
	mu          sync.RWMutex
	failures    int
	lastFailure time.Time
	state       cbState
}

type cbState int

const (
	stateClosed cbState = iota
	stateOpen
	stateHalfOpen
)

// Config holds client configuration.
type Config struct {
	Addr          string // Address of a cache node (host:port)
	DialTimeout   time.Duration
	RetryAttempts int
	RetryBackoff  time.Duration

	// Circuit breaker settings
	CBThreshold int           // Failures to open circuit
	CBTimeout   time.Duration // Time to wait before half-open
}

// New creates a new client.
func New(cfg Config) (Client, error) {
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.RetryAttempts == 0 {
		cfg.RetryAttempts = 3
	}
	if cfg.RetryBackoff == 0 {
		cfg.RetryBackoff = 100 * time.Millisecond
	}
	if cfg.CBThreshold == 0 {
		cfg.CBThreshold = 5
	}
	if cfg.CBTimeout == 0 {
		cfg.CBTimeout = 10 * time.Second
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()

	// Use RoundRobin load balancing policy if connecting to a service config
	// But for simple direct connection, we just dial.
	conn, err := grpc.DialContext(ctx, cfg.Addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}

	return &client{
		config: cfg,
		conn:   conn,
		client: cachev1.NewCacheServiceClient(conn),
		state:  stateClosed,
	}, nil
}

func (c *client) Close() error {
	return c.conn.Close()
}

func (c *client) Get(ctx context.Context, key string) ([]byte, error) {
	if err := c.checkCircuit(); err != nil {
		return nil, err
	}

	var resp *cachev1.GetResponse
	var err error

	op := func() error {
		resp, err = c.client.Get(ctx, &cachev1.GetRequest{Key: key})
		return err
	}

	if err := c.retry(ctx, op); err != nil {
		return nil, err
	}

	if !resp.Found {
		return nil, errors.New("key not found")
	}
	return resp.Value, nil
}

type SetOptions struct {
	TTL time.Duration
}

type SetOption func(*SetOptions)

func WithTTL(ttl time.Duration) SetOption {
	return func(o *SetOptions) {
		o.TTL = ttl
	}
}

func (c *client) Set(ctx context.Context, key string, value []byte, opts ...SetOption) error {
	if err := c.checkCircuit(); err != nil {
		return err
	}

	options := &SetOptions{}
	for _, o := range opts {
		o(options)
	}

	op := func() error {
		_, err := c.client.Set(ctx, &cachev1.SetRequest{
			Key:   key,
			Value: value,
			TtlMs: int64(options.TTL / time.Millisecond),
		})
		return err
	}

	return c.retry(ctx, op)
}

func (c *client) Delete(ctx context.Context, key string) error {
	if err := c.checkCircuit(); err != nil {
		return err
	}

	op := func() error {
		_, err := c.client.Delete(ctx, &cachev1.DeleteRequest{Key: key})
		return err
	}

	return c.retry(ctx, op)
}

// retry executes op with retries and exponential backoff.
func (c *client) retry(ctx context.Context, op func() error) error {
	var err error
	for i := 0; i <= c.config.RetryAttempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(c.config.RetryBackoff * time.Duration(1<<i)):
			}
		}

		err = op()
		if err == nil {
			c.reportSuccess()
			return nil
		}

		// Don't retry on context errors
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	}

	c.reportFailure()
	return err
}

// checkCircuit checks if the circuit is open.
func (c *client) checkCircuit() error {
	c.mu.RLock()
	state := c.state
	lastFailure := c.lastFailure
	c.mu.RUnlock()

	if state == stateOpen {
		if time.Since(lastFailure) > c.config.CBTimeout {
			// Allow one request (Half-Open)
			c.mu.Lock()
			if c.state == stateOpen {
				c.state = stateHalfOpen
			}
			c.mu.Unlock()
			return nil
		}
		return errors.New("circuit breaker open")
	}
	return nil
}

// reportSuccess reports a successful operation.
func (c *client) reportSuccess() {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.state == stateHalfOpen {
		c.state = stateClosed
		c.failures = 0
	} else if c.state == stateClosed {
		c.failures = 0
	}
}

// reportFailure reports a failed operation.
func (c *client) reportFailure() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.failures++
	c.lastFailure = time.Now()

	if c.state == stateHalfOpen {
		c.state = stateOpen
	} else if c.state == stateClosed && c.failures >= c.config.CBThreshold {
		c.state = stateOpen
	}
}
