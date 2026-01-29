package client

import (
	"context"
	"errors"
	"fmt"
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
	conn   *grpc.ClientConn
	client cachev1.CacheServiceClient
}

// Config holds client configuration.
type Config struct {
	Addr        string // Address of a cache node (host:port)
	DialTimeout time.Duration
}

// New creates a new client.
func New(cfg Config) (Client, error) {
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 5 * time.Second
	}

	ctx, cancel := context.WithTimeout(context.Background(), cfg.DialTimeout)
	defer cancel()

	conn, err := grpc.DialContext(ctx, cfg.Addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to dial: %w", err)
	}

	return &client{
		conn:   conn,
		client: cachev1.NewCacheServiceClient(conn),
	}, nil
}

func (c *client) Close() error {
	return c.conn.Close()
}

func (c *client) Get(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.client.Get(ctx, &cachev1.GetRequest{
		Key: key,
	})
	if err != nil {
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
	options := &SetOptions{}
	for _, o := range opts {
		o(options)
	}

	_, err := c.client.Set(ctx, &cachev1.SetRequest{
		Key:   key,
		Value: value,
		TtlMs: int64(options.TTL / time.Millisecond),
	})
	return err
}

func (c *client) Delete(ctx context.Context, key string) error {
	_, err := c.client.Delete(ctx, &cachev1.DeleteRequest{
		Key: key,
	})
	return err
}
