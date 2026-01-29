package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/aminshahid573/distributed-cache/pkg/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Global flags
	var (
		addr = flag.String("addr", "localhost:9000", "Cache node address (host:port)")
	)

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s [options] <command> [args...]\n", os.Args[0])
		fmt.Fprintf(os.Stderr, "\nCommands:\n")
		fmt.Fprintf(os.Stderr, "  get <key>             Get value\n")
		fmt.Fprintf(os.Stderr, "  set <key> <value>     Set value (use --ttl for expiration)\n")
		fmt.Fprintf(os.Stderr, "  delete <key>          Delete key\n")
		fmt.Fprintf(os.Stderr, "\nOptions:\n")
		flag.PrintDefaults()
	}

	// Parse flags before commands
	if len(os.Args) < 2 {
		flag.Usage()
		return nil
	}

	// Find the first non-flag argument (the command)
	cmdIdx := 1
	for cmdIdx < len(os.Args) && strings.HasPrefix(os.Args[cmdIdx], "-") {
		cmdIdx++
	}

	// Parse global flags from the beginning
	// We need to handle this carefully because flag.Parse stops at non-flag args
	// Simple approach: parse flags for the whole set if possible, but standard flag pkg is strict.
	// Let's use a sub-command approach manually.

	// Better approach: Parse global flags first, but we need to pass only relevant args to flag.Parse
	// Let's rely on user putting flags before command or use a proper CLI lib like Cobra.
	// Since we use stdlib, we'll stick to: `cli -addr ... cmd args...`
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		flag.Usage()
		return nil
	}

	cmd := args[0]
	cmdArgs := args[1:]

	ctx := context.Background()
	c, err := client.New(client.Config{
		Addr:        *addr,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return fmt.Errorf("failed to connect: %w", err)
	}
	defer c.Close()

	switch cmd {
	case "get":
		return runGet(ctx, c, cmdArgs)
	case "set":
		return runSet(ctx, c, cmdArgs)
	case "delete":
		return runDelete(ctx, c, cmdArgs)
	default:
		return fmt.Errorf("unknown command: %s", cmd)
	}
}

func runGet(ctx context.Context, c client.Client, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: get <key>")
	}
	key := args[0]

	val, err := c.Get(ctx, key)
	if err != nil {
		return err
	}
	fmt.Printf("%s\n", val)
	return nil
}

func runSet(ctx context.Context, c client.Client, args []string) error {
	// Parse local flags for set
	setCmd := flag.NewFlagSet("set", flag.ExitOnError)
	ttl := setCmd.Duration("ttl", 0, "TTL duration (e.g. 1h, 10s)")

	if err := setCmd.Parse(args); err != nil {
		return err
	}

	setArgs := setCmd.Args()
	if len(setArgs) != 2 {
		return fmt.Errorf("usage: set <key> <value>")
	}

	key, val := setArgs[0], setArgs[1]

	var opts []client.SetOption
	if *ttl > 0 {
		opts = append(opts, client.WithTTL(*ttl))
	}

	if err := c.Set(ctx, key, []byte(val), opts...); err != nil {
		return err
	}
	fmt.Println("OK")
	return nil
}

func runDelete(ctx context.Context, c client.Client, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: delete <key>")
	}
	key := args[0]

	if err := c.Delete(ctx, key); err != nil {
		return err
	}
	fmt.Println("OK")
	return nil
}
