// Package main is the entry point for the cache CLI tool.
package main

import (
	"fmt"
	"os"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// TODO: Implement CLI commands
	// - get <key>
	// - set <key> <value> [--ttl <duration>]
	// - delete <key>
	// - stats
	// - nodes
	fmt.Println("distributed-cache CLI - not yet implemented")
	return nil
}
