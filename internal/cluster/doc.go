// Package cluster manages cluster membership and failure detection.
// It implements a SWIM-based gossip protocol to maintain a list of alive members,
// detect failures, and disseminate cluster state changes.
package cluster
