package cluster

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// DetectorConfig configures the failure detector.
type DetectorConfig struct {
	// ProbeInterval is the interval between probes.
	ProbeInterval time.Duration
	// ProbeTimeout is the timeout for a direct probe.
	ProbeTimeout time.Duration
	// IndirectChecks is the number of indirect probes to send.
	IndirectChecks int
	// SuspicionMult is the multiplier for suspicion timeout.
	// Suspicion timeout = SuspicionMult * log(N) * ProbeInterval
	SuspicionMult int
}

// DefaultDetectorConfig returns a default configuration.
func DefaultDetectorConfig() DetectorConfig {
	return DetectorConfig{
		ProbeInterval:  1 * time.Second,
		ProbeTimeout:   500 * time.Millisecond,
		IndirectChecks: 3,
		SuspicionMult:  4,
	}
}

// Transport defines the interface for network communication.
type Transport interface {
	// Ping sends a ping to a node and waits for ack.
	Ping(ctx context.Context, addr string) error
	// PingIndirect asks intermediary to ping target on our behalf.
	PingIndirect(ctx context.Context, intermediary, target string) error
}

// FailureDetector implements SWIM-style failure detection.
type FailureDetector struct {
	config    DetectorConfig
	members   *MemberList
	transport Transport
	logger    *slog.Logger

	// Probe state
	probeIdx atomic.Uint64

	// Lifecycle
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running atomic.Bool
}

// NewFailureDetector creates a new failure detector.
func NewFailureDetector(config DetectorConfig, members *MemberList, transport Transport, logger *slog.Logger) *FailureDetector {
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &FailureDetector{
		config:    config,
		members:   members,
		transport: transport,
		logger:    logger,
		ctx:       ctx,
		cancel:    cancel,
	}
}

// Start begins the failure detection loop.
func (fd *FailureDetector) Start() {
	if fd.running.Swap(true) {
		return // already running
	}

	fd.wg.Add(2)
	go fd.probeLoop()
	go fd.suspicionLoop()

	fd.logger.Info("failure detector started",
		slog.Duration("probe_interval", fd.config.ProbeInterval),
		slog.Duration("probe_timeout", fd.config.ProbeTimeout),
	)
}

// Stop stops the failure detector.
func (fd *FailureDetector) Stop() {
	if !fd.running.Swap(false) {
		return // not running
	}

	fd.cancel()
	fd.wg.Wait()

	fd.logger.Info("failure detector stopped")
}

// probeLoop runs the periodic probe cycle.
func (fd *FailureDetector) probeLoop() {
	defer fd.wg.Done()

	ticker := time.NewTicker(fd.config.ProbeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-fd.ctx.Done():
			return
		case <-ticker.C:
			fd.probe()
		}
	}
}

// probe selects a random member and probes it.
func (fd *FailureDetector) probe() {
	target := fd.selectProbeTarget()
	if target == nil {
		return
	}

	fd.logger.Debug("probing member",
		slog.String("target", target.ID),
		slog.String("addr", target.Addr),
	)

	// Try direct ping
	ctx, cancel := context.WithTimeout(fd.ctx, fd.config.ProbeTimeout)
	err := fd.transport.Ping(ctx, target.Addr)
	cancel()

	if err == nil {
		// Direct ping succeeded
		fd.members.MarkAlive(target.ID)
		return
	}

	fd.logger.Debug("direct ping failed, trying indirect",
		slog.String("target", target.ID),
		slog.String("error", err.Error()),
	)

	// Direct ping failed, try indirect pings
	if fd.probeIndirect(target) {
		fd.members.MarkAlive(target.ID)
		return
	}

	// All probes failed, mark as suspect
	fd.members.MarkSuspect(target.ID)
}

// probeIndirect sends indirect pings through other members.
func (fd *FailureDetector) probeIndirect(target *Member) bool {
	// Get random members to relay the ping
	intermediaries := fd.members.RandomMembers(fd.config.IndirectChecks, target.ID)
	if len(intermediaries) == 0 {
		return false
	}

	// Send indirect pings in parallel
	var wg sync.WaitGroup
	successCh := make(chan struct{}, 1)

	ctx, cancel := context.WithTimeout(fd.ctx, fd.config.ProbeTimeout*2)
	defer cancel()

	for _, intermediary := range intermediaries {
		wg.Add(1)
		go func(inter *Member) {
			defer wg.Done()

			err := fd.transport.PingIndirect(ctx, inter.Addr, target.Addr)
			if err == nil {
				select {
				case successCh <- struct{}{}:
				default:
				}
			}
		}(intermediary)
	}

	// Wait for any success or all failures
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-successCh:
		return true
	case <-done:
		return false
	case <-ctx.Done():
		return false
	}
}

// selectProbeTarget selects the next member to probe using round-robin.
func (fd *FailureDetector) selectProbeTarget() *Member {
	others := fd.members.OtherMembers()
	if len(others) == 0 {
		return nil
	}

	// Filter to alive or suspect members
	var candidates []*Member
	for _, m := range others {
		state := m.GetState()
		if state == StateAlive || state == StateSuspect {
			candidates = append(candidates, m)
		}
	}

	if len(candidates) == 0 {
		return nil
	}

	// Round-robin selection
	idx := fd.probeIdx.Add(1) - 1
	return candidates[int(idx)%len(candidates)]
}

// suspicionLoop checks for expired suspicions.
func (fd *FailureDetector) suspicionLoop() {
	defer fd.wg.Done()

	ticker := time.NewTicker(fd.config.ProbeInterval / 2)
	defer ticker.Stop()

	for {
		select {
		case <-fd.ctx.Done():
			return
		case <-ticker.C:
			fd.checkSuspicions()
		}
	}
}

// checkSuspicions checks if any suspect members should be declared dead.
func (fd *FailureDetector) checkSuspicions() {
	suspicionTimeout := fd.suspicionTimeout()

	for _, member := range fd.members.OtherMembers() {
		if member.GetState() != StateSuspect {
			continue
		}

		member.mu.RLock()
		suspectTime := member.SuspectTime
		member.mu.RUnlock()

		if time.Since(suspectTime) > suspicionTimeout {
			fd.logger.Warn("suspicion timeout, declaring member dead",
				slog.String("id", member.ID),
				slog.Duration("suspect_duration", time.Since(suspectTime)),
			)
			fd.members.MarkDead(member.ID)
		}
	}
}

// suspicionTimeout calculates the suspicion timeout based on cluster size.
func (fd *FailureDetector) suspicionTimeout() time.Duration {
	n := fd.members.Len()
	if n < 2 {
		n = 2
	}

	// Suspicion timeout = SuspicionMult * log(N) * ProbeInterval
	logN := log2(n)
	mult := float64(fd.config.SuspicionMult) * logN
	return time.Duration(mult * float64(fd.config.ProbeInterval))
}

// log2 computes an approximate log base 2.
func log2(n int) float64 {
	if n <= 1 {
		return 1
	}
	result := 0.0
	for n > 1 {
		n /= 2
		result++
	}
	return result
}
