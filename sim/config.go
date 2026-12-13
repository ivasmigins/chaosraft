package sim

import (
	"io"
	"math/rand/v2"

	"github.com/ivasmigins/chaosraft/raft"
)

// Time is virtual time in microseconds.
type Time = int64

const (
	Microsecond Time = 1
	Millisecond Time = 1000
	Second      Time = 1000 * Millisecond
)

// Bug names a deliberately injectable implementation bug.
type Bug string

const (
	BugNone                  Bug = ""
	BugVoteNotPersisted      Bug = "vote-not-persisted"
	BugFigure8Commit         Bug = "figure8-commit"
	BugUnconditionalTruncate Bug = "unconditional-truncate"
	BugCommitPastNew         Bug = "commit-past-new"
	BugRelativeNext          Bug = "relative-next"
	BugAckBeforeFsync        Bug = "ack-before-fsync"
	BugStaleRead             Bug = "stale-read"
	BugLeaseIgnoresDrift     Bug = "lease-no-drift"
	BugLeaseFromAck          Bug = "lease-from-ack"
	BugNoDedup               Bug = "no-dedup"
	BugSnapshotDropsSessions Bug = "snapshot-drops-sessions"
)

// AllBugs lists every injectable bug.
var AllBugs = []Bug{
	BugVoteNotPersisted,
	BugFigure8Commit,
	BugUnconditionalTruncate,
	BugCommitPastNew,
	BugRelativeNext,
	BugAckBeforeFsync,
	BugStaleRead,
	BugLeaseFromAck,
	BugLeaseIgnoresDrift,
	BugNoDedup,
	BugSnapshotDropsSessions,
}

// Description is a one-line explanation of the bug.
func (b Bug) Description() string {
	switch b {
	case BugVoteNotPersisted:
		return "votedFor kept only in memory; a restarted node can vote twice in one term"
	case BugFigure8Commit:
		return "leader commits entries from previous terms by counting replicas (Raft Fig. 8)"
	case BugUnconditionalTruncate:
		return "follower truncates its log after prevLogIndex on every AppendEntries"
	case BugCommitPastNew:
		return "follower sets commitIndex = min(leaderCommit, lastLogIndex), not last new entry"
	case BugRelativeNext:
		return "leader advances nextIndex by len(entries) relative to its own state"
	case BugAckBeforeFsync:
		return "follower acks AppendEntries before the entries are fsynced"
	case BugStaleRead:
		return "leader serves reads from local state without ReadIndex/lease"
	case BugLeaseFromAck:
		return "leader's lease is timed from when heartbeat acks arrive, not when sent"
	case BugLeaseIgnoresDrift:
		return "lease reads assume all clocks tick at the same rate"
	case BugNoDedup:
		return "state machine has no client session table; retries apply twice"
	case BugSnapshotDropsSessions:
		return "snapshots omit the client session table"
	}
	return "correct implementation"
}

// Faults configures the fault-injection environment.
type Faults struct {
	// Network.
	DropProb     float64
	DupProb      float64
	MinDelay     Time // base one-way latency, uniform in [MinDelay, MaxDelay]
	MaxDelay     Time
	SlowProb     float64 // probability of an extra delay (reordering)
	SlowMaxDelay Time

	// Partitions (server-to-server links only): Poisson arrivals.
	PartitionRate float64 // per virtual second
	PartitionMin  Time
	PartitionMax  Time

	// Crash-restarts: Poisson arrivals; unsynced writes are lost.
	CrashRate float64 // per virtual second
	DownMin   Time
	DownMax   Time
	// CrashAfterSend crashes a node immediately after it emits messages,
	// with this probability per batch (a targeted, BUGGIFY-style fault).
	CrashAfterSend float64

	// Each node's clock runs at a rate drawn from [1-ClockDrift, 1+ClockDrift].
	ClockDrift float64
	// TickJitter makes each timer tick fire within ±TickJitter of its
	// nominal period (OS scheduling noise).
	TickJitter float64
}

// ChaosFaults is the default bug-hunting environment.
func ChaosFaults() Faults {
	return Faults{
		DropProb:      0.02,
		DupProb:       0.02,
		MinDelay:      1 * Millisecond,
		MaxDelay:      5 * Millisecond,
		SlowProb:      0.05,
		SlowMaxDelay:  100 * Millisecond,
		PartitionRate: 0.5,
		PartitionMin:  100 * Millisecond,
		PartitionMax:  1500 * Millisecond,
		CrashRate:     0.5,
		DownMin:       10 * Millisecond,
		DownMax:       1000 * Millisecond,
		ClockDrift:    0.1,
	}
}

// Config is a complete, seed-determined simulation setup.
type Config struct {
	Seed     uint64
	Nodes    int
	Clients  int
	Keys     int
	Duration Time

	Tick           Time // nominal tick length
	ElectionTicks  int
	ElectionJitter int
	HeartbeatTicks int
	CheckQuorum    bool
	LeaseRead      bool
	SnapshotEvery  uint64 // compact after this many applied entries (0 = never)
	MaxEntries     int

	ClientTimeout Time
	Faults        Faults
	Bug           Bug

	// MaxEvents aborts pathological runs (e.g. livelocked buggy variants).
	MaxEvents uint64

	CheckLinearizability bool
	LinBudget            int
	KeepHistory          bool
	KeepLatencies        bool // record per-op completion times and latencies

	// Trace receives a human-readable log of high-level events.
	Trace io.Writer
	// OnLeader is called whenever a node becomes leader.
	OnLeader func(t Time, node int, term uint64)
}

// DefaultConfig returns the bug-hunting configuration for a seed.
func DefaultConfig(seed uint64) Config {
	return Config{
		Seed:                 seed,
		Nodes:                5,
		Clients:              4,
		Keys:                 3,
		Duration:             10 * Second,
		Tick:                 10 * Millisecond,
		ElectionTicks:        15,
		ElectionJitter:       15,
		HeartbeatTicks:       5,
		CheckQuorum:          true,
		SnapshotEvery:        100,
		MaxEntries:           64,
		ClientTimeout:        100 * Millisecond,
		Faults:               ChaosFaults(),
		MaxEvents:            2_000_000,
		CheckLinearizability: true,
		LinBudget:            2_000_000,
	}
}

func (c *Config) raftBugs() raft.Bugs {
	return raft.Bugs{
		VoteNotPersisted:      c.Bug == BugVoteNotPersisted,
		Figure8Commit:         c.Bug == BugFigure8Commit,
		UnconditionalTruncate: c.Bug == BugUnconditionalTruncate,
		CommitPastNew:         c.Bug == BugCommitPastNew,
		RelativeNext:          c.Bug == BugRelativeNext,
		AckBeforeFsync:        c.Bug == BugAckBeforeFsync,
		LeaseIgnoresDrift:     c.Bug == BugLeaseIgnoresDrift,
		LeaseFromAck:          c.Bug == BugLeaseFromAck,
	}
}

// SwarmConfig derives a randomized configuration from the seed ("swarm
// testing", Groce et al. 2012): every run samples its own cluster size,
// timing parameters, feature switches and fault mix, including turning whole
// fault classes off. Diverse environments expose bugs that any single fixed
// configuration masks. The parameter stream is independent of the
// simulation's own PRNG stream.
func SwarmConfig(seed uint64) Config {
	c := DefaultConfig(seed)
	r := rand.New(rand.NewPCG(seed, 0x5a4d))
	pickI := func(xs ...int) int { return xs[r.IntN(len(xs))] }
	pickT := func(xs ...Time) Time { return xs[r.IntN(len(xs))] }
	on := func() bool { return r.IntN(4) != 0 } // each fault class enabled w.p. 3/4

	c.Nodes = pickI(3, 5, 5, 7)
	c.Clients = 1 + r.IntN(6)
	c.Keys = 1 + r.IntN(5)
	c.ElectionJitter = pickI(1, 3, 15, 30)
	c.CheckQuorum = r.IntN(2) == 0
	c.LeaseRead = r.IntN(3) == 0
	c.MaxEntries = pickI(1, 2, 8, 64)
	c.SnapshotEvery = uint64(pickI(0, 10, 50, 200))

	f := Faults{MinDelay: Millisecond, MaxDelay: pickT(2, 5, 20) * Millisecond}
	if on() {
		f.DropProb = 0.1 * r.Float64()
	}
	if on() {
		f.DupProb = 0.1 * r.Float64()
	}
	if on() {
		f.SlowProb = 0.2 * r.Float64()
		f.SlowMaxDelay = pickT(20, 100, 500) * Millisecond
	}
	if on() {
		f.PartitionRate = 2 * r.Float64()
		f.PartitionMin = 50 * Millisecond
		f.PartitionMax = pickT(300, 1000, 3000) * Millisecond
	}
	if on() {
		f.CrashRate = 2 * r.Float64()
	}
	if on() {
		f.CrashAfterSend = 0.002 * r.Float64()
	}
	f.DownMin = Millisecond
	f.DownMax = pickT(50, 500, 2000) * Millisecond
	if on() {
		f.ClockDrift = 0.3 * r.Float64()
	}
	c.Faults = f
	return c
}
