package sim

import (
	"sync"
	"testing"
)

func TestSameSeedSameExecution(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		for _, mk := range []func(uint64) Config{DefaultConfig, SwarmConfig} {
			a, b := Run(mk(seed)), Run(mk(seed))
			if a.TraceHash != b.TraceHash || a.Stats != b.Stats || a.EndTime != b.EndTime {
				t.Fatalf("seed %d: two runs diverged (%x vs %x)", seed, a.TraceHash, b.TraceHash)
			}
		}
	}
}

func TestParallelRunsAreDeterministic(t *testing.T) {
	const n = 64
	seq := make([]uint64, n)
	for i := range n {
		seq[i] = Run(SwarmConfig(uint64(i + 1))).TraceHash
	}
	par := make([]uint64, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			par[i] = Run(SwarmConfig(uint64(i + 1))).TraceHash
		}()
	}
	wg.Wait()
	for i := range n {
		if seq[i] != par[i] {
			t.Fatalf("seed %d: sequential %x != parallel %x", i+1, seq[i], par[i])
		}
	}
}

func TestDifferentSeedsDiverge(t *testing.T) {
	seen := map[uint64]uint64{}
	for seed := uint64(1); seed <= 200; seed++ {
		h := Run(DefaultConfig(seed)).TraceHash
		if prev, ok := seen[h]; ok {
			t.Fatalf("seeds %d and %d produced identical traces", prev, seed)
		}
		seen[h] = seed
	}
}

// Shorter runs are exact prefixes of longer ones; minimization relies on it.
func TestRunsArePrefixDeterministic(t *testing.T) {
	for seed := uint64(1); seed <= 10; seed++ {
		short := SwarmConfig(seed)
		short.Duration = 3 * Second
		a := Run(short)

		s := New(SwarmConfig(seed)) // Duration 10s, stepped manually
		for at := Time(0); at <= 3*Second; at += 137 * Millisecond {
			s.RunUntil(at)
		}
		s.RunUntil(3 * Second)
		if b := s.Finish(); a.TraceHash != b.TraceHash || a.Stats.Events != b.Stats.Events {
			t.Fatalf("seed %d: prefix run diverged", seed)
		}
	}
}

func TestCorrectImplementationSurvivesChaos(t *testing.T) {
	n := 600
	if testing.Short() {
		n = 100
	}
	configs := []struct {
		name string
		mk   func(uint64) Config
	}{
		{"swarm", SwarmConfig},
		{"default", DefaultConfig},
		{"lease", func(s uint64) Config { c := DefaultConfig(s); c.LeaseRead = true; return c }},
	}
	for _, c := range configs {
		for seed := uint64(1); seed <= uint64(n); seed++ {
			if r := Run(c.mk(seed)); r.Violation != nil {
				t.Fatalf("%s seed %d: %v", c.name, seed, r.Violation)
			}
		}
	}
}

// regressionSeeds are the smallest swarm seeds (from cmd/experiments) on
// which each injected bug is caught. Each must fail with the bug and pass
// without it.
var regressionSeeds = map[Bug]struct {
	seed uint64
	kind string
}{
	BugVoteNotPersisted:      {1203, "election-safety"},
	BugFigure8Commit:         {43509, "state-machine-safety"},
	BugLeaseFromAck:          {7714, "lease-safety"},
	BugLeaseIgnoresDrift:     {5928, "lease-safety"},
	BugUnconditionalTruncate: {2, "state-machine-safety"},
	BugCommitPastNew:         {50, "state-machine-safety"},
	BugRelativeNext:          {2, "state-machine-safety"},
	BugAckBeforeFsync:        {50, "state-machine-safety"},
	BugStaleRead:             {39, "linearizability"},
	BugNoDedup:               {1, "linearizability"},
	BugSnapshotDropsSessions: {44, "linearizability"},
}

func TestRegressionSeedsCatchBugs(t *testing.T) {
	for bug, rs := range regressionSeeds {
		c := SwarmConfig(rs.seed)
		c.Bug = bug
		r := Run(c)
		if r.Violation == nil || r.Violation.Kind != rs.kind {
			t.Errorf("%s seed %d: got %v, want %s", bug, rs.seed, r.Violation, rs.kind)
		}
		if r := Run(SwarmConfig(rs.seed)); r.Violation != nil {
			t.Errorf("%s seed %d: correct implementation fails: %v", bug, rs.seed, r.Violation)
		}
	}
}
