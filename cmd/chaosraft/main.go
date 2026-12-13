// Command chaosraft runs simulated Raft clusters.
//
//	chaosraft -seed 42                    # run one seed, print summary
//	chaosraft -seed 42 -bug stale-read -v # replay with an event trace
//	chaosraft -seeds 1000 -bug no-dedup   # search seeds 1..1000 for a failure
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivasmigins/chaosraft/lincheck"
	"github.com/ivasmigins/chaosraft/sim"
)

func main() {
	seed := flag.Uint64("seed", 1, "seed to run (or first seed with -seeds)")
	seeds := flag.Int("seeds", 0, "if > 0, search this many consecutive seeds in parallel")
	bug := flag.String("bug", "", "inject a bug (see -list)")
	dur := flag.Duration("duration", 10*time.Second, "virtual duration per run")
	verbose := flag.Bool("v", false, "print an event trace (single seed only)")
	list := flag.Bool("list", false, "list injectable bugs")
	noFaults := flag.Bool("nofaults", false, "disable all faults")
	lease := flag.Bool("lease", false, "use lease-based reads instead of ReadIndex")
	swarm := flag.Bool("swarm", false, "randomize configuration per seed (swarm testing)")
	flag.Parse()
	// Each run allocates a few MB of short-lived garbage; with many
	// parallel workers the default GOGC spends most of its time in GC.
	debug.SetGCPercent(400)

	if *list {
		for _, b := range sim.AllBugs {
			fmt.Printf("%-24s %s\n", b, b.Description())
		}
		return
	}
	mk := func(s uint64) sim.Config {
		c := sim.DefaultConfig(s)
		if *swarm {
			c = sim.SwarmConfig(s)
		}
		c.Bug = sim.Bug(*bug)
		c.Duration = sim.Time(dur.Microseconds())
		c.LeaseRead = c.LeaseRead || *lease
		if *noFaults {
			c.Faults = sim.Faults{MinDelay: c.Faults.MinDelay, MaxDelay: c.Faults.MaxDelay}
		}
		return c
	}

	if *seeds <= 0 {
		c := mk(*seed)
		if *verbose {
			c.Trace = os.Stdout
		}
		start := time.Now()
		r := sim.Run(c)
		fmt.Printf("seed=%d bug=%q virtual=%.3fs wall=%v events=%d trace=%016x\n",
			r.Seed, r.Bug, float64(r.EndTime)/1e6, time.Since(start).Round(time.Microsecond), r.Stats.Events, r.TraceHash)
		lin := fmt.Sprintf("%v (%d steps)", r.Lin, r.LinSteps)
		if r.Violation != nil && r.Violation.Kind != "linearizability" {
			lin = "not checked (run stopped at invariant violation)"
		}
		fmt.Printf("ops=%d pending=%d elections=%d maxterm=%d crashes=%d partitions=%d snapshots=%d msgs=%d dropped=%d lin=%s\n",
			r.Stats.OpsCompleted, r.Stats.OpsPending, r.Stats.Elections, r.Stats.MaxTerm, r.Stats.Crashes,
			r.Stats.Partitions, r.Stats.Snapshots, r.Stats.MsgsSent, r.Stats.MsgsDropped, lin)
		if r.Violation != nil {
			fmt.Println("VIOLATION:", r.Violation)
			os.Exit(1)
		}
		return
	}

	var next atomic.Uint64
	next.Store(*seed)
	end := *seed + uint64(*seeds)
	var mu sync.Mutex
	var fails []sim.Result
	var done, unknown atomic.Int64
	start := time.Now()
	var wg sync.WaitGroup
	for range runtime.NumCPU() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				s := next.Add(1) - 1
				if s >= end {
					return
				}
				t0 := time.Now()
				r := sim.Run(mk(s))
				if d := time.Since(t0); d > time.Second {
					fmt.Fprintf(os.Stderr, "slow seed %d: %v (lin=%v, %d steps, %d events)\n", s, d.Round(time.Millisecond), r.Lin, r.LinSteps, r.Stats.Events)
				}
				done.Add(1)
				if r.Lin == lincheck.Unknown {
					unknown.Add(1)
				}
				if r.Violation != nil {
					mu.Lock()
					fails = append(fails, r)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	el := time.Since(start)
	fmt.Printf("%d runs in %v (%.0f runs/s), %d failing, %d linearizability checks inconclusive\n",
		done.Load(), el.Round(time.Millisecond), float64(done.Load())/el.Seconds(), len(fails), unknown.Load())
	minSeed := uint64(0)
	for _, f := range fails {
		if minSeed == 0 || f.Seed < minSeed {
			minSeed = f.Seed
		}
	}
	for _, f := range fails {
		if f.Seed == minSeed {
			fmt.Printf("smallest failing seed %d: %v\n", f.Seed, f.Violation)
		}
	}
	if len(fails) > 0 {
		os.Exit(1)
	}
}
