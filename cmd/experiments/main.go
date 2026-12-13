// Command experiments runs every measurement reported in the README and
// writes CSV files to -out (default results/). Plots are produced from those
// CSVs by scripts/plot.py.
//
//	go run ./cmd/experiments                 # everything
//	go run ./cmd/experiments -exp election   # one experiment
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ivasmigins/chaosraft/lincheck"
	"github.com/ivasmigins/chaosraft/sim"
)

var (
	outDir  = flag.String("out", "results", "output directory for CSVs")
	exps    = flag.String("exp", "all", "comma-separated: bughunt,ablation,minimize,election,availability,lease,throughput")
	nHunt   = flag.Int("hunt", 100000, "swarm seeds per bug in the bug hunt")
	nFixed  = flag.Int("fixed", 5000, "fixed-config seeds per bug in the bug hunt")
	nAbl    = flag.Int("ablation", 5000, "seeds per (bug, ablation) cell")
	nElect  = flag.Int("trials", 1000, "election trials per timeout range")
	workers = flag.Int("workers", runtime.NumCPU(), "parallel workers")
)

func main() {
	flag.Parse()
	debug.SetGCPercent(400)
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		panic(err)
	}
	want := map[string]bool{}
	for _, e := range strings.Split(*exps, ",") {
		want[strings.TrimSpace(e)] = true
	}
	run := func(name string, f func()) {
		if want["all"] || want[name] {
			start := time.Now()
			fmt.Printf("== %s\n", name)
			f()
			fmt.Printf("   (%s took %v)\n", name, time.Since(start).Round(time.Millisecond))
		}
	}
	run("throughput", throughput)
	run("bughunt", bugHunt)
	run("minimize", minimize)
	run("ablation", ablation)
	run("lease", leaseDrift)
	run("election", election)
	run("availability", availability)
}

// --- helpers -----------------------------------------------------------------

// runMany runs seeds 1..n through mk in parallel; results are in seed order.
func runMany(n int, mk func(seed uint64) sim.Config) []sim.Result {
	return runManyW(n, *workers, mk)
}

func runManyW(n, w int, mk func(seed uint64) sim.Config) []sim.Result {
	out := make([]sim.Result, n)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range w {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				r := sim.Run(mk(uint64(i + 1)))
				r.History = nil
				out[i] = r
			}
		}()
	}
	wg.Wait()
	return out
}

type table struct {
	path string
	rows [][]string
}

func newTable(name string, header ...string) *table {
	return &table{path: filepath.Join(*outDir, name), rows: [][]string{header}}
}

func (t *table) add(vals ...any) {
	row := make([]string, len(vals))
	for i, v := range vals {
		switch x := v.(type) {
		case float64:
			row[i] = fmt.Sprintf("%.6g", x)
		default:
			row[i] = fmt.Sprint(x)
		}
	}
	t.rows = append(t.rows, row)
}

func (t *table) write() {
	f, err := os.Create(t.path)
	if err != nil {
		panic(err)
	}
	w := csv.NewWriter(f)
	if err := w.WriteAll(t.rows); err != nil {
		panic(err)
	}
	f.Close()
	fmt.Printf("   wrote %s (%d rows)\n", t.path, len(t.rows)-1)
}

func quantile(xs []float64, q float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	i := int(math.Ceil(q*float64(len(s)))) - 1
	return s[max(0, min(i, len(s)-1))]
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	t := 0.0
	for _, x := range xs {
		t += x
	}
	return t / float64(len(xs))
}

func stddev(xs []float64) float64 {
	if len(xs) < 2 {
		return 0
	}
	m := mean(xs)
	t := 0.0
	for _, x := range xs {
		t += (x - m) * (x - m)
	}
	return math.Sqrt(t / float64(len(xs)-1))
}

func withBug(mk func(uint64) sim.Config, b sim.Bug) func(uint64) sim.Config {
	return func(s uint64) sim.Config {
		c := mk(s)
		c.Bug = b
		return c
	}
}

var bugsAndBaseline = append([]sim.Bug{sim.BugNone}, sim.AllBugs...)

func bugName(b sim.Bug) string {
	if b == sim.BugNone {
		return "none (correct)"
	}
	return string(b)
}

// --- experiments -------------------------------------------------------------

// throughput measures simulator speed with 1 worker and with all workers, and
// checks that every seed produced a bit-identical trace in both schedules.
func throughput() {
	const n = 2000
	t := newTable("throughput.csv", "workers", "lin_check", "runs", "wall_s", "runs_per_s",
		"events_per_s", "virtual_s_per_wall_s", "cluster_hours_per_wall_min", "trace_mismatches")
	var ref []sim.Result
	for _, w := range []int{1, *workers} {
		for _, lin := range []bool{true, false} {
			mk := func(s uint64) sim.Config {
				c := sim.DefaultConfig(s)
				c.CheckLinearizability = lin
				return c
			}
			start := time.Now()
			rs := runManyW(n, w, mk)
			wall := time.Since(start).Seconds()
			var events uint64
			var virt float64
			for _, r := range rs {
				events += r.Stats.Events
				virt += float64(r.EndTime) / 1e6
			}
			mism := 0
			if ref == nil {
				ref = rs
			} else {
				for i := range rs {
					if rs[i].TraceHash != ref[i].TraceHash {
						mism++
					}
				}
			}
			t.add(w, lin, n, wall, float64(n)/wall, float64(events)/wall, virt/wall, virt/wall*60/3600, mism)
			fmt.Printf("   workers=%2d lin=%-5v %6.0f runs/s  %5.1fM events/s  %8.0f virtual-s/s  %6.0f cluster-hours/min  mismatches=%d\n",
				w, lin, float64(n)/wall, float64(events)/wall/1e6, virt/wall, virt/wall*60/3600, mism)
		}
	}
	t.write()
}

// bugHunt: for every bug, run N swarm seeds and N' fixed-config seeds.
func bugHunt() {
	sum := newTable("bughunt.csv", "bug", "mode", "runs", "failures", "rate", "first_seed",
		"virtual_s_to_first", "median_detect_s", "detected_by", "lin_inconclusive", "aborted", "wall_s")
	fails := newTable("bughunt_failures.csv", "bug", "mode", "seed", "kind", "time_s",
		"nodes", "clients", "max_entries", "check_quorum", "lease_read", "snapshot_every",
		"drop", "dup", "slow", "partition_rate", "crash_rate", "crash_after_send", "clock_drift")
	for _, b := range bugsAndBaseline {
		for _, mode := range []string{"swarm", "fixed"} {
			n, mk := *nHunt, sim.SwarmConfig
			if mode == "fixed" {
				n, mk = *nFixed, sim.DefaultConfig
			}
			start := time.Now()
			rs := runMany(n, withBug(mk, b))
			wall := time.Since(start).Seconds()
			var nf, inconc, aborted int
			first := -1
			var virtToFirst float64
			var detect []float64
			kinds := map[string]int{}
			for i, r := range rs {
				if r.Lin == lincheck.Unknown {
					inconc++
				}
				if r.Stats.Aborted {
					aborted++
				}
				if first < 0 {
					virtToFirst += float64(r.EndTime) / 1e6
				}
				if r.Violation != nil {
					nf++
					if first < 0 {
						first = i + 1
					}
					kinds[r.Violation.Kind]++
					detect = append(detect, float64(r.Violation.Time)/1e6)
					if nf > 500 {
						continue // keep the CSV small: first 500 failing seeds per (bug, mode)
					}
					c := withBug(mk, b)(r.Seed)
					f := c.Faults
					fails.add(bugName(b), mode, r.Seed, r.Violation.Kind, float64(r.Violation.Time)/1e6,
						c.Nodes, c.Clients, c.MaxEntries, c.CheckQuorum, c.LeaseRead || b == sim.BugLeaseFromAck || b == sim.BugLeaseIgnoresDrift,
						c.SnapshotEvery, f.DropProb, f.DupProb, f.SlowProb, f.PartitionRate, f.CrashRate, f.CrashAfterSend, f.ClockDrift)
				}
			}
			var ks []string
			for k, v := range kinds {
				ks = append(ks, fmt.Sprintf("%s:%d", k, v))
			}
			slices.Sort(ks)
			firstS, vtf := "", ""
			if first > 0 {
				firstS, vtf = fmt.Sprint(first), fmt.Sprintf("%.3f", virtToFirst)
			}
			med := ""
			if len(detect) > 0 {
				med = fmt.Sprintf("%.3f", quantile(detect, 0.5))
			}
			sum.add(bugName(b), mode, n, nf, float64(nf)/float64(n), firstS, vtf, med, strings.Join(ks, " "), inconc, aborted, wall)
			fmt.Printf("   %-24s %-5s %6d runs  %6d fail (%7.3f%%)  first seed %6s  %s  [%.1fs]\n",
				bugName(b), mode, n, nf, 100*float64(nf)/float64(n), firstS, strings.Join(ks, " "), wall)
		}
	}
	sum.write()
	fails.write()
}

// minimize: for each bug, take the smallest failing swarm seed and find the
// shortest run duration that still fails (runs are prefix-deterministic, so
// a shorter run is an exact prefix of a longer one).
func minimize() {
	t := newTable("minimal_repro.csv", "bug", "seed", "kind", "min_duration_s", "events", "nodes", "clients", "detail")
	for _, b := range sim.AllBugs {
		var found *sim.Result
		const batch = 2000
		for lo := 0; lo < *nHunt && found == nil; lo += batch {
			rs := runMany(batch, func(s uint64) sim.Config {
				c := sim.SwarmConfig(s + uint64(lo))
				c.Bug = b
				return c
			})
			for i := range rs {
				if rs[i].Violation != nil {
					found = &rs[i]
					break
				}
			}
		}
		if found == nil {
			fmt.Printf("   %-24s not found in %d seeds\n", b, *nHunt)
			t.add(string(b), "", "", "", "", "", "", "not found")
			continue
		}
		cfg := sim.SwarmConfig(found.Seed)
		cfg.Bug = b
		dur := found.Violation.Time
		if found.Violation.Kind == "linearizability" {
			// Binary search the shortest failing prefix (10 ms resolution).
			lo, hi := sim.Time(0), cfg.Duration
			for hi-lo > 10*sim.Millisecond {
				mid := (lo + hi) / 2
				c := cfg
				c.Duration = mid
				if sim.Run(c).Violation != nil {
					hi = mid
				} else {
					lo = mid
				}
			}
			dur = hi
		}
		c := cfg
		c.Duration = dur
		r := sim.Run(c)
		if r.Violation == nil {
			panic(fmt.Sprintf("minimized run for %s seed %d does not reproduce", b, found.Seed))
		}
		t.add(string(b), found.Seed, r.Violation.Kind, float64(dur)/1e6, r.Stats.Events, cfg.Nodes, cfg.Clients, r.Violation.Detail)
		fmt.Printf("   %-24s seed %6d fails by t=%.3fs (%d events): %s\n", b, found.Seed, float64(dur)/1e6, r.Stats.Events, r.Violation)
	}
	t.write()
}

// ablation: detection rate of each bug when one fault class is disabled.
func ablation() {
	type abl struct {
		name string
		f    func(*sim.Faults)
	}
	abls := []abl{
		{"all faults", func(*sim.Faults) {}},
		{"no drops", func(f *sim.Faults) { f.DropProb = 0 }},
		{"no duplication", func(f *sim.Faults) { f.DupProb = 0 }},
		{"no delay spikes", func(f *sim.Faults) { f.SlowProb = 0 }},
		{"no partitions", func(f *sim.Faults) { f.PartitionRate = 0 }},
		{"no crashes", func(f *sim.Faults) { f.CrashRate = 0; f.CrashAfterSend = 0 }},
		{"no clock drift", func(f *sim.Faults) { f.ClockDrift = 0 }},
	}
	t := newTable("ablation.csv", "bug", "ablation", "runs", "failures", "rate")
	for _, b := range sim.AllBugs {
		fmt.Printf("   %-24s", b)
		for _, a := range abls {
			rs := runMany(*nAbl, func(s uint64) sim.Config {
				c := sim.SwarmConfig(s)
				c.Bug = b
				a.f(&c.Faults)
				return c
			})
			nf := 0
			for _, r := range rs {
				if r.Violation != nil {
					nf++
				}
			}
			t.add(string(b), a.name, *nAbl, nf, float64(nf)/float64(*nAbl))
			fmt.Printf(" %6.2f%%", 100*float64(nf)/float64(*nAbl))
		}
		fmt.Println()
	}
	t.write()
}

// leaseDrift: the lease-no-drift bug and the correct lease implementation
// under increasing clock-rate drift, in a partition-heavy environment.
func leaseDrift() {
	const n = 10000
	t := newTable("lease_drift.csv", "impl", "max_drift", "runs", "failures", "rate")
	for _, b := range []sim.Bug{sim.BugLeaseIgnoresDrift, sim.BugNone} {
		for _, d := range []float64{0, 0.1, 0.2, 0.3, 0.4} {
			rs := runMany(n, func(s uint64) sim.Config {
				c := sim.DefaultConfig(s)
				c.Bug = b
				c.LeaseRead = true
				c.Faults = sim.Faults{MinDelay: sim.Millisecond, MaxDelay: 2 * sim.Millisecond,
					PartitionRate: 3, PartitionMin: 200 * sim.Millisecond, PartitionMax: 400 * sim.Millisecond,
					ClockDrift: d}
				return c
			})
			nf := 0
			for _, r := range rs {
				if r.Violation != nil {
					nf++
				}
			}
			t.add(bugName(b), d, n, nf, float64(nf)/n)
			fmt.Printf("   %-18s drift ±%.0f%%: %4d / %d failing\n", bugName(b), 100*d, nf, n)
		}
	}
	t.write()
}

// election reproduces Figure 16 of the Raft paper: time to elect a new
// leader after the leader crashes, for different election timeout ranges.
func election() {
	t := newTable("election.csv", "panel", "range", "min_ms", "max_ms", "trial", "elect_ms", "terms")
	type rng struct{ lo, hi int }
	panels := map[string][]rng{
		"randomness": {{150, 150}, {150, 151}, {150, 155}, {150, 175}, {150, 200}, {150, 300}},
		"scale":      {{12, 24}, {25, 50}, {50, 100}, {100, 200}, {150, 300}},
	}
	for _, panel := range []string{"randomness", "scale"} {
		for _, r := range panels[panel] {
			res := make([][2]float64, *nElect)
			var next atomic.Int64
			var wg sync.WaitGroup
			for range *workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						i := int(next.Add(1)) - 1
						if i >= *nElect {
							return
						}
						res[i] = electionTrial(uint64(i+1), r.lo, r.hi)
					}
				}()
			}
			wg.Wait()
			var ms []float64
			for i, x := range res {
				t.add(panel, fmt.Sprintf("%d-%d", r.lo, r.hi), r.lo, r.hi, i+1, x[0], x[1])
				ms = append(ms, x[0])
			}
			fmt.Printf("   %-10s %3d-%3d ms: median %6.1f ms  p95 %6.1f ms  max %6.1f ms\n",
				panel, r.lo, r.hi, quantile(ms, 0.5), quantile(ms, 0.95), quantile(ms, 1))
		}
	}
	t.write()
}

func electionTrial(seed uint64, lo, hi int) [2]float64 {
	cfg := sim.Config{
		Seed:           seed,
		Nodes:          5,
		Keys:           1,
		Tick:           sim.Millisecond,
		ElectionTicks:  lo,
		ElectionJitter: hi - lo,
		HeartbeatTicks: max(1, lo/2),
		MaxEntries:     64,
		// Tiny clock drift (±0.1%) and timer jitter (±2% per 1 ms tick)
		// break the perfect symmetry of identical timeouts, as real
		// hardware does.
		Faults: sim.Faults{MinDelay: 1 * sim.Millisecond, MaxDelay: 5 * sim.Millisecond, ClockDrift: 0.001, TickJitter: 0.02},
	}
	var s *sim.Sim
	crashed := false
	var crashTerm uint64
	var newAt sim.Time = -1
	cfg.OnLeader = func(at sim.Time, node int, term uint64) {
		if crashed && term > crashTerm && newAt < 0 {
			newAt = at
			s.Stop()
		}
	}
	s = sim.New(cfg)
	r := rand.New(rand.NewPCG(seed, 77))
	// Wait for a stable leader (identical timeouts can split votes for a
	// while), then crash it at a uniformly random point in its heartbeat
	// interval.
	s.RunUntil(2 * sim.Second)
	for l, _ := s.Leader(); l < 0; l, _ = s.Leader() {
		if s.Now() > 1200*sim.Second {
			panic("no initial leader")
		}
		s.RunUntil(s.Now() + sim.Second)
	}
	s.RunUntil(s.Now() + sim.Time(r.IntN(cfg.HeartbeatTicks*1000)))
	l, term := s.Leader()
	if l < 0 {
		panic("no leader before crash")
	}
	crashAt := s.Now()
	crashed, crashTerm = true, term
	s.CrashNode(l)
	s.RunUntil(crashAt + 1200*sim.Second)
	if newAt < 0 {
		panic("no leader elected after crash")
	}
	_, nt := s.Leader()
	return [2]float64{float64(newAt-crashAt) / 1000, float64(nt - term)}
}

// availability: client-observed throughput and availability vs partition rate.
func availability() {
	const n = 30
	rates := []float64{0, 0.1, 0.25, 0.5, 1, 2, 4}
	type variant struct {
		name        string
		checkQuorum bool
		lease       bool
	}
	vs := []variant{
		{"ReadIndex", true, false},
		{"ReadIndex, no CheckQuorum", false, false},
		{"Lease reads", true, true},
	}
	t := newTable("availability.csv", "variant", "partition_rate", "seed", "ops_per_s", "availability",
		"p50_latency_ms", "p99_latency_ms", "p50_read_ms")
	for _, v := range vs {
		for _, rate := range rates {
			rs := runMany(n, func(s uint64) sim.Config {
				c := sim.DefaultConfig(s)
				c.CheckQuorum = v.checkQuorum
				c.LeaseRead = v.lease
				c.KeepLatencies = true
				c.CheckLinearizability = true
				f := sim.ChaosFaults()
				f.CrashRate = 0
				f.ClockDrift = 0.05
				f.PartitionRate = rate
				f.PartitionMin = 100 * sim.Millisecond
				f.PartitionMax = 1000 * sim.Millisecond
				c.Faults = f
				return c
			})
			var thr, av []float64
			for _, r := range rs {
				if r.Violation != nil {
					panic(fmt.Sprintf("violation in availability run: %v", r.Violation))
				}
				dur := float64(r.EndTime) / 1e6
				windows := int(r.EndTime / (100 * sim.Millisecond))
				hit := make([]bool, windows)
				for _, ct := range r.Completions {
					if w := int(ct / (100 * sim.Millisecond)); w < windows {
						hit[w] = true
					}
				}
				up := 0
				for _, h := range hit {
					if h {
						up++
					}
				}
				var lat, rl []float64
				for _, l := range r.Latencies {
					lat = append(lat, float64(l)/1000)
				}
				for _, l := range r.ReadLatencies {
					rl = append(rl, float64(l)/1000)
				}
				a := float64(up) / float64(windows)
				thr = append(thr, float64(len(r.Completions))/dur)
				av = append(av, a)
				t.add(v.name, rate, r.Seed, float64(len(r.Completions))/dur, a, quantile(lat, 0.5), quantile(lat, 0.99), quantile(rl, 0.5))
			}
			fmt.Printf("   %-26s %4.2f partitions/s: %6.0f ± %4.0f ops/s, availability %5.1f%%\n",
				v.name, rate, mean(thr), stddev(thr), 100*mean(av))
		}
	}
	t.write()
}
