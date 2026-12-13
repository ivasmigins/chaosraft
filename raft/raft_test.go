package raft

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

// cluster is a minimal synchronous test harness: messages are queued and
// delivered in FIFO order unless a link is cut.
type cluster struct {
	t        *testing.T
	nodes    []*Node
	stores   []*MemStorage
	cut      map[[2]int]bool
	down     []bool
	queue    []Message
	applied  [][]Entry
	reads    [][]ReadState
	snapshot []*Snapshot
	cfg      Config
}

func newCluster(t *testing.T, n int, mod func(*Config)) *cluster {
	c := &cluster{t: t, cut: map[[2]int]bool{}, down: make([]bool, n),
		applied: make([][]Entry, n), reads: make([][]ReadState, n), snapshot: make([]*Snapshot, n)}
	c.cfg = Config{Size: n, ElectionTicks: 10, ElectionJitter: 10, HeartbeatTicks: 2}
	if mod != nil {
		mod(&c.cfg)
	}
	for i := range n {
		c.stores = append(c.stores, NewMemStorage())
		c.nodes = append(c.nodes, nil)
		c.start(i)
	}
	return c
}

func (c *cluster) start(i int) {
	cfg := c.cfg
	cfg.ID = i
	cfg.Rand = rand.New(rand.NewPCG(uint64(i), 99))
	c.nodes[i] = NewNode(cfg, c.stores[i])
	c.down[i] = false
	c.drain(i)
}

func (c *cluster) crash(i int) {
	c.stores[i].Crash()
	c.down[i] = true
	c.applied[i] = nil
}

func (c *cluster) drain(i int) {
	rd := c.nodes[i].Ready()
	if rd.Snapshot != nil {
		s := *rd.Snapshot
		c.snapshot[i] = &s
	}
	c.applied[i] = append(c.applied[i], rd.CommittedEntries...)
	c.reads[i] = append(c.reads[i], rd.ReadStates...)
	c.queue = append(c.queue, rd.Messages...)
}

// deliver runs the network until quiescent.
func (c *cluster) deliver() {
	for steps := 0; len(c.queue) > 0; steps++ {
		if steps > 100000 {
			c.t.Fatal("network did not quiesce")
		}
		m := c.queue[0]
		c.queue = c.queue[1:]
		if c.down[m.To] || c.down[m.From] || c.cut[[2]int{m.From, m.To}] {
			continue
		}
		c.nodes[m.To].Step(m)
		c.drain(m.To)
	}
}

func (c *cluster) tick(n int) {
	for range n {
		for i, nd := range c.nodes {
			if !c.down[i] {
				nd.Tick()
				c.drain(i)
			}
		}
		c.deliver()
	}
}

func (c *cluster) leader() int {
	l := None
	var term uint64
	for i, nd := range c.nodes {
		if !c.down[i] && nd.IsLeader() && nd.Term() >= term {
			l, term = i, nd.Term()
		}
	}
	return l
}

func (c *cluster) waitLeader() int {
	for range 200 {
		if l := c.leader(); l != None {
			return l
		}
		c.tick(1)
	}
	c.t.Fatal("no leader elected")
	return None
}

func (c *cluster) isolate(i int) {
	for j := range c.nodes {
		if j != i {
			c.cut[[2]int{i, j}] = true
			c.cut[[2]int{j, i}] = true
		}
	}
}

func (c *cluster) heal() { c.cut = map[[2]int]bool{} }

func (c *cluster) propose(l int, s string) (uint64, uint64) {
	idx, term, ok := c.nodes[l].Propose([]byte(s))
	if !ok {
		c.t.Fatalf("propose on n%d failed", l)
	}
	c.drain(l)
	c.deliver()
	return idx, term
}

func data(es []Entry) []string {
	var out []string
	for _, e := range es {
		if e.Data != nil {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func TestSingleNodeElectsItselfAndCommits(t *testing.T) {
	c := newCluster(t, 1, nil)
	l := c.waitLeader()
	c.propose(l, "a")
	if got := data(c.applied[0]); fmt.Sprint(got) != "[a]" {
		t.Fatalf("applied %v", got)
	}
}

func TestElectionAndReplication(t *testing.T) {
	c := newCluster(t, 5, nil)
	l := c.waitLeader()
	for i := range 10 {
		c.propose(l, fmt.Sprint(i))
	}
	c.tick(5) // heartbeats carry the commit index to followers
	for i := range 5 {
		if got := len(data(c.applied[i])); got != 10 {
			t.Fatalf("n%d applied %d entries, want 10", i, got)
		}
	}
}

func TestAtMostOneLeaderPerTerm(t *testing.T) {
	for seed := range 50 {
		c := newCluster(t, 5, func(cfg *Config) { cfg.ElectionJitter = 1 })
		leaders := map[uint64]int{}
		r := rand.New(rand.NewPCG(uint64(seed), 7))
		for range 300 {
			if r.IntN(10) == 0 {
				c.heal()
				c.isolate(r.IntN(5))
			}
			c.tick(1)
			for i, nd := range c.nodes {
				if nd.IsLeader() {
					if p, ok := leaders[nd.Term()]; ok && p != i {
						t.Fatalf("seed %d: two leaders in term %d", seed, nd.Term())
					}
					leaders[nd.Term()] = i
				}
			}
		}
	}
}

func TestVoteRejectedForStaleLog(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.propose(l, "x")
	f := (l + 1) % 3
	n := c.nodes[f]
	stale := Message{Type: MsgVote, From: (l + 2) % 3, To: f, Term: n.Term() + 1, LogIndex: 0, LogTerm: 0}
	n.Step(stale)
	rd := n.Ready()
	if len(rd.Messages) != 1 || !rd.Messages[0].Reject {
		t.Fatalf("expected vote rejection, got %v", rd.Messages)
	}
}

func TestPartitionedLeaderCannotCommit(t *testing.T) {
	c := newCluster(t, 5, nil)
	old := c.waitLeader()
	c.isolate(old)
	idx, _, _ := c.nodes[old].Propose([]byte("lost"))
	c.drain(old)
	c.deliver()
	if c.nodes[old].Commit() >= idx {
		t.Fatal("isolated leader committed an entry")
	}
	// Majority elects a new leader and commits.
	var nl int
	for range 200 {
		c.tick(1)
		if nl = c.leader(); nl != None && nl != old {
			break
		}
	}
	if nl == old || nl == None {
		t.Fatal("majority did not elect new leader")
	}
	c.propose(nl, "kept")
	c.heal()
	c.tick(20)
	for i := range 5 {
		got := data(c.applied[i])
		for _, d := range got {
			if d == "lost" {
				t.Fatalf("n%d applied uncommitted entry", i)
			}
		}
	}
	// The old leader's conflicting entry has been overwritten.
	if c.nodes[old].IsLeader() {
		t.Fatal("old leader still leading after heal")
	}
	if got := data(c.applied[old]); len(got) == 0 || got[len(got)-1] != "kept" {
		t.Fatalf("old leader applied %v, want ... kept", got)
	}
}

func TestConflictingSuffixIsTruncated(t *testing.T) {
	st := NewMemStorage()
	n := NewNode(Config{ID: 1, Size: 3, ElectionTicks: 10, HeartbeatTicks: 1}, st)
	// Old leader (term 1) replicates three entries.
	n.Step(Message{Type: MsgApp, From: 0, To: 1, Term: 1, Entries: []Entry{
		{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1, Data: []byte("b")}, {Index: 3, Term: 1, Data: []byte("c")}}})
	n.Ready()
	// New leader (term 2) has a different entry at index 2.
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1, Entries: []Entry{
		{Index: 2, Term: 2, Data: []byte("B")}}, Commit: 2})
	rd := n.Ready()
	if n.LastIndex() != 2 {
		t.Fatalf("last index %d, want 2 (suffix not truncated)", n.LastIndex())
	}
	if got := data(rd.CommittedEntries); fmt.Sprint(got) != "[a B]" {
		t.Fatalf("committed %v", got)
	}
	// A stale, reordered AppendEntries from the same leader must not
	// truncate entries that already match.
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1, Entries: []Entry{
		{Index: 2, Term: 2, Data: []byte("B")}, {Index: 3, Term: 2, Data: []byte("C")}}, Commit: 2})
	n.Ready()
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1, Entries: []Entry{
		{Index: 2, Term: 2, Data: []byte("B")}}, Commit: 2})
	n.Ready()
	if n.LastIndex() != 3 {
		t.Fatalf("stale AppendEntries truncated the log to %d", n.LastIndex())
	}
}

func TestUnconditionalTruncateBugDropsEntries(t *testing.T) {
	n := NewNode(Config{ID: 1, Size: 3, ElectionTicks: 10, HeartbeatTicks: 1,
		Bugs: Bugs{UnconditionalTruncate: true}}, NewMemStorage())
	n.Step(Message{Type: MsgApp, From: 0, To: 1, Term: 1, Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}})
	n.Ready()
	n.Step(Message{Type: MsgApp, From: 0, To: 1, Term: 1, Entries: []Entry{{Index: 1, Term: 1}}})
	n.Ready()
	if n.LastIndex() != 1 {
		t.Fatalf("expected buggy truncation to index 1, got %d", n.LastIndex())
	}
}

func TestPersistenceAcrossCrash(t *testing.T) {
	st := NewMemStorage()
	cfg := Config{ID: 1, Size: 3, ElectionTicks: 10, HeartbeatTicks: 1}
	n := NewNode(cfg, st)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5, LogIndex: 0, LogTerm: 0})
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 5, Entries: []Entry{{Index: 1, Term: 5, Data: []byte("a")}}})
	n.Ready() // syncs
	st.Crash()
	r := NewNode(cfg, st)
	if r.Term() != 5 || r.vote != 2 || r.LastIndex() != 1 {
		t.Fatalf("restored term=%d vote=%d last=%d", r.Term(), r.vote, r.LastIndex())
	}
	// A second candidate in the same term must not get our vote.
	r.Step(Message{Type: MsgVote, From: 0, To: 1, Term: 5, LogIndex: 9, LogTerm: 5})
	if rd := r.Ready(); !rd.Messages[0].Reject {
		t.Fatal("restarted node voted twice in term 5")
	}
}

func TestUnsyncedWritesAreLost(t *testing.T) {
	st := NewMemStorage()
	st.SetHardState(HardState{Term: 3, Vote: 1})
	st.Crash()
	hs, _, _ := st.InitialState()
	if hs.Term != 0 {
		t.Fatal("unsynced hard state survived crash")
	}
	st.SetHardState(HardState{Term: 3, Vote: 1})
	st.Sync()
	st.Crash()
	if hs, _, _ = st.InitialState(); hs.Term != 3 {
		t.Fatal("synced hard state lost")
	}
}

func TestVoteNotPersistedBug(t *testing.T) {
	st := NewMemStorage()
	cfg := Config{ID: 1, Size: 3, ElectionTicks: 10, HeartbeatTicks: 1, Bugs: Bugs{VoteNotPersisted: true}}
	n := NewNode(cfg, st)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5})
	n.Ready()
	st.Crash()
	r := NewNode(cfg, st)
	r.Step(Message{Type: MsgVote, From: 0, To: 1, Term: 5})
	if rd := r.Ready(); rd.Messages[0].Reject {
		t.Fatal("bug flag had no effect")
	}
}

func TestSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	lag := (l + 1) % 3
	c.crash(lag)
	for i := range 20 {
		c.propose(l, fmt.Sprint(i))
	}
	c.tick(3)
	// Compact the leader's log past everything the lagging node has.
	ld := c.nodes[l]
	ld.Compact(ld.Commit(), []byte("snapshot-state"))
	c.drain(l)
	if ld.SnapshotIndex() == 0 {
		t.Fatal("compaction did not happen")
	}
	c.start(lag)
	c.tick(10)
	if c.snapshot[lag] == nil || string(c.snapshot[lag].Data) != "snapshot-state" {
		t.Fatal("lagging follower did not receive the snapshot")
	}
	idx, _ := c.propose(l, "after")
	c.tick(5)
	if c.nodes[lag].Commit() < idx {
		t.Fatalf("follower commit %d < %d after snapshot", c.nodes[lag].Commit(), idx)
	}
	// Restart from storage: snapshot is reloaded.
	c.crash(lag)
	c.start(lag)
	if c.snapshot[lag] == nil || c.nodes[lag].SnapshotIndex() == 0 {
		t.Fatal("snapshot not recovered from storage")
	}
}

func TestReadIndexNeedsQuorum(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.propose(l, "a")
	c.nodes[l].ReadIndex(42)
	c.drain(l)
	c.deliver()
	if len(c.reads[l]) != 1 || c.reads[l][0].Ctx != 42 {
		t.Fatalf("read not confirmed: %v", c.reads[l])
	}
	// An isolated leader can never confirm a read.
	c.isolate(l)
	c.nodes[l].ReadIndex(43)
	c.drain(l)
	c.tick(3)
	if len(c.reads[l]) != 1 {
		t.Fatal("isolated leader served a ReadIndex read")
	}
}

func TestCheckQuorumStepsDown(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.CheckQuorum = true })
	l := c.waitLeader()
	c.isolate(l)
	c.tick(25)
	if c.nodes[l].IsLeader() {
		t.Fatal("isolated leader did not step down")
	}
}

func TestLeaseReadServedLocallyWhileFresh(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.CheckQuorum = true; cfg.LeaseRead = true; cfg.MaxClockDrift = 0.1 })
	l := c.waitLeader()
	c.propose(l, "a")
	c.tick(2) // heartbeat round acked by a quorum establishes the lease
	before := len(c.queue)
	c.nodes[l].ReadIndex(7)
	rd := c.nodes[l].Ready()
	if len(rd.ReadStates) != 1 || len(rd.Messages) != 0 || before != 0 {
		t.Fatalf("lease read not served locally: reads=%v msgs=%d", rd.ReadStates, len(rd.Messages))
	}
}

func TestLogCompactionKeepsSuffix(t *testing.T) {
	l := raftLog{}
	for i := uint64(1); i <= 10; i++ {
		l.append(Entry{Index: i, Term: 1 + i/5})
	}
	l.compact(4, 1)
	if l.lastIndex() != 10 || l.snapIndex != 4 {
		t.Fatalf("bad compaction: last=%d snap=%d", l.lastIndex(), l.snapIndex)
	}
	if tm, ok := l.term(5); !ok || tm != 2 {
		t.Fatalf("term(5)=%d,%v", tm, ok)
	}
	if _, ok := l.term(3); ok {
		t.Fatal("compacted entry still visible")
	}
	s := l.slice(5, 7)
	l.truncateFrom(6)
	l.append(Entry{Index: 6, Term: 9})
	if s[1].Term != 2 {
		t.Fatal("truncate+append mutated a previously returned slice")
	}
}
