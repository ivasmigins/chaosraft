// Package sim is a deterministic discrete-event simulator for a Raft-backed
// key-value cluster, in the style of FoundationDB's simulation testing.
//
// Everything that could introduce nondeterminism — time, randomness, message
// delivery order, crashes, partitions, clock rates — is owned by a single
// event loop driven by one seeded PRNG. The same seed therefore replays the
// exact same execution, which turns any failure into a one-line reproducer.
package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/ivasmigins/chaosraft/kv"
	"github.com/ivasmigins/chaosraft/lincheck"
	"github.com/ivasmigins/chaosraft/raft"
)

type evKind uint8

const (
	evTick evKind = iota
	evRaftMsg
	evClientReq
	evClientResp
	evClientNext
	evClientRetry
	evClientTimeout
	evCrash
	evCrashNode // targeted crash of one incarnation (inc)
	evRestart
	evPartition
	evHeal
)

type clientReq struct {
	client int
	cmd    kv.Command
}

type clientResp struct {
	from  int
	seq   uint64
	ok    bool
	value string
	hint  int
}

type event struct {
	at   Time
	seq  uint64
	kind evKind
	node int    // server or client index
	inc  uint64 // incarnation / attempt
	msg  raft.Message
	req  clientReq
	resp clientResp
}

type pendingWrite struct {
	client int
	seq    uint64
	term   uint64
}

type pendingRead struct {
	ctx    uint64
	client int
	seq    uint64
	key    string
	index  uint64
	ready  bool
}

type server struct {
	id        int
	up        bool
	inc       uint64
	period    Time // tick period in virtual time (models clock rate)
	storage   *raft.MemStorage
	node      *raft.Node
	kv        *kv.Store
	applied   uint64
	wasLeader bool
	pendingW  map[uint64]pendingWrite
	pendingR  []pendingRead
	readCtx   uint64
}

type client struct {
	id      int
	seq     uint64
	busy    bool
	cmd     kv.Command
	attempt uint64
	guess   int
	hist    int // index of the in-flight op in Sim.hist
	invoked Time
}

// Violation describes the first safety violation found in a run.
type Violation struct {
	Time   Time
	Kind   string // election-safety | state-machine-safety | linearizability
	Detail string
}

func (v *Violation) String() string {
	return fmt.Sprintf("%s at t=%.6fs: %s", v.Kind, float64(v.Time)/1e6, v.Detail)
}

// Stats summarizes a run.
type Stats struct {
	Events       uint64
	MsgsSent     uint64
	MsgsDropped  uint64
	Elections    uint64 // times any node became leader
	MaxTerm      uint64
	Crashes      uint64
	Partitions   uint64
	OpsCompleted uint64
	OpsPending   uint64
	Snapshots    uint64
	Aborted      bool // hit MaxEvents
}

// Result of a run.
type Result struct {
	Seed      uint64
	Bug       Bug
	Violation *Violation
	Lin       lincheck.Result
	LinSteps  int
	TraceHash uint64
	EndTime   Time
	Stats     Stats
	// Completion times and latencies of client operations (µs).
	Completions   []Time
	Latencies     []Time
	ReadLatencies []Time
	History       []lincheck.KVOp
}

// Sim is one simulated cluster.
type Sim struct {
	cfg     Config
	rng     *rand.Rand
	now     Time
	seq     uint64
	q       eventHeap
	servers []*server
	clients []*client
	blocked [][]bool
	slowLnk [][]Time // extra delay bound per directed link (gray failure)

	hist    []lincheck.KVOp
	histSeq int64

	leaderOf  map[uint64]int
	maxLeader uint64 // highest term in which any node became leader
	appliedAt []appliedRec

	free      []*event // recycled events (reduces GC pressure)
	hash      uint64
	stats     Stats
	violation *Violation
	stop      bool

	completions []Time
	latencies   []Time
	readLat     []Time
}

type appliedRec struct {
	term uint64
	hash uint64
	node int
}

// New builds a simulation from cfg.
func New(cfg Config) *Sim {
	if cfg.Bug == BugLeaseIgnoresDrift || cfg.Bug == BugLeaseFromAck {
		cfg.LeaseRead = true
	}
	if cfg.LeaseRead {
		cfg.CheckQuorum = true
	}
	s := &Sim{
		cfg:      cfg,
		rng:      rand.New(rand.NewPCG(cfg.Seed, 0x9e3779b97f4a7c15)),
		leaderOf: map[uint64]int{},
		hash:     14695981039346656037,
	}
	s.blocked = make([][]bool, cfg.Nodes)
	s.slowLnk = make([][]Time, cfg.Nodes)
	for i := range s.blocked {
		s.blocked[i] = make([]bool, cfg.Nodes)
		s.slowLnk[i] = make([]Time, cfg.Nodes)
	}
	for i := range cfg.Nodes {
		rate := 1.0
		if d := cfg.Faults.ClockDrift; d > 0 {
			rate = 1 + d*(2*s.rng.Float64()-1)
		}
		sv := &server{
			id:      i,
			period:  Time(math.Round(float64(cfg.Tick) / rate)),
			storage: raft.NewMemStorage(),
		}
		s.servers = append(s.servers, sv)
		s.startServer(sv)
	}
	for i := range cfg.Clients {
		c := &client{id: i, guess: s.rng.IntN(cfg.Nodes)}
		s.clients = append(s.clients, c)
		s.schedule(s.ev(event{at: s.rng.Int64N(int64(10 * Millisecond)), kind: evClientNext, node: i}))
	}
	if cfg.Faults.CrashRate > 0 {
		s.schedule(s.ev(event{at: s.expDelay(cfg.Faults.CrashRate), kind: evCrash}))
	}
	if cfg.Faults.PartitionRate > 0 {
		s.schedule(s.ev(event{at: s.expDelay(cfg.Faults.PartitionRate), kind: evPartition}))
	}
	return s
}

// Run executes the whole simulation and checks the resulting history.
func Run(cfg Config) Result {
	s := New(cfg)
	s.RunUntil(cfg.Duration)
	return s.Finish()
}

// Now returns the current virtual time.
func (s *Sim) Now() Time { return s.now }

// Stop makes RunUntil return after the current event.
func (s *Sim) Stop() { s.stop = true }

// Violation returns the first invariant violation, if any.
func (s *Sim) Violation() *Violation { return s.violation }

// RunUntil processes events up to and including virtual time t.
func (s *Sim) RunUntil(t Time) {
	s.stop = false
	for len(s.q) > 0 && !s.stop && s.violation == nil {
		if s.q[0].at > t {
			break
		}
		if s.cfg.MaxEvents > 0 && s.stats.Events >= s.cfg.MaxEvents {
			s.stats.Aborted = true
			break
		}
		e := s.q.pop()
		s.now = e.at
		s.stats.Events++
		s.mix(uint64(e.at), uint64(e.kind), uint64(e.node), e.inc)
		s.dispatch(e)
		*e = event{}
		s.free = append(s.free, e)
	}
	if s.now < t && s.violation == nil && !s.stop && !s.stats.Aborted {
		s.now = t
	}
}

// Finish ends the run: pending operations become unknown-outcome, and the
// history is checked for linearizability.
func (s *Sim) Finish() Result {
	res := Result{
		Seed:          s.cfg.Seed,
		Bug:           s.cfg.Bug,
		EndTime:       s.now,
		Completions:   s.completions,
		Latencies:     s.latencies,
		ReadLatencies: s.readLat,
	}
	for _, sv := range s.servers {
		if sv.node != nil && sv.node.Term() > s.stats.MaxTerm {
			s.stats.MaxTerm = sv.node.Term()
		}
	}
	// Drop pending reads (no effect); pending writes keep Return = Pending.
	hist := s.hist[:0:0]
	for _, op := range s.hist {
		if op.Return == lincheck.Pending {
			s.stats.OpsPending++
			if op.Input.Op == uint8(kv.OpGet) {
				continue
			}
		}
		hist = append(hist, op)
	}
	if s.violation == nil && s.cfg.CheckLinearizability {
		rep := lincheck.Check(lincheck.KVModel, hist, s.cfg.LinBudget)
		res.Lin, res.LinSteps = rep.Result, rep.Steps
		if rep.Result == lincheck.Illegal {
			s.violation = &Violation{
				Time:   s.now,
				Kind:   "linearizability",
				Detail: fmt.Sprintf("history of key %q (%d ops) is not linearizable", rep.Failing[0].Input.Key, len(rep.Failing)),
			}
		}
	}
	if s.cfg.KeepHistory {
		res.History = hist
	}
	res.Violation = s.violation
	res.Stats = s.stats
	res.TraceHash = s.hash
	return res
}

// --- Event loop ------------------------------------------------------------

// newEvent returns a zeroed event, recycled when possible.
func (s *Sim) newEvent() *event {
	if n := len(s.free); n > 0 {
		e := s.free[n-1]
		s.free = s.free[:n-1]
		return e
	}
	return &event{}
}

func (s *Sim) ev(v event) *event {
	e := s.newEvent()
	*e = v
	return e
}

func (s *Sim) schedule(e *event) {
	s.seq++
	e.seq = s.seq
	s.q.push(e)
}

func (s *Sim) expDelay(rate float64) Time {
	return s.now + Time(s.rng.ExpFloat64()/rate*float64(Second))
}

func (s *Sim) uniform(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + s.rng.Int64N(int64(hi-lo+1))
}

func (s *Sim) mix(vs ...uint64) {
	h := s.hash
	for _, v := range vs {
		h ^= v
		h *= 1099511628211
	}
	s.hash = h
}

func (s *Sim) tracef(format string, args ...any) {
	if s.cfg.Trace != nil {
		fmt.Fprintf(s.cfg.Trace, "%10.6fs  %s\n", float64(s.now)/1e6, fmt.Sprintf(format, args...))
	}
}

func (s *Sim) dispatch(e *event) {
	switch e.kind {
	case evTick:
		sv := s.servers[e.node]
		if !sv.up || sv.inc != e.inc {
			return
		}
		sv.node.Tick()
		s.process(sv)
		next := sv.period
		if j := s.cfg.Faults.TickJitter; j > 0 {
			next += Time(float64(sv.period) * j * (2*s.rng.Float64() - 1))
		}
		s.schedule(s.ev(event{at: s.now + next, kind: evTick, node: sv.id, inc: sv.inc}))
	case evRaftMsg:
		sv := s.servers[e.node]
		if !sv.up {
			return
		}
		m := e.msg
		s.mix(uint64(m.Type), uint64(m.From), m.Term, m.LogIndex, uint64(len(m.Entries)), m.Commit, m.MatchIndex)
		sv.node.Step(m)
		s.process(sv)
	case evClientReq:
		sv := s.servers[e.node]
		if !sv.up {
			return
		}
		s.handleClientReq(sv, e.req)
	case evClientResp:
		s.handleClientResp(s.clients[e.node], e.resp)
	case evClientNext:
		s.clientNext(s.clients[e.node])
	case evClientRetry:
		c := s.clients[e.node]
		if c.busy && c.attempt == e.inc {
			s.clientSend(c)
		}
	case evClientTimeout:
		c := s.clients[e.node]
		if c.busy && c.attempt == e.inc {
			c.guess = (c.guess + 1) % s.cfg.Nodes
			s.clientSend(c)
		}
	case evCrash:
		s.crashRandom()
		s.schedule(s.ev(event{at: s.expDelay(s.cfg.Faults.CrashRate), kind: evCrash}))
	case evCrashNode:
		if sv := s.servers[e.node]; sv.up && sv.inc == e.inc {
			s.CrashNode(e.node)
			s.schedule(s.ev(event{at: s.now + s.uniform(s.cfg.Faults.DownMin, s.cfg.Faults.DownMax), kind: evRestart, node: e.node}))
		}
	case evRestart:
		s.RestartNode(e.node)
	case evPartition:
		s.partition()
		s.schedule(s.ev(event{at: s.now + s.uniform(s.cfg.Faults.PartitionMin, s.cfg.Faults.PartitionMax), kind: evHeal}))
	case evHeal:
		for i := range s.blocked {
			clear(s.blocked[i])
			clear(s.slowLnk[i])
		}
		s.tracef("partition healed")
		s.schedule(s.ev(event{at: s.expDelay(s.cfg.Faults.PartitionRate), kind: evPartition}))
	}
}

// --- Servers -----------------------------------------------------------------

func (s *Sim) startServer(sv *server) {
	sv.up = true
	sv.inc++
	sv.kv = kv.New()
	sv.kv.NoDedup = s.cfg.Bug == BugNoDedup
	sv.kv.SnapshotDropsSessions = s.cfg.Bug == BugSnapshotDropsSessions
	sv.applied = 0
	sv.wasLeader = false
	sv.pendingW = map[uint64]pendingWrite{}
	sv.pendingR = nil
	sv.node = raft.NewNode(raft.Config{
		ID:               sv.id,
		Size:             s.cfg.Nodes,
		ElectionTicks:    s.cfg.ElectionTicks,
		ElectionJitter:   s.cfg.ElectionJitter,
		HeartbeatTicks:   s.cfg.HeartbeatTicks,
		MaxEntriesPerMsg: s.cfg.MaxEntries,
		CheckQuorum:      s.cfg.CheckQuorum,
		LeaseRead:        s.cfg.LeaseRead,
		MaxClockDrift:    s.cfg.Faults.ClockDrift,
		Rand:             rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		Bugs:             s.cfg.raftBugs(),
	}, sv.storage)
	s.process(sv)
	// Random phase so that node clocks are not aligned.
	s.schedule(s.ev(event{at: s.now + s.uniform(1, sv.period), kind: evTick, node: sv.id, inc: sv.inc}))
}

// CrashNode crashes a server: volatile state and unsynced writes are lost.
func (s *Sim) CrashNode(id int) {
	sv := s.servers[id]
	if !sv.up {
		return
	}
	s.stats.Crashes++
	s.tracef("CRASH n%d (term %d, %s, %d unsynced writes lost)", id, sv.node.Term(), sv.node.Role(), sv.storage.Unsynced())
	sv.up = false
	sv.inc++
	sv.storage.Crash()
	sv.node = nil
	sv.kv = nil
	sv.pendingW = nil
	sv.pendingR = nil
}

// RestartNode restarts a crashed server from its durable state.
func (s *Sim) RestartNode(id int) {
	if sv := s.servers[id]; !sv.up {
		s.startServer(sv)
		s.tracef("RESTART n%d", id)
	}
}

// Leader returns the leader with the highest term among live nodes.
func (s *Sim) Leader() (id int, term uint64) {
	id = raft.None
	for _, sv := range s.servers {
		if sv.up && sv.node.IsLeader() && sv.node.Term() >= term {
			id, term = sv.id, sv.node.Term()
		}
	}
	return id, term
}

func (s *Sim) crashRandom() {
	var up []int
	for _, sv := range s.servers {
		if sv.up {
			up = append(up, sv.id)
		}
	}
	if len(up) == 0 {
		return
	}
	id := up[s.rng.IntN(len(up))]
	s.CrashNode(id)
	s.schedule(s.ev(event{at: s.now + s.uniform(s.cfg.Faults.DownMin, s.cfg.Faults.DownMax), kind: evRestart, node: id}))
}

func (s *Sim) partition() {
	n := s.cfg.Nodes
	s.stats.Partitions++
	perm := s.rng.Perm(n)
	k := 1 + s.rng.IntN(n/2) // minority side size
	side := make([]bool, n)
	for _, i := range perm[:k] {
		side[i] = true
	}
	switch s.rng.IntN(4) {
	case 0: // symmetric split
		for i := range n {
			for j := range n {
				s.blocked[i][j] = side[i] != side[j]
			}
		}
		s.tracef("PARTITION symmetric %v", sideList(side))
	case 1: // asymmetric: the minority can receive but not send (or vice versa)
		out := s.rng.IntN(2) == 0
		for i := range n {
			for j := range n {
				s.blocked[i][j] = side[i] != side[j] && side[i] == out
			}
		}
		if out {
			s.tracef("PARTITION one-way: %v cannot send to the rest", sideList(side))
		} else {
			s.tracef("PARTITION one-way: %v cannot receive from the rest", sideList(side))
		}
	case 2: // random directed link failures
		for i := range n {
			for j := range n {
				s.blocked[i][j] = i != j && s.rng.Float64() < 0.3
			}
		}
		s.tracef("PARTITION random directed links")
	default: // gray failure: random directed links become very slow, plus
		// the minority side cannot send to the rest.
		for i := range n {
			for j := range n {
				s.blocked[i][j] = side[i] && !side[j]
				if i != j && s.rng.IntN(2) == 0 {
					s.slowLnk[i][j] = s.uniform(50*Millisecond, 500*Millisecond)
				}
			}
		}
		s.tracef("PARTITION gray: %v cannot send, random links slow", sideList(side))
	}
}

func sideList(side []bool) []int {
	var out []int
	for i, b := range side {
		if b {
			out = append(out, i)
		}
	}
	return out
}

// --- Network -----------------------------------------------------------------

// transmit schedules delivery of e from endpoint 'from' through the faulty
// network. Server-to-server links can be partitioned; all links can drop,
// duplicate and delay (reorder) messages.
func (s *Sim) transmit(from int, serverLink bool, to int, e *event) {
	s.stats.MsgsSent++
	f := &s.cfg.Faults
	if (serverLink && s.blocked[from][to]) || (f.DropProb > 0 && s.rng.Float64() < f.DropProb) {
		s.stats.MsgsDropped++
		*e = event{}
		s.free = append(s.free, e)
		return
	}
	copies := 1
	if f.DupProb > 0 && s.rng.Float64() < f.DupProb {
		copies = 2
	}
	for c := range copies {
		d := s.uniform(f.MinDelay, f.MaxDelay)
		if f.SlowProb > 0 && s.rng.Float64() < f.SlowProb {
			d += s.uniform(0, f.SlowMaxDelay)
		}
		if serverLink && s.slowLnk[from][to] > 0 {
			d += s.uniform(0, s.slowLnk[from][to])
		}
		ev := e
		if c > 0 {
			ev = s.ev(*e)
		}
		ev.at = s.now + d
		s.schedule(ev)
	}
}

func (s *Sim) sendRaft(m raft.Message) {
	s.transmit(m.From, true, m.To, s.ev(event{kind: evRaftMsg, node: m.To, msg: m}))
}

func (s *Sim) reply(sv *server, client int, r clientResp) {
	r.from = sv.id
	s.transmit(sv.id, false, client, s.ev(event{kind: evClientResp, node: client, resp: r}))
}

// --- Server logic ------------------------------------------------------------

func (s *Sim) handleClientReq(sv *server, req clientReq) {
	n := sv.node
	if !n.IsLeader() {
		s.reply(sv, req.client, clientResp{seq: req.cmd.Seq, hint: n.Leader()})
		return
	}
	if req.cmd.Op == kv.OpGet {
		if s.cfg.Bug == BugStaleRead {
			s.reply(sv, req.client, clientResp{seq: req.cmd.Seq, ok: true, value: sv.kv.Get(req.cmd.Key)})
			return
		}
		sv.readCtx++
		sv.pendingR = append(sv.pendingR, pendingRead{ctx: sv.readCtx, client: req.client, seq: req.cmd.Seq, key: req.cmd.Key})
		n.ReadIndex(sv.readCtx)
		s.process(sv)
		return
	}
	idx, term, _ := n.Propose(req.cmd.Encode())
	sv.pendingW[idx] = pendingWrite{client: req.client, seq: req.cmd.Seq, term: term}
	s.process(sv)
}

// process drains the node's Ready: install snapshots, apply committed
// entries, answer clients, send messages and check invariants.
func (s *Sim) process(sv *server) {
	rd := sv.node.Ready()
	if rd.Snapshot != nil {
		if err := sv.kv.Restore(rd.Snapshot.Data); err != nil {
			panic(err)
		}
		sv.applied = rd.Snapshot.Index
	}
	for _, e := range rd.CommittedEntries {
		s.checkApply(sv.id, e)
		if e.Data != nil {
			cmd, err := kv.DecodeCommand(e.Data)
			if err != nil {
				panic(err)
			}
			sv.kv.Apply(cmd)
		}
		sv.applied = e.Index
		if pw, ok := sv.pendingW[e.Index]; ok {
			delete(sv.pendingW, e.Index)
			s.reply(sv, pw.client, clientResp{seq: pw.seq, ok: pw.term == e.Term, hint: raft.None})
		}
	}
	for _, rs := range rd.ReadStates {
		for i := range sv.pendingR {
			if sv.pendingR[i].ctx == rs.Ctx {
				sv.pendingR[i].index, sv.pendingR[i].ready = rs.Index, true
			}
		}
	}
	if len(sv.pendingR) > 0 {
		kept := sv.pendingR[:0]
		for _, r := range sv.pendingR {
			if r.ready && r.index <= sv.applied {
				s.reply(sv, r.client, clientResp{seq: r.seq, ok: true, value: sv.kv.Get(r.key)})
			} else {
				kept = append(kept, r)
			}
		}
		sv.pendingR = kept
	}
	for _, m := range rd.Messages {
		s.sendRaft(m)
	}
	if p := s.cfg.Faults.CrashAfterSend; p > 0 && len(rd.Messages) > 0 && s.rng.Float64() < p {
		// Crash right after this node replied: the moment at which
		// missing or late fsyncs become visible.
		s.schedule(s.ev(event{at: s.now, kind: evCrashNode, node: sv.id, inc: sv.inc}))
	}

	isLeader := sv.node.IsLeader()
	if isLeader && !sv.wasLeader {
		s.onLeader(sv)
	}
	if !isLeader && sv.wasLeader {
		s.failPending(sv)
	}
	sv.wasLeader = isLeader
	if isLeader && s.cfg.LeaseRead && sv.node.Term() < s.maxLeader && sv.node.HasLease() {
		s.leaseViolation(sv)
	}

	if s.cfg.SnapshotEvery > 0 && sv.applied >= sv.node.SnapshotIndex()+s.cfg.SnapshotEvery {
		sv.node.Compact(sv.applied, sv.kv.Snapshot())
		s.stats.Snapshots++
	}
}

func (s *Sim) failPending(sv *server) {
	idx := make([]uint64, 0, len(sv.pendingW))
	for i := range sv.pendingW {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	for _, i := range idx {
		pw := sv.pendingW[i]
		s.reply(sv, pw.client, clientResp{seq: pw.seq, hint: sv.node.Leader()})
	}
	clear(sv.pendingW)
	for _, r := range sv.pendingR {
		s.reply(sv, r.client, clientResp{seq: r.seq, hint: sv.node.Leader()})
	}
	sv.pendingR = nil
}

// --- Invariants --------------------------------------------------------------

func (s *Sim) onLeader(sv *server) {
	term := sv.node.Term()
	s.stats.Elections++
	s.tracef("n%d became LEADER for term %d (last index %d)", sv.id, term, sv.node.LastIndex())
	if s.cfg.OnLeader != nil {
		s.cfg.OnLeader(s.now, sv.id, term)
	}
	if prev, ok := s.leaderOf[term]; ok && prev != sv.id {
		s.fail("election-safety", fmt.Sprintf("n%d and n%d are both leader in term %d", prev, sv.id, term))
		return
	}
	s.leaderOf[term] = sv.id
	s.maxLeader = max(s.maxLeader, term)
	if s.cfg.LeaseRead {
		for _, o := range s.servers {
			if o.up && o.node.Term() < term && o.node.HasLease() {
				s.leaseViolation(o)
			}
		}
	}
}

// leaseViolation: a deposed leader still believes it holds a read lease
// after a newer leader was elected, so it could serve stale reads.
func (s *Sim) leaseViolation(sv *server) {
	s.fail("lease-safety", fmt.Sprintf("n%d (term %d) holds a read lease although a leader for term %d exists",
		sv.id, sv.node.Term(), s.maxLeader))
}

func (s *Sim) checkApply(node int, e raft.Entry) {
	h := uint64(14695981039346656037)
	for _, b := range e.Data {
		h = (h ^ uint64(b)) * 1099511628211
	}
	for uint64(len(s.appliedAt)) < e.Index {
		s.appliedAt = append(s.appliedAt, appliedRec{node: -1})
	}
	rec := &s.appliedAt[e.Index-1]
	if rec.node < 0 {
		*rec = appliedRec{term: e.Term, hash: h, node: node}
		return
	}
	if rec.term != e.Term || rec.hash != h {
		s.fail("state-machine-safety", fmt.Sprintf("n%d applied entry %d from term %d, but n%d applied a different entry (term %d) at that index",
			node, e.Index, e.Term, rec.node, rec.term))
	}
}

func (s *Sim) fail(kind, detail string) {
	if s.violation == nil {
		s.violation = &Violation{Time: s.now, Kind: kind, Detail: detail}
		s.tracef("VIOLATION %s: %s", kind, detail)
	}
}

// --- Clients -----------------------------------------------------------------

func (s *Sim) clientNext(c *client) {
	c.seq++
	key := fmt.Sprintf("k%d", s.rng.IntN(s.cfg.Keys))
	cmd := kv.Command{Client: uint64(c.id + 1), Seq: c.seq, Key: key}
	switch r := s.rng.IntN(10); {
	case r < 4:
		cmd.Op = kv.OpGet
	case r < 6:
		cmd.Op = kv.OpPut
		cmd.Value = fmt.Sprintf("%d.%d;", c.id, c.seq)
	default:
		cmd.Op = kv.OpAppend
		cmd.Value = fmt.Sprintf("%d.%d;", c.id, c.seq)
	}
	c.cmd = cmd
	c.busy = true
	c.invoked = s.now
	s.histSeq++
	c.hist = len(s.hist)
	s.hist = append(s.hist, lincheck.KVOp{
		Client: c.id,
		Input:  lincheck.KVInput{Op: uint8(cmd.Op), Key: cmd.Key, Value: cmd.Value},
		Call:   s.histSeq,
		Return: lincheck.Pending,
	})
	s.clientSend(c)
}

func (s *Sim) clientSend(c *client) {
	c.attempt++
	n := s.cfg.Nodes
	s.transmit(n+c.id, false, c.guess, s.ev(event{kind: evClientReq, node: c.guess, req: clientReq{client: c.id, cmd: c.cmd}}))
	s.schedule(s.ev(event{at: s.now + s.cfg.ClientTimeout, kind: evClientTimeout, node: c.id, inc: c.attempt}))
}

func (s *Sim) handleClientResp(c *client, r clientResp) {
	if !c.busy || r.seq != c.seq {
		return
	}
	if !r.ok {
		c.attempt++ // cancel the pending timeout
		backoff := Time(0)
		if r.hint >= 0 && r.hint != r.from {
			c.guess = r.hint
		} else {
			c.guess = (r.from + 1) % s.cfg.Nodes
			backoff = 10 * Millisecond
		}
		s.schedule(s.ev(event{at: s.now + backoff, kind: evClientRetry, node: c.id, inc: c.attempt}))
		return
	}
	c.busy = false
	c.attempt++
	s.histSeq++
	op := &s.hist[c.hist]
	op.Return = s.histSeq
	op.Output.Value = r.value
	s.stats.OpsCompleted++
	if s.cfg.KeepLatencies {
		s.completions = append(s.completions, s.now)
		s.latencies = append(s.latencies, s.now-c.invoked)
		if c.cmd.Op == kv.OpGet {
			s.readLat = append(s.readLat, s.now-c.invoked)
		}
	}
	s.schedule(s.ev(event{at: s.now + s.uniform(0, 2*Millisecond), kind: evClientNext, node: c.id}))
}
