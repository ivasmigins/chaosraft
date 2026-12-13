package raft

import (
	"math/rand/v2"
	"slices"
)

// Config configures a Node. Peers are identified by 0..Size-1.
type Config struct {
	ID   int
	Size int

	// ElectionTicks is the minimum election timeout; each timeout is drawn
	// uniformly from [ElectionTicks, ElectionTicks+ElectionJitter].
	ElectionTicks  int
	ElectionJitter int
	HeartbeatTicks int

	// MaxEntriesPerMsg bounds AppendEntries batches (0 = 64).
	MaxEntriesPerMsg int

	// CheckQuorum makes a leader step down if it has not heard from a
	// majority within an election timeout, and makes followers that have a
	// live leader ignore RequestVote (etcd-style leader stickiness).
	CheckQuorum bool

	// LeaseRead lets a leader answer reads locally while it holds a lease
	// derived from its last quorum-acknowledged heartbeat. Requires
	// CheckQuorum. MaxClockDrift is the assumed bound on clock-rate skew
	// (e.g. 0.1 = ±10%); the lease is shortened accordingly.
	LeaseRead     bool
	MaxClockDrift float64

	// Rand drives election-timeout randomization (deterministic in tests).
	Rand *rand.Rand

	Bugs Bugs
}

type readReq struct {
	ctx uint64
	seq uint64
}

type roundRec struct {
	seq  uint64
	tick uint64
}

// Node is a Raft peer. All methods must be called from a single goroutine.
type Node struct {
	cfg     Config
	id      int
	quorum  int
	maxEnts int
	rng     *rand.Rand
	storage Storage

	// Persistent state (mirrored in storage).
	term uint64
	vote int
	log  raftLog
	snap Snapshot // latest snapshot, sent to lagging followers

	// Volatile state.
	role    Role
	lead    int
	commit  uint64
	applied uint64

	electionElapsed  int
	heartbeatElapsed int
	timeout          int
	ticks            uint64

	// Candidate state.
	granted []int8 // 0 unknown, 1 granted, -1 rejected

	// Leader state.
	next   []uint64
	match  []uint64
	active []bool

	// ReadIndex / lease state. Every broadcast round has a sequence number;
	// followers echo it, so a quorum ack of round s proves we were still
	// leader after round s was sent.
	round      uint64
	ackSeq     []uint64
	rounds     []roundRec
	leaseUntil uint64 // in local ticks (exclusive)
	readQueue  []readReq

	scratch []uint64

	// Outputs.
	msgs        []Message
	readStates  []ReadState
	pendingSnap *Snapshot
	dirty       bool // unsynced storage writes
	syncNow     bool // must sync before messages leave
}

// NewNode creates a node, restoring persisted state from storage.
func NewNode(cfg Config, st Storage) *Node {
	if cfg.MaxEntriesPerMsg <= 0 {
		cfg.MaxEntriesPerMsg = 64
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 1
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(uint64(cfg.ID), 1))
	}
	n := &Node{
		cfg:     cfg,
		id:      cfg.ID,
		quorum:  cfg.Size/2 + 1,
		maxEnts: cfg.MaxEntriesPerMsg,
		rng:     cfg.Rand,
		storage: st,
		lead:    None,
		granted: make([]int8, cfg.Size),
		next:    make([]uint64, cfg.Size),
		match:   make([]uint64, cfg.Size),
		active:  make([]bool, cfg.Size),
		ackSeq:  make([]uint64, cfg.Size),
	}
	hs, snap, ents := st.InitialState()
	n.term, n.vote = hs.Term, hs.Vote
	n.snap = snap
	n.log = raftLog{snapIndex: snap.Index, snapTerm: snap.Term, entries: ents}
	n.commit, n.applied = snap.Index, snap.Index
	if snap.Index > 0 {
		s := snap
		n.pendingSnap = &s
	}
	n.becomeFollower(n.term, None)
	n.resetTimeout()
	return n
}

// --- Accessors -------------------------------------------------------------

func (n *Node) ID() int               { return n.id }
func (n *Node) Term() uint64          { return n.term }
func (n *Node) Role() Role            { return n.role }
func (n *Node) Leader() int           { return n.lead }
func (n *Node) Commit() uint64        { return n.commit }
func (n *Node) LastIndex() uint64     { return n.log.lastIndex() }
func (n *Node) SnapshotIndex() uint64 { return n.log.snapIndex }
func (n *Node) IsLeader() bool        { return n.role == Leader }

// TermAt returns the term of the entry at index i if it is in the log.
func (n *Node) TermAt(i uint64) (uint64, bool) { return n.log.term(i) }

// --- Driving API -----------------------------------------------------------

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	n.ticks++
	if n.dirty {
		// Background group commit: only matters for AckBeforeFsync, where
		// follower appends are not synced before acknowledging.
		n.storage.Sync()
		n.dirty, n.syncNow = false, false
	}
	if n.role == Leader {
		n.heartbeatElapsed++
		n.electionElapsed++
		if n.cfg.CheckQuorum && n.electionElapsed >= n.cfg.ElectionTicks {
			n.electionElapsed = 0
			if !n.quorumActive() {
				n.becomeFollower(n.term, None)
				return
			}
			for i := range n.active {
				n.active[i] = i == n.id
			}
		}
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.broadcastRound()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.timeout {
		n.campaign()
	}
}

// Propose appends data to the log if this node is leader. It returns the
// index and term the entry was assigned; the entry is only committed if it is
// later delivered through Ready().CommittedEntries at that index and term.
func (n *Node) Propose(data []byte) (index, term uint64, ok bool) {
	if n.role != Leader {
		return 0, 0, false
	}
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: data}
	n.appendLocal(e)
	if n.cfg.Size == 1 {
		n.maybeCommit()
	} else {
		n.broadcast()
	}
	return e.Index, e.Term, true
}

// ReadIndex registers a linearizable read. When it is safe to serve, a
// ReadState with this ctx is returned from Ready. Returns false if this node
// is not the leader.
func (n *Node) ReadIndex(ctx uint64) bool {
	if n.role != Leader {
		return false
	}
	if n.cfg.LeaseRead && n.committedInTerm() && n.ticks < n.leaseUntil {
		n.readStates = append(n.readStates, ReadState{Ctx: ctx, Index: n.commit})
		return true
	}
	n.readQueue = append(n.readQueue, readReq{ctx: ctx, seq: n.round + 1})
	n.broadcastRound()
	n.checkReads()
	return true
}

// Compact discards log entries up to index, which must already be applied,
// replacing them with a snapshot of the state machine.
func (n *Node) Compact(index uint64, data []byte) {
	if index <= n.log.snapIndex || index > n.applied {
		return
	}
	t, ok := n.log.term(index)
	if !ok {
		return
	}
	n.snap = Snapshot{Index: index, Term: t, Data: data}
	n.log.compact(index, t)
	n.storage.SaveSnapshot(n.snap)
	n.dirty, n.syncNow = true, true
}

// Ready returns pending outputs, after syncing durable state if required.
// The returned slices are only valid until the next call into the node.
func (n *Node) Ready() Ready {
	if n.dirty && (n.syncNow || !n.cfg.Bugs.AckBeforeFsync) {
		n.storage.Sync()
		n.dirty, n.syncNow = false, false
	}
	var rd Ready
	if n.pendingSnap != nil {
		rd.Snapshot = n.pendingSnap
		n.pendingSnap = nil
	}
	hi := min(n.commit, n.log.lastIndex())
	if hi > n.applied && n.applied >= n.log.snapIndex {
		rd.CommittedEntries = n.log.slice(n.applied+1, hi)
		n.applied = hi
	}
	// Output slices are reused: they are valid until the next call into n.
	rd.Messages, n.msgs = n.msgs, n.msgs[:0]
	rd.ReadStates, n.readStates = n.readStates, n.readStates[:0]
	return rd
}

// Step processes one incoming message.
func (n *Node) Step(m Message) {
	switch {
	case m.Term > n.term:
		if m.Type == MsgVote && n.inLease() {
			// We heard from a live leader recently: ignore the disruption.
			return
		}
		if m.Type == MsgApp || m.Type == MsgSnap {
			n.becomeFollower(m.Term, m.From)
		} else {
			n.becomeFollower(m.Term, None)
		}
	case m.Term < n.term:
		switch m.Type {
		case MsgApp, MsgSnap:
			// Tell the stale leader about the newer term.
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleAppend(m)
	case MsgSnap:
		n.handleSnapshot(m)
	case MsgAppResp:
		n.handleAppResp(m)
	}
}

// --- Role transitions -----------------------------------------------------

func (n *Node) resetTimeout() {
	n.timeout = n.cfg.ElectionTicks
	if n.cfg.ElectionJitter > 0 {
		n.timeout += n.rng.IntN(n.cfg.ElectionJitter + 1)
	}
}

func (n *Node) becomeFollower(term uint64, lead int) {
	if term > n.term {
		n.term = term
		n.vote = None
		n.persistHardState()
	}
	// As in the Raft paper, the election timer restarts only when we hear
	// from a leader (or grant a vote, see handleVote) -- not merely because
	// we saw a higher term. Resetting on every term change keeps nodes'
	// timers synchronized and can livelock elections when timeouts are not
	// randomized.
	if lead != None || n.role == Leader {
		n.electionElapsed = 0
		n.resetTimeout()
	}
	n.role = Follower
	n.lead = lead
	n.heartbeatElapsed = 0
	n.readQueue = nil
	n.rounds = nil
	n.leaseUntil = 0
}

func (n *Node) campaign() {
	n.role = Candidate
	n.term++
	n.vote = n.id
	n.lead = None
	n.electionElapsed = 0
	n.resetTimeout()
	n.persistHardState()
	for i := range n.granted {
		n.granted[i] = 0
	}
	n.granted[n.id] = 1
	if n.cfg.Size == 1 {
		n.becomeLeader()
		return
	}
	for p := 0; p < n.cfg.Size; p++ {
		if p != n.id {
			n.send(Message{Type: MsgVote, To: p, LogIndex: n.log.lastIndex(), LogTerm: n.log.lastTerm()})
		}
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	last := n.log.lastIndex()
	for p := range n.next {
		n.next[p] = last + 1
		n.match[p] = 0
		n.active[p] = p == n.id
		n.ackSeq[p] = 0
	}
	n.rounds = nil
	n.leaseUntil = 0
	// A no-op in the new term lets us commit (and serve reads) promptly.
	n.appendLocal(Entry{Index: last + 1, Term: n.term})
	if n.cfg.Size == 1 {
		n.maybeCommit()
		return
	}
	n.broadcastRound()
}

// --- Handlers ---------------------------------------------------------------

func (n *Node) handleVote(m Message) {
	canVote := n.vote == None || n.vote == m.From
	upToDate := m.LogTerm > n.log.lastTerm() ||
		(m.LogTerm == n.log.lastTerm() && m.LogIndex >= n.log.lastIndex())
	if canVote && upToDate && n.role != Leader {
		n.vote = m.From
		n.electionElapsed = 0
		n.persistHardState()
		n.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Reject: true})
}

func (n *Node) handleVoteResp(m Message) {
	if n.role != Candidate {
		return
	}
	if m.Reject {
		n.granted[m.From] = -1
	} else {
		n.granted[m.From] = 1
	}
	votes := 0
	for _, g := range n.granted {
		if g == 1 {
			votes++
		}
	}
	if votes >= n.quorum {
		n.becomeLeader()
	}
}

func (n *Node) handleAppend(m Message) {
	if n.role != Follower {
		n.becomeFollower(n.term, m.From)
	}
	n.lead = m.From
	n.electionElapsed = 0
	resp := Message{Type: MsgAppResp, To: m.From, LogIndex: m.LogIndex, ReadSeq: m.ReadSeq}

	prev, ents := m.LogIndex, m.Entries
	if prev < n.log.snapIndex {
		// Our snapshot already covers part of this request; everything in
		// it is committed and therefore matches the leader.
		for len(ents) > 0 && ents[0].Index <= n.log.snapIndex {
			ents = ents[1:]
		}
		if len(ents) == 0 {
			resp.MatchIndex = n.log.snapIndex
			n.send(resp)
			return
		}
		prev = n.log.snapIndex
	} else {
		if prev > n.log.lastIndex() {
			resp.Reject = true
			resp.MatchIndex = n.log.lastIndex() + 1
			n.send(resp)
			return
		}
		if t, _ := n.log.term(prev); t != m.LogTerm {
			// Fast backup: skip the whole conflicting term.
			i := prev
			for i-1 > n.commit && i-1 > n.log.snapIndex {
				if pt, _ := n.log.term(i - 1); pt != t {
					break
				}
				i--
			}
			resp.Reject = true
			resp.MatchIndex = i
			n.send(resp)
			return
		}
	}

	if n.cfg.Bugs.UnconditionalTruncate {
		if n.log.lastIndex() > prev || len(ents) > 0 {
			n.log.truncateFrom(prev + 1)
			n.log.append(ents...)
			n.storage.TruncateAndAppend(prev+1, ents)
			n.markAppendDirty()
		}
	} else {
		for i, e := range ents {
			if t, ok := n.log.term(e.Index); ok && t == e.Term {
				continue
			}
			n.log.truncateFrom(e.Index)
			n.log.append(ents[i:]...)
			n.storage.TruncateAndAppend(e.Index, ents[i:])
			n.markAppendDirty()
			break
		}
	}

	lastNew := prev + uint64(len(ents))
	resp.MatchIndex = lastNew
	limit := lastNew
	if n.cfg.Bugs.CommitPastNew {
		limit = n.log.lastIndex()
	}
	if c := min(m.Commit, limit); c > n.commit {
		n.commit = c
	}
	n.send(resp)
}

func (n *Node) handleSnapshot(m Message) {
	if n.role != Follower {
		n.becomeFollower(n.term, m.From)
	}
	n.lead = m.From
	n.electionElapsed = 0
	s := *m.Snapshot
	resp := Message{Type: MsgAppResp, To: m.From, LogIndex: m.LogIndex, ReadSeq: m.ReadSeq}
	if s.Index <= n.commit {
		resp.MatchIndex = n.commit
		resp.LogIndex = n.commit
		n.send(resp)
		return
	}
	if t, ok := n.log.term(s.Index); ok && t == s.Term {
		n.log.compact(s.Index, s.Term)
	} else {
		n.log = raftLog{snapIndex: s.Index, snapTerm: s.Term}
	}
	n.snap = s
	n.commit, n.applied = s.Index, s.Index
	n.pendingSnap = &s
	n.storage.SaveSnapshot(s)
	n.dirty, n.syncNow = true, true
	resp.MatchIndex = s.Index
	resp.LogIndex = s.Index
	n.send(resp)
}

func (n *Node) handleAppResp(m Message) {
	if n.role != Leader {
		return
	}
	p := m.From
	n.active[p] = true
	if m.ReadSeq > n.ackSeq[p] {
		n.ackSeq[p] = m.ReadSeq
		n.updateLease()
	}
	if m.Reject {
		hint := m.MatchIndex
		if hint < 1 {
			hint = 1
		}
		// Only probe again if this rejection moved nextIndex back; stale or
		// duplicated rejections wait for the next heartbeat. This bounds
		// message amplification under duplication.
		if nn := max(n.match[p]+1, min(n.next[p], hint)); nn < n.next[p] {
			n.next[p] = nn
			n.sendAppend(p)
		}
		n.checkReads()
		return
	}
	advanced := false
	if cnt := m.MatchIndex - min(m.MatchIndex, m.LogIndex); n.cfg.Bugs.RelativeNext && cnt > 0 {
		n.match[p] = n.next[p] - 1 + cnt
		n.next[p] = n.match[p] + 1
		advanced = true
	} else if m.MatchIndex > n.match[p] {
		n.match[p] = m.MatchIndex
		advanced = true
	}
	if n.next[p] <= n.match[p] {
		n.next[p] = n.match[p] + 1
	}
	if advanced {
		n.maybeCommit()
		if n.next[p] <= n.log.lastIndex() {
			n.sendAppend(p)
		}
	}
	n.checkReads()
}

// --- Leader helpers ---------------------------------------------------------

func (n *Node) maybeCommit() {
	ms := append(n.scratch[:0], n.match...)
	ms[n.id] = n.log.lastIndex()
	slices.Sort(ms)
	N := ms[len(ms)-n.quorum] // highest index replicated on a quorum
	if N <= n.commit {
		return
	}
	if t, ok := n.log.term(N); ok && (t == n.term || n.cfg.Bugs.Figure8Commit) {
		n.commit = N
		n.checkReads()
	}
}

// inLease reports whether this node must refuse to vote because it may still
// be inside a leader's lease: it heard from a leader less than an election
// timeout ago, or it restarted less than an election timeout ago (it cannot
// know whom it heard from before the crash).
func (n *Node) inLease() bool {
	if !n.cfg.CheckQuorum {
		return false
	}
	e := n.cfg.ElectionTicks
	return (n.lead != None && n.electionElapsed < e) || n.ticks < uint64(e)
}

func (n *Node) committedInTerm() bool {
	t, ok := n.log.term(n.commit)
	return ok && t == n.term
}

func (n *Node) quorumSeq() uint64 {
	acks := append(n.scratch[:0], n.ackSeq...)
	acks[n.id] = n.round
	slices.Sort(acks)
	return acks[len(acks)-n.quorum]
}

func (n *Node) updateLease() {
	if !n.cfg.LeaseRead {
		return
	}
	q := n.quorumSeq()
	i := 0
	for i < len(n.rounds) && n.rounds[i].seq <= q {
		if n.rounds[i].seq == q {
			// Followers that acked round q reset their election timers no
			// earlier than when we sent it, so none of them will vote for
			// another candidate for ElectionTicks of *their* time.
			drift := 0.0
			if !n.cfg.Bugs.LeaseIgnoresDrift {
				d := n.cfg.MaxClockDrift
				drift = 2 * d / (1 + d)
			}
			lease := uint64(float64(n.cfg.ElectionTicks-2) * (1 - drift))
			start := n.rounds[i].tick
			if n.cfg.Bugs.LeaseFromAck {
				start = n.ticks
			}
			if until := start + lease; until > n.leaseUntil {
				n.leaseUntil = until
			}
		}
		i++
	}
	n.rounds = n.rounds[i:]
}

func (n *Node) checkReads() {
	if len(n.readQueue) == 0 || !n.committedInTerm() {
		return
	}
	q := n.quorumSeq()
	i := 0
	for i < len(n.readQueue) && n.readQueue[i].seq <= q {
		n.readStates = append(n.readStates, ReadState{Ctx: n.readQueue[i].ctx, Index: n.commit})
		i++
	}
	n.readQueue = n.readQueue[i:]
}

func (n *Node) quorumActive() bool {
	c := 0
	for p, a := range n.active {
		if a || p == n.id {
			c++
		}
	}
	return c >= n.quorum
}

// broadcastRound starts a new heartbeat round (used for ReadIndex and leases).
func (n *Node) broadcastRound() {
	n.round++
	if n.cfg.LeaseRead {
		n.rounds = append(n.rounds, roundRec{seq: n.round, tick: n.ticks})
	}
	n.broadcast()
	if n.cfg.Size == 1 {
		n.checkReads()
	}
}

func (n *Node) broadcast() {
	for p := 0; p < n.cfg.Size; p++ {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

func (n *Node) sendAppend(to int) {
	last := n.log.lastIndex()
	next := min(n.next[to], last+1)
	if next <= n.log.snapIndex {
		s := n.snap
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &s, ReadSeq: n.round})
		return
	}
	prev := next - 1
	prevTerm, _ := n.log.term(prev)
	hi := min(last, next+uint64(n.maxEnts)-1)
	n.send(Message{
		Type:     MsgApp,
		To:       to,
		LogIndex: prev,
		LogTerm:  prevTerm,
		Entries:  n.log.slice(next, hi),
		Commit:   n.commit,
		ReadSeq:  n.round,
	})
}

// --- Persistence & output --------------------------------------------------

func (n *Node) appendLocal(e Entry) {
	n.log.append(e)
	n.storage.TruncateAndAppend(e.Index, []Entry{e})
	n.dirty, n.syncNow = true, true
}

func (n *Node) markAppendDirty() {
	n.dirty = true
	if !n.cfg.Bugs.AckBeforeFsync {
		n.syncNow = true
	}
}

func (n *Node) persistHardState() {
	hs := HardState{Term: n.term, Vote: n.vote}
	if n.cfg.Bugs.VoteNotPersisted {
		hs.Vote = None
	}
	n.storage.SetHardState(hs)
	n.dirty, n.syncNow = true, true
}

func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

// HasLease reports whether a leader currently holds a read lease.
func (n *Node) HasLease() bool {
	return n.role == Leader && n.cfg.LeaseRead && n.committedInTerm() && n.ticks < n.leaseUntil
}
