// Package raft is a single-threaded, deterministic implementation of the Raft
// consensus algorithm (Ongaro & Ousterhout, 2014).
//
// The Node type is a pure state machine: it never spawns goroutines, never
// reads a clock and never touches the network. The host drives it with Tick
// (logical clock), Step (incoming message), Propose and ReadIndex, and drains
// its outputs with Ready. This is what makes deterministic simulation possible:
// the simulator owns time, randomness and message delivery.
package raft

import "fmt"

// None is the sentinel for "no node" (no vote cast, no known leader).
const None = -1

// Role is the Raft role of a node.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("role(%d)", r)
}

// Entry is a single log entry. A nil Data marks a leader no-op.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState is the state Raft must persist before replying to RPCs.
type HardState struct {
	Term uint64
	Vote int
}

// Snapshot is a state-machine snapshot covering all entries up to Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MsgType enumerates the Raft RPCs. Responses are separate messages: the
// transport is asynchronous and may drop, duplicate or reorder anything.
type MsgType uint8

const (
	MsgVote     MsgType = iota // RequestVote
	MsgVoteResp                // RequestVote response
	MsgApp                     // AppendEntries (also heartbeat)
	MsgAppResp                 // AppendEntries / InstallSnapshot response
	MsgSnap                    // InstallSnapshot
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	}
	return fmt.Sprintf("msg(%d)", t)
}

// Message is a Raft RPC or RPC response.
type Message struct {
	Type MsgType
	From int
	To   int
	Term uint64

	// MsgVote: candidate's last log index/term.
	// MsgApp: prevLogIndex/prevLogTerm.
	// MsgAppResp: echo of the request's prevLogIndex.
	LogIndex uint64
	LogTerm  uint64

	Entries []Entry
	Commit  uint64

	// Responses.
	Reject bool
	// MsgAppResp: on success, the highest index known to match the leader;
	// on reject, a hint for the leader's next probe.
	MatchIndex uint64

	// ReadSeq piggybacks ReadIndex heartbeat rounds on MsgApp/MsgAppResp.
	ReadSeq uint64

	Snapshot *Snapshot
}

func (m Message) String() string {
	s := fmt.Sprintf("%s n%d->n%d t%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgVote:
		s += fmt.Sprintf(" last=%d/%d", m.LogIndex, m.LogTerm)
	case MsgVoteResp:
		s += fmt.Sprintf(" granted=%v", !m.Reject)
	case MsgApp:
		s += fmt.Sprintf(" prev=%d/%d ents=%d commit=%d", m.LogIndex, m.LogTerm, len(m.Entries), m.Commit)
	case MsgAppResp:
		s += fmt.Sprintf(" reject=%v match=%d", m.Reject, m.MatchIndex)
	case MsgSnap:
		s += fmt.Sprintf(" snap=%d/%d", m.Snapshot.Index, m.Snapshot.Term)
	}
	return s
}

// ReadState signals that a linearizable read registered with ReadIndex(ctx)
// may be served once the state machine has applied Index.
type ReadState struct {
	Ctx   uint64
	Index uint64
}

// Ready is the batch of outputs the host must act on after driving the node:
// the snapshot to install (if any), entries to apply in order, messages to
// send, and reads that became safe. Durable state has already been synced.
type Ready struct {
	Snapshot         *Snapshot
	CommittedEntries []Entry
	Messages         []Message
	ReadStates       []ReadState
}

// Bugs are deliberately injectable, realistic Raft implementation mistakes.
// The zero value is the correct implementation.
type Bugs struct {
	// VoteNotPersisted: votedFor is kept in memory only, so a node that
	// crashes and restarts can vote twice in the same term.
	VoteNotPersisted bool
	// Figure8Commit: the leader advances commitIndex by counting replicas
	// for entries from previous terms (Raft paper, Figure 8).
	Figure8Commit bool
	// UnconditionalTruncate: a follower deletes its log after prevLogIndex
	// on every AppendEntries, even when the entries already match, so a
	// stale reordered RPC erases entries it has acknowledged.
	UnconditionalTruncate bool
	// CommitPastNew: a follower sets commitIndex = min(leaderCommit,
	// lastLogIndex) instead of min(leaderCommit, index of last new entry),
	// so it can apply unverified entries left over from an old leader.
	CommitPastNew bool
	// RelativeNext: the leader updates nextIndex/matchIndex relative to its
	// current nextIndex (nextIndex += len(entries)) instead of from what the
	// response acknowledges; duplicate/overlapping replies overshoot.
	RelativeNext bool
	// AckBeforeFsync: followers acknowledge AppendEntries before the new
	// entries are durable (fsync is batched on the next tick).
	AckBeforeFsync bool
	// LeaseIgnoresDrift: lease reads assume every clock runs at the same
	// rate (no drift margin).
	LeaseIgnoresDrift bool
	// LeaseFromAck: the lease is measured from when the quorum's heartbeat
	// acks arrive rather than from when the heartbeat was sent, so it
	// outlives the followers' election timers by the ack's network delay.
	LeaseFromAck bool
}
