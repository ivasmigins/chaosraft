package raft

// Storage is the durable-state interface. Writes may be buffered; only state
// written before Sync returns is guaranteed to survive a crash.
type Storage interface {
	// InitialState returns the durable state to restart from.
	InitialState() (HardState, Snapshot, []Entry)
	// SetHardState records term and vote.
	SetHardState(HardState)
	// TruncateAndAppend deletes all entries with index >= from, then appends
	// ents (whose first index, if any, is from).
	TruncateAndAppend(from uint64, ents []Entry)
	// SaveSnapshot installs a snapshot and drops the log prefix it covers.
	// If the log does not contain the snapshot's last entry, the whole log is
	// discarded.
	SaveSnapshot(Snapshot)
	// Sync makes all previous writes durable.
	Sync()
}

type storageOp struct {
	kind uint8 // 0 hardstate, 1 truncate+append, 2 snapshot
	hs   HardState
	from uint64
	ents []Entry
	snap Snapshot
}

// MemStorage is an in-memory Storage that models a disk with a volatile write
// cache: writes are buffered until Sync, and Crash discards unsynced writes.
type MemStorage struct {
	hs      HardState
	snap    Snapshot
	entries []Entry // entries[i].Index == snap.Index+1+i
	pending []storageOp

	Syncs uint64 // number of Sync calls that flushed at least one write
}

// NewMemStorage returns empty storage (term 0, no vote, empty log).
func NewMemStorage() *MemStorage { return &MemStorage{hs: HardState{Vote: None}} }

func (s *MemStorage) InitialState() (HardState, Snapshot, []Entry) {
	return s.hs, s.snap, append([]Entry(nil), s.entries...)
}

func (s *MemStorage) SetHardState(hs HardState) {
	s.pending = append(s.pending, storageOp{kind: 0, hs: hs})
}

func (s *MemStorage) TruncateAndAppend(from uint64, ents []Entry) {
	// ents is immutable (see raftLog.slice), so it need not be copied.
	s.pending = append(s.pending, storageOp{kind: 1, from: from, ents: ents})
}

func (s *MemStorage) SaveSnapshot(snap Snapshot) {
	s.pending = append(s.pending, storageOp{kind: 2, snap: snap})
}

func (s *MemStorage) Sync() {
	if len(s.pending) == 0 {
		return
	}
	s.Syncs++
	for _, op := range s.pending {
		switch op.kind {
		case 0:
			s.hs = op.hs
		case 1:
			s.truncateAndAppend(op.from, op.ents)
		case 2:
			s.saveSnapshot(op.snap)
		}
	}
	s.pending = s.pending[:0]
}

// Crash discards all writes that were not synced.
func (s *MemStorage) Crash() { s.pending = s.pending[:0] }

// Unsynced reports the number of buffered writes.
func (s *MemStorage) Unsynced() int { return len(s.pending) }

func (s *MemStorage) truncateAndAppend(from uint64, ents []Entry) {
	if from <= s.snap.Index {
		// Never truncate into the snapshot; skip covered entries.
		for len(ents) > 0 && ents[0].Index <= s.snap.Index {
			ents = ents[1:]
		}
		from = s.snap.Index + 1
	}
	keep := from - s.snap.Index - 1
	if keep < uint64(len(s.entries)) {
		s.entries = s.entries[:keep]
	}
	s.entries = append(s.entries, ents...)
}

func (s *MemStorage) saveSnapshot(snap Snapshot) {
	if snap.Index <= s.snap.Index {
		return
	}
	last := s.snap.Index + uint64(len(s.entries))
	if snap.Index < last && s.entries[snap.Index-s.snap.Index-1].Term == snap.Term {
		rest := s.entries[snap.Index-s.snap.Index:]
		s.entries = append([]Entry(nil), rest...)
	} else {
		s.entries = nil
	}
	s.snap = snap
}
