package raft

// raftLog is the in-memory log. Entries up to snapIndex have been compacted
// into a snapshot; entries[i].Index == snapIndex+1+i.
type raftLog struct {
	snapIndex uint64
	snapTerm  uint64
	entries   []Entry
}

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.snapTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i, if known.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i == l.snapIndex {
		return l.snapTerm, true
	}
	if i < l.snapIndex || i > l.lastIndex() {
		return 0, false
	}
	return l.entries[i-l.snapIndex-1].Term, true
}

// slice returns entries in [lo, hi]. The result aliases the log, which is
// safe because the log never overwrites an entry in place: truncation moves
// the surviving prefix to a fresh array (see truncateFrom), so slices held by
// in-flight messages stay immutable. Capacity is clipped so that appends by
// the receiver cannot write into our array either.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo > hi {
		return nil
	}
	a, b := lo-l.snapIndex-1, hi-l.snapIndex
	return l.entries[a:b:b]
}

// truncateFrom removes all entries with index >= i.
func (l *raftLog) truncateFrom(i uint64) {
	if i > l.lastIndex() {
		return
	}
	keep := 0
	if i > l.snapIndex {
		keep = int(i - l.snapIndex - 1)
	}
	l.entries = append(make([]Entry, 0, keep+16), l.entries[:keep]...)
}

func (l *raftLog) append(ents ...Entry) { l.entries = append(l.entries, ents...) }

// compact discards entries up to and including i, which has term t.
func (l *raftLog) compact(i, t uint64) {
	if i <= l.snapIndex {
		return
	}
	if i >= l.lastIndex() {
		l.entries = nil
	} else {
		rest := l.entries[i-l.snapIndex:]
		l.entries = append(make([]Entry, 0, len(rest)), rest...)
	}
	l.snapIndex, l.snapTerm = i, t
}
