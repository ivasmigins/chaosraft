// Package kv is the replicated state machine: a string key-value store with
// Get/Put/Append and per-client sessions that deduplicate retried writes,
// giving exactly-once semantics on top of at-least-once delivery.
package kv

import (
	"encoding/binary"
	"errors"
	"slices"
)

// OpType is a client operation.
type OpType uint8

const (
	OpGet OpType = iota
	OpPut
	OpAppend
)

func (o OpType) String() string {
	switch o {
	case OpGet:
		return "get"
	case OpPut:
		return "put"
	case OpAppend:
		return "append"
	}
	return "?"
}

// Command is a write submitted through the Raft log.
type Command struct {
	Client uint64
	Seq    uint64
	Op     OpType
	Key    string
	Value  string
}

// Encode serializes a command into a compact binary form.
func (c Command) Encode() []byte {
	b := make([]byte, 0, 2*binary.MaxVarintLen64+3+len(c.Key)+len(c.Value))
	b = binary.AppendUvarint(b, c.Client)
	b = binary.AppendUvarint(b, c.Seq)
	b = append(b, byte(c.Op))
	b = appendString(b, c.Key)
	b = appendString(b, c.Value)
	return b
}

var errCorrupt = errors.New("kv: corrupt encoding")

// DecodeCommand parses the output of Encode.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	var ok bool
	if c.Client, b, ok = readUvarint(b); !ok {
		return c, errCorrupt
	}
	if c.Seq, b, ok = readUvarint(b); !ok {
		return c, errCorrupt
	}
	if len(b) < 1 {
		return c, errCorrupt
	}
	c.Op, b = OpType(b[0]), b[1:]
	if c.Key, b, ok = readString(b); !ok {
		return c, errCorrupt
	}
	if c.Value, _, ok = readString(b); !ok {
		return c, errCorrupt
	}
	return c, nil
}

type session struct {
	seq uint64
}

// Store is the key-value state machine.
type Store struct {
	data     map[string]string
	sessions map[uint64]session

	// Bug switches (false = correct behaviour).
	NoDedup               bool // apply retried writes again
	SnapshotDropsSessions bool // snapshots omit the session table
}

// New returns an empty store.
func New() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Apply executes a committed write. It reports whether the command was a
// duplicate that was suppressed by the session table.
func (s *Store) Apply(c Command) (duplicate bool) {
	if !s.NoDedup {
		if sess, ok := s.sessions[c.Client]; ok && c.Seq <= sess.seq {
			return true
		}
		s.sessions[c.Client] = session{seq: c.Seq}
	}
	switch c.Op {
	case OpPut:
		s.data[c.Key] = c.Value
	case OpAppend:
		s.data[c.Key] += c.Value
	}
	return false
}

// Get reads a key from the local replica.
func (s *Store) Get(key string) string { return s.data[key] }

// Snapshot serializes the store deterministically (sorted keys).
func (s *Store) Snapshot() []byte {
	var b []byte
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	b = binary.AppendUvarint(b, uint64(len(keys)))
	for _, k := range keys {
		b = appendString(b, k)
		b = appendString(b, s.data[k])
	}
	if s.SnapshotDropsSessions {
		return binary.AppendUvarint(b, 0)
	}
	ids := make([]uint64, 0, len(s.sessions))
	for id := range s.sessions {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	b = binary.AppendUvarint(b, uint64(len(ids)))
	for _, id := range ids {
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, s.sessions[id].seq)
	}
	return b
}

// Restore replaces the store's contents with a snapshot.
func (s *Store) Restore(b []byte) error {
	data := map[string]string{}
	sessions := map[uint64]session{}
	n, b, ok := readUvarint(b)
	if !ok {
		return errCorrupt
	}
	for range n {
		var k, v string
		if k, b, ok = readString(b); !ok {
			return errCorrupt
		}
		if v, b, ok = readString(b); !ok {
			return errCorrupt
		}
		data[k] = v
	}
	if n, b, ok = readUvarint(b); !ok {
		return errCorrupt
	}
	for range n {
		var id, seq uint64
		if id, b, ok = readUvarint(b); !ok {
			return errCorrupt
		}
		if seq, b, ok = readUvarint(b); !ok {
			return errCorrupt
		}
		sessions[id] = session{seq: seq}
	}
	s.data, s.sessions = data, sessions
	return nil
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func readUvarint(b []byte) (uint64, []byte, bool) {
	v, n := binary.Uvarint(b)
	if n <= 0 {
		return 0, b, false
	}
	return v, b[n:], true
}

func readString(b []byte) (string, []byte, bool) {
	l, b, ok := readUvarint(b)
	if !ok || uint64(len(b)) < l {
		return "", b, false
	}
	return string(b[:l]), b[l:], true
}
