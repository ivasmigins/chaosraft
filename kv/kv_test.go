package kv

import (
	"bytes"
	"testing"
)

func TestEncodeRoundTrip(t *testing.T) {
	cmds := []Command{
		{},
		{Client: 7, Seq: 1 << 40, Op: OpAppend, Key: "k1", Value: "c7.1;"},
		{Client: 1, Seq: 2, Op: OpPut, Key: "", Value: string([]byte{0, 1, 2, 255})},
	}
	for _, c := range cmds {
		got, err := DecodeCommand(c.Encode())
		if err != nil || got != c {
			t.Fatalf("round trip %+v -> %+v (%v)", c, got, err)
		}
	}
	if _, err := DecodeCommand([]byte{0x80}); err == nil {
		t.Fatal("expected error on truncated input")
	}
}

func TestDedupSuppressesRetries(t *testing.T) {
	s := New()
	c := Command{Client: 1, Seq: 1, Op: OpAppend, Key: "x", Value: "a"}
	if s.Apply(c) {
		t.Fatal("first apply flagged duplicate")
	}
	if !s.Apply(c) {
		t.Fatal("retry not flagged duplicate")
	}
	if got := s.Get("x"); got != "a" {
		t.Fatalf("x = %q, want a", got)
	}
	s.Apply(Command{Client: 1, Seq: 2, Op: OpAppend, Key: "x", Value: "b"})
	s.Apply(Command{Client: 2, Seq: 1, Op: OpAppend, Key: "x", Value: "c"})
	if got := s.Get("x"); got != "abc" {
		t.Fatalf("x = %q, want abc", got)
	}
}

func TestNoDedupBugAppliesTwice(t *testing.T) {
	s := New()
	s.NoDedup = true
	c := Command{Client: 1, Seq: 1, Op: OpAppend, Key: "x", Value: "a"}
	s.Apply(c)
	s.Apply(c)
	if got := s.Get("x"); got != "aa" {
		t.Fatalf("x = %q, want aa", got)
	}
}

func TestSnapshotDeterministicAndRestores(t *testing.T) {
	a, b := New(), New()
	for i, k := range []string{"z", "a", "m", "b"} {
		a.Apply(Command{Client: uint64(i), Seq: 1, Op: OpPut, Key: k, Value: k + k})
	}
	for i, k := range []string{"b", "m", "a", "z"} {
		b.Apply(Command{Client: uint64(3 - i), Seq: 1, Op: OpPut, Key: k, Value: k + k})
	}
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) {
		t.Fatal("snapshots of equal stores differ")
	}
	r := New()
	if err := r.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if r.Get("m") != "mm" || !r.Apply(Command{Client: 2, Seq: 1, Op: OpPut, Key: "m"}) {
		t.Fatal("restored store lost data or sessions")
	}
}

func TestSnapshotDropsSessionsBug(t *testing.T) {
	a := New()
	a.SnapshotDropsSessions = true
	a.Apply(Command{Client: 1, Seq: 1, Op: OpAppend, Key: "x", Value: "a"})
	r := New()
	if err := r.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	r.Apply(Command{Client: 1, Seq: 1, Op: OpAppend, Key: "x", Value: "a"})
	if got := r.Get("x"); got != "aa" {
		t.Fatalf("x = %q, want aa (session lost)", got)
	}
}
