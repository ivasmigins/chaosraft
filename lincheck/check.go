// Package lincheck decides linearizability of concurrent histories using the
// Wing & Gong search with Lowe's just-in-time linearization and memoization of
// (linearized-set, state) pairs, as popularized by Porcupine. Histories are
// split into independent sub-histories (P-compositionality, e.g. per key)
// before searching.
package lincheck

import (
	"math"
	"math/rand/v2"
	"slices"
)

// Pending is the Return time of an operation whose outcome is unknown (the
// client never got a response): it may take effect at any point after Call.
const Pending = math.MaxInt64

// Operation is one completed (or pending) client operation. Call and Return
// are logical timestamps; op a happens-before op b iff a.Return < b.Call.
type Operation[I, O any] struct {
	Client int
	Input  I
	Output O
	Call   int64
	Return int64
}

// Model is a sequential specification.
type Model[S comparable, I, O any] struct {
	Init func() S
	// Step applies input to state; ok is false if output is impossible.
	Step func(state S, in I, out O) (ok bool, next S)
	// Partition optionally splits a history into independent parts.
	Partition func(ops []Operation[I, O]) [][]Operation[I, O]
}

// Result of a check.
type Result uint8

const (
	Ok Result = iota
	Illegal
	Unknown // search budget exhausted
)

func (r Result) String() string {
	return [...]string{"ok", "illegal", "unknown"}[r]
}

// Report describes a check outcome.
type Report[I, O any] struct {
	Result Result
	Steps  int
	// For Illegal: the smallest failing partition.
	Failing []Operation[I, O]
}

// Check decides whether ops is linearizable with respect to m. maxSteps
// bounds the total search effort (0 = unlimited).
func Check[S comparable, I, O any](m Model[S, I, O], ops []Operation[I, O], maxSteps int) Report[I, O] {
	parts := [][]Operation[I, O]{ops}
	if m.Partition != nil {
		parts = m.Partition(ops)
	}
	rep := Report[I, O]{Result: Ok}
	for _, p := range parts {
		budget := 0
		if maxSteps > 0 {
			if budget = maxSteps - rep.Steps; budget <= 0 {
				if rep.Result != Illegal {
					rep.Result = Unknown
				}
				break
			}
		}
		res, steps := checkPartition(m, p, budget)
		rep.Steps += steps
		switch res {
		case Illegal:
			if rep.Result != Illegal || len(p) < len(rep.Failing) {
				rep.Failing = p
			}
			rep.Result = Illegal
		case Unknown:
			if rep.Result == Ok {
				rep.Result = Unknown
			}
		}
	}
	return rep
}

type entry struct {
	op     int
	isCall bool
	time   int64
	match  *entry // call -> its return
	prev   *entry
	next   *entry
}

// cacheKey identifies a search configuration: the set of linearized
// operations (as a 128-bit Zobrist hash, updated incrementally in O(1)) and
// the model state. A hash collision could wrongly prune a branch; with 128
// bits and at most a few million cached configurations the probability is
// below 2^-80.
type cacheKey[S comparable] struct {
	z1, z2 uint64
	state  S
}

type frame[S comparable] struct {
	e     *entry
	state S
}

func checkPartition[S comparable, I, O any](m Model[S, I, O], ops []Operation[I, O], budget int) (Result, int) {
	n := len(ops)
	if n == 0 {
		return Ok, 0
	}
	events := make([]*entry, 0, 2*n)
	for i, op := range ops {
		ret := &entry{op: i, time: op.Return}
		call := &entry{op: i, isCall: true, time: op.Call, match: ret}
		events = append(events, call, ret)
	}
	// Sort by time; on ties calls come first (the permissive choice).
	slices.SortStableFunc(events, func(a, b *entry) int {
		if a.time != b.time {
			if a.time < b.time {
				return -1
			}
			return 1
		}
		if a.isCall != b.isCall {
			if a.isCall {
				return -1
			}
			return 1
		}
		return 0
	})
	head := &entry{}
	prev := head
	for _, e := range events {
		prev.next = e
		e.prev = prev
		prev = e
	}

	// Per-operation Zobrist keys, deterministic per history size.
	zr := rand.New(rand.NewPCG(uint64(n), 0x2545f4914f6cdd1d))
	zk := make([][2]uint64, n)
	for i := range zk {
		zk[i] = [2]uint64{zr.Uint64(), zr.Uint64()}
	}
	var z1, z2 uint64
	cache := map[cacheKey[S]]struct{}{}
	var stack []frame[S]
	state := m.Init()
	e := head.next
	steps := 0
	for head.next != nil {
		steps++
		if budget > 0 && steps > budget {
			return Unknown, steps
		}
		if e.isCall {
			op := ops[e.op]
			if ok, next := m.Step(state, op.Input, op.Output); ok {
				k := cacheKey[S]{z1 ^ zk[e.op][0], z2 ^ zk[e.op][1], next}
				if _, seen := cache[k]; !seen {
					cache[k] = struct{}{}
					stack = append(stack, frame[S]{e: e, state: state})
					state = next
					z1, z2 = k.z1, k.z2
					lift(e)
					e = head.next
					continue
				}
			}
			e = e.next
		} else {
			// A return whose call is not linearized: backtrack.
			if len(stack) == 0 {
				return Illegal, steps
			}
			top := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			state = top.state
			z1 ^= zk[top.e.op][0]
			z2 ^= zk[top.e.op][1]
			unlift(top.e)
			e = top.e.next
		}
	}
	return Ok, steps
}

func lift(call *entry) {
	call.prev.next = call.next
	call.next.prev = call.prev
	ret := call.match
	ret.prev.next = ret.next
	if ret.next != nil {
		ret.next.prev = ret.prev
	}
}

func unlift(call *entry) {
	ret := call.match
	ret.prev.next = ret
	if ret.next != nil {
		ret.next.prev = ret
	}
	call.prev.next = call
	call.next.prev = call
}
