package lincheck

import (
	"math/bits"
	"slices"
)

// KVInput is a key-value operation: Op is 0 get, 1 put, 2 append.
type KVInput struct {
	Op    uint8
	Key   string
	Value string

	h hashed // of Value; filled in by KVModel.Partition
}

// KVOutput is the value returned by a get (ignored for writes).
type KVOutput struct {
	Value string

	h hashed // of Value; filled in by KVModel.Partition
}

// KVOp is a key-value history operation.
type KVOp = Operation[KVInput, KVOutput]

// kvState represents a string by two independent polynomial hashes modulo
// the Mersenne prime 2^61-1 plus its length. Appends then cost O(1) instead
// of O(len), and states compare in O(1). A collision could only make the
// checker *accept* a bad history (never reject a good one); with two 61-bit
// hashes the probability is negligible (~2^-120 per comparison).
type kvState struct {
	h1, h2 uint64
	n      int
}

type hashed struct {
	st         kvState
	pow1, pow2 uint64 // B^len(Value)
}

const (
	mersenne61 = 1<<61 - 1
	base1      = 1_000_003
	base2      = 916_132_829
)

func mulmod(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	// (hi*2^64 + lo) mod (2^61-1)
	x := (hi<<3 | lo>>61) + (lo & mersenne61)
	for x >= mersenne61 {
		x -= mersenne61
	}
	return x
}

func addmod(a, b uint64) uint64 {
	x := a + b
	if x >= mersenne61 {
		x -= mersenne61
	}
	return x
}

func hashString(s string) hashed {
	var h hashed
	h.pow1, h.pow2 = 1, 1
	for i := 0; i < len(s); i++ {
		c := uint64(s[i]) + 1
		h.st.h1 = addmod(mulmod(h.st.h1, base1), c)
		h.st.h2 = addmod(mulmod(h.st.h2, base2), c)
		h.pow1 = mulmod(h.pow1, base1)
		h.pow2 = mulmod(h.pow2, base2)
	}
	h.st.n = len(s)
	return h
}

// KVModel is a linearizable string key-value store with put and append.
// Histories are partitioned per key.
var KVModel = Model[kvState, KVInput, KVOutput]{
	Init: func() kvState { return kvState{} },
	Step: func(s kvState, in KVInput, out KVOutput) (bool, kvState) {
		switch in.Op {
		case 0:
			return out.h.st == s, s
		case 1:
			return true, in.h.st
		default:
			return true, kvState{
				h1: addmod(mulmod(s.h1, in.h.pow1), in.h.st.h1),
				h2: addmod(mulmod(s.h2, in.h.pow2), in.h.st.h2),
				n:  s.n + in.h.st.n,
			}
		}
	},
	Partition: func(ops []KVOp) [][]KVOp {
		byKey := map[string][]KVOp{}
		var keys []string
		for _, op := range ops {
			if _, ok := byKey[op.Input.Key]; !ok {
				keys = append(keys, op.Input.Key)
			}
			if op.Input.Op == 0 {
				op.Output.h = hashString(op.Output.Value)
			} else {
				op.Input.h = hashString(op.Input.Value)
			}
			byKey[op.Input.Key] = append(byKey[op.Input.Key], op)
		}
		slices.Sort(keys)
		out := make([][]KVOp, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
}
