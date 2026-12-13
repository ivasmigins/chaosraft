package lincheck

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

func get(c int, key, val string, call, ret int64) KVOp {
	return KVOp{Client: c, Input: KVInput{Op: 0, Key: key}, Output: KVOutput{Value: val}, Call: call, Return: ret}
}

func put(c int, key, val string, call, ret int64) KVOp {
	return KVOp{Client: c, Input: KVInput{Op: 1, Key: key, Value: val}, Call: call, Return: ret}
}

func app(c int, key, val string, call, ret int64) KVOp {
	return KVOp{Client: c, Input: KVInput{Op: 2, Key: key, Value: val}, Call: call, Return: ret}
}

func TestKnownHistories(t *testing.T) {
	cases := []struct {
		name string
		ops  []KVOp
		want Result
	}{
		{"empty", nil, Ok},
		{"sequential", []KVOp{put(0, "x", "1", 0, 1), get(1, "x", "1", 2, 3)}, Ok},
		{"stale read after write completes", []KVOp{put(0, "x", "1", 0, 1), get(1, "x", "", 2, 3)}, Illegal},
		{"concurrent read may see old", []KVOp{put(0, "x", "1", 0, 10), get(1, "x", "", 2, 3)}, Ok},
		{"concurrent read may see new", []KVOp{put(0, "x", "1", 0, 10), get(1, "x", "1", 2, 3)}, Ok},
		// Two reads concurrent with a write must not observe new-then-old.
		{"new then old", []KVOp{
			put(0, "x", "1", 0, 100),
			get(1, "x", "1", 10, 20),
			get(2, "x", "", 30, 40),
		}, Illegal},
		{"old then new", []KVOp{
			put(0, "x", "1", 0, 100),
			get(1, "x", "", 10, 20),
			get(2, "x", "1", 30, 40),
		}, Ok},
		// Porcupine's classic example (Figure 1 style).
		{"porcupine ok", []KVOp{
			put(0, "x", "100", 0, 100),
			get(1, "x", "100", 25, 75),
			get(2, "x", "0", 30, 60),
			put(3, "x", "0", -10, 10),
		}, Ok},
		{"porcupine bad", []KVOp{
			put(0, "x", "200", 0, 100),
			get(1, "x", "200", 10, 30),
			get(2, "x", "0", 40, 90),
			put(3, "x", "0", -20, -10),
		}, Illegal},
		{"append duplicated", []KVOp{
			app(0, "x", "a", 0, 10),
			get(1, "x", "aa", 20, 30),
		}, Illegal},
		{"append order", []KVOp{
			app(0, "x", "a", 0, 50),
			app(1, "x", "b", 0, 50),
			get(2, "x", "ba", 60, 70),
		}, Ok},
		{"append order violated", []KVOp{
			app(0, "x", "a", 0, 10),
			app(1, "x", "b", 20, 30),
			get(2, "x", "ba", 40, 50),
		}, Illegal},
		{"pending write may apply", []KVOp{
			put(0, "x", "1", 0, Pending),
			get(1, "x", "1", 50, 60),
		}, Ok},
		{"pending write may not apply", []KVOp{
			put(0, "x", "1", 0, Pending),
			get(1, "x", "", 50, 60),
		}, Ok},
		{"pending write cannot unapply", []KVOp{
			put(0, "x", "1", 0, Pending),
			get(1, "x", "1", 50, 60),
			get(1, "x", "", 70, 80),
		}, Illegal},
		{"keys independent", []KVOp{
			put(0, "x", "1", 0, 10),
			put(0, "y", "2", 20, 30),
			get(1, "y", "2", 40, 50),
			get(1, "x", "1", 60, 70),
		}, Ok},
		{"one bad key", []KVOp{
			put(0, "x", "1", 0, 10),
			put(0, "y", "2", 20, 30),
			get(1, "y", "", 40, 50),
			get(1, "x", "1", 60, 70),
		}, Illegal},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rep := Check(KVModel, c.ops, 0)
			if rep.Result != c.want {
				t.Fatalf("got %v, want %v", rep.Result, c.want)
			}
			if bf := bruteForce(c.ops); (bf && c.want != Ok) || (!bf && c.want == Ok) {
				t.Fatalf("brute force disagrees with expectation (bf=%v)", bf)
			}
		})
	}
}

func TestFailingPartitionReported(t *testing.T) {
	ops := []KVOp{
		put(0, "good", "1", 0, 10), get(1, "good", "1", 20, 30),
		put(0, "bad", "1", 0, 10), get(1, "bad", "", 20, 30),
	}
	rep := Check(KVModel, ops, 0)
	if rep.Result != Illegal || len(rep.Failing) != 2 || rep.Failing[0].Input.Key != "bad" {
		t.Fatalf("unexpected report %+v", rep)
	}
}

func TestHashedStateMatchesStrings(t *testing.T) {
	// The hashed state of a sequence of puts/appends equals the hash of the
	// resulting string, so gets compare correctly.
	r := rand.New(rand.NewPCG(3, 4))
	for range 1000 {
		var ops []KVOp
		str := ""
		for range 1 + r.IntN(20) {
			v := fmt.Sprint(r.IntN(1000), ";")
			if r.IntN(3) == 0 {
				str = v
				ops = append(ops, put(0, "k", v, 0, 0))
			} else {
				str += v
				ops = append(ops, app(0, "k", v, 0, 0))
			}
		}
		ops = append(ops, get(0, "k", str, 0, 0), get(0, "k", str+"x", 0, 0))
		ops = KVModel.Partition(ops)[0]
		st := KVModel.Init()
		for _, op := range ops[:len(ops)-2] {
			_, st = KVModel.Step(st, op.Input, op.Output)
		}
		if ok, _ := KVModel.Step(st, ops[len(ops)-2].Input, ops[len(ops)-2].Output); !ok {
			t.Fatalf("hash of %q does not match its construction", str)
		}
		if ok, _ := KVModel.Step(st, ops[len(ops)-1].Input, ops[len(ops)-1].Output); ok {
			t.Fatal("hash collision on a one-byte difference")
		}
	}
}

func TestBudgetYieldsUnknown(t *testing.T) {
	// Many fully concurrent appends with a read of an impossible value force
	// the search to explore before failing; a tiny budget must give Unknown.
	var ops []KVOp
	for i := range 7 {
		ops = append(ops, app(i, "x", fmt.Sprint(i), 0, 100))
	}
	ops = append(ops, get(99, "x", "nope", 0, 100))
	if r := Check(KVModel, ops, 5).Result; r != Unknown {
		t.Fatalf("got %v, want unknown", r)
	}
	if r := Check(KVModel, ops, 0).Result; r != Illegal {
		t.Fatalf("got %v, want illegal", r)
	}
}

// TestRandomAgainstBruteForce cross-checks the search against exhaustive
// enumeration on thousands of small random histories, about half of which
// are linearizable by construction and half perturbed.
func TestRandomAgainstBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var nOk, nBad int
	for iter := 0; iter < 4000; iter++ {
		ops := randomHistory(r, 2+r.IntN(6))
		got := Check(KVModel, ops, 0).Result
		want := bruteForce(ops)
		if (got == Ok) != want {
			t.Fatalf("iter %d: checker=%v brute=%v\n%v", iter, got, want, ops)
		}
		if want {
			nOk++
		} else {
			nBad++
		}
	}
	if nOk < 500 || nBad < 500 {
		t.Fatalf("unbalanced corpus: ok=%d bad=%d", nOk, nBad)
	}
}

// randomHistory produces a history from a real sequential execution with
// random overlapping intervals (always linearizable), then with probability
// 1/2 corrupts one read.
func randomHistory(r *rand.Rand, n int) []KVOp {
	state := ""
	ops := make([]KVOp, n)
	for i := range n {
		// Linearization point at time 10*i; interval around it.
		lp := int64(10 * i)
		call := lp - int64(r.IntN(25))
		ret := lp + int64(r.IntN(25))
		var op KVOp
		switch r.IntN(3) {
		case 0:
			op = get(i, "k", state, call, ret)
		case 1:
			v := fmt.Sprint(i)
			state = v
			op = put(i, "k", v, call, ret)
		default:
			v := fmt.Sprint(i)
			state += v
			op = app(i, "k", v, call, ret)
		}
		if r.IntN(8) == 0 && op.Input.Op != 0 {
			op.Return = Pending
		}
		ops[i] = op
	}
	if r.IntN(2) == 0 {
		for _, i := range r.Perm(n) {
			if ops[i].Input.Op == 0 {
				ops[i].Output.Value += "x"
				break
			}
		}
	}
	return ops
}

// bruteForce enumerates all real-time-respecting orders.
func bruteForce(ops []KVOp) bool {
	byKey := map[string][]KVOp{}
	for _, op := range ops {
		byKey[op.Input.Key] = append(byKey[op.Input.Key], op)
	}
	for _, p := range byKey {
		if !bfPartition(p, make([]bool, len(p)), "", 0) {
			return false
		}
	}
	return true
}

func bfPartition(ops []KVOp, used []bool, state string, done int) bool {
	if done == len(ops) {
		return true
	}
	for i, op := range ops {
		if used[i] {
			continue
		}
		// op is minimal if no unused op returned before it was called.
		minimal := true
		for j, o := range ops {
			if !used[j] && j != i && o.Return < op.Call {
				minimal = false
				break
			}
		}
		if !minimal {
			continue
		}
		// Independent string-based spec (does not share KVModel's hashing).
		next := state
		switch op.Input.Op {
		case 0:
			if op.Output.Value != state {
				continue
			}
		case 1:
			next = op.Input.Value
		default:
			next = state + op.Input.Value
		}
		used[i] = true
		if bfPartition(ops, used, next, done+1) {
			used[i] = false
			return true
		}
		used[i] = false
	}
	return false
}
