package sim

import (
	"sync/atomic"
	"testing"
)

// BenchmarkRun measures one 10-virtual-second run of the default chaos
// configuration, including the linearizability check.
func BenchmarkRun(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Run(DefaultConfig(uint64(i + 1)))
	}
}

// BenchmarkRunParallel runs independent seeds on all cores.
func BenchmarkRunParallel(b *testing.B) {
	var seed atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			Run(DefaultConfig(seed.Add(1)))
		}
	})
}
