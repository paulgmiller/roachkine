package unified

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// Measure the extra index work from key turnover separately from updates.
func BenchmarkNativeChurn(b *testing.B) {
	db, _ := testBackend(b, "")
	ctx := b.Context()
	data := make([]byte, 4096)
	samples := make([]time.Duration, b.N)
	b.ResetTimer()
	for i := range b.N {
		key := fmt.Sprintf("/registry/pods/churn/p-%d", i)
		start := time.Now()
		r, err := db.Create(ctx, key, data, 0)
		if err != nil {
			b.Fatal(err)
		}
		next, _, ok, err := db.Delete(ctx, key, r)
		if err != nil || !ok || next != r+1 {
			b.Fatal(next, ok, err)
		}
		samples[i] = time.Since(start)
	}
	b.StopTimer()
	slices.Sort(samples)
	b.ReportMetric(float64(samples[b.N*99/100].Microseconds()), "p99-us/pair")
	b.ReportMetric(float64(2*b.N)/b.Elapsed().Seconds(), "writes/s")
}
