package unified

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Four clients each own a different key. Each update is followed by a
// peer GET, with a namespace page and pinned count every eighth update.
// A second Kine instance receives every mutation via its own live feed.
func BenchmarkNativeMixed(b *testing.B) {
	db, open := testBackend(b, "")

	peer := open()
	ctx, cancel := context.WithTimeout(b.Context(), 2*time.Minute)
	defer cancel()
	const prefix = "/registry/pods/mixed/"
	const end = "/registry/pods/mixed0"
	const workers = 4
	var keys [64]string
	var revs [64]int64
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%03d", prefix, i)
		r, err := db.Create(ctx, keys[i], make([]byte, 4096), 0)
		if err != nil {
			b.Fatal(err)
		}
		revs[i] = r
	}
	head := revs[len(keys)-1]
	pods, err := peer.readScope(ctx, prefix, end)
	if err != nil {
		b.Fatal(err)
	}
	watch := pods.Watch(ctx, head+1)
	if first, ok := <-watch.Eventc; !ok || first.CurrentRev != head || len(first.Events) != 0 {
		b.Fatal("failed to subscribe")
	}
	starts := make([]time.Time, b.N)
	delivered := make([]time.Time, b.N)
	writes := make([]time.Duration, b.N)
	gets := make([]time.Duration, b.N)
	pages := make([]time.Duration, (b.N+7)/8)
	metricValue := func(db *backend, operation string) float64 {
		reg := prometheus.NewRegistry()
		reg.MustRegister(db.metrics)
		families, err := reg.Gather()
		if err != nil {
			b.Fatal(err)
		}
		for _, family := range families {
			for _, m := range family.Metric {
				for _, label := range m.Label {
					if label.GetValue() == operation {
						return m.GetCounter().GetValue()
					}
				}
			}
		}
		return 0
	}
	retries := func(db *backend) float64 { return metricValue(db, "transaction_retry") }
	writeRetries, readRetries := retries(db), retries(peer)
	var wg sync.WaitGroup
	b.ResetTimer()
	wg.Go(func() {
		for j := range b.N {
			batch, ok := <-watch.Eventc
			if !ok || len(batch.Events) != 1 || batch.CurrentRev != head+int64(j+1) || batch.Events[0].KV.ModRevision != batch.CurrentRev {
				b.Errorf("watch gap after %d: %+v", head+int64(j), batch)
				cancel()
				return
			}
			delivered[j] = time.Now()
		}
	})
	for i := range workers {
		wg.Go(func() {
			data := make([]byte, 4096)
			for j := i; j < b.N; j += workers {
				data[0]++
				start := time.Now()
				r, _, ok, err := db.Update(ctx, keys[i], data, revs[i], 0)
				if err != nil || !ok || r <= head || r > head+int64(b.N) {
					b.Errorf("CAS %d: %d %t %v", j, r, ok, err)
					cancel()
					return
				}
				writes[r-head-1] = time.Since(start)
				starts[r-head-1] = start
				revs[i] = r
				getStart := time.Now()
				h, kv, err := peer.Get(ctx, keys[i], 0, false)
				gets[j] = time.Since(getStart)
				if err != nil || h < r || kv == nil || kv.ModRevision != r || kv.Value[0] != data[0] {
					b.Errorf("GET at %d: head %d err %v", r, h, err)
					cancel()
					return
				}
				if j%8 == 0 {
					pageStart := time.Now()
					page, rows, err := peer.List(ctx, prefix, end, 17, 0, false)
					if err != nil || len(rows) != 17 || page < h {
						b.Errorf("page: %v", err)
						cancel()
						return
					}
					_, count, err := peer.Count(ctx, prefix, end, page)
					pages[j/8] = time.Since(pageStart)
					if err != nil || count != int64(len(keys)) {
						b.Errorf("count: %d %v", count, err)
						cancel()
						return
					}
				}
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	for _, name := range []string{"read_cache", "read_search", "read_probe", "read_count", "read_get", "read_list"} {
		b.ReportMetric(metricValue(peer, name), name)
	}

	if b.Failed() {
		return
	}
	lag := make([]time.Duration, b.N)
	afterAck := make([]time.Duration, b.N)
	for i := range delivered {
		if starts[i].IsZero() || delivered[i].Before(starts[i]) {
			b.Fatalf("unmatched revision %d", head+int64(i+1))
		}
		lag[i] = delivered[i].Sub(starts[i])
		// The peer can observe a committed event before Update returns.
		afterAck[i] = max(0, lag[i]-writes[i])
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "writes/s")
	b.ReportMetric(retries(db)-writeRetries, "writer-retries")
	b.ReportMetric(retries(peer)-readRetries, "reader-retries")
	for metric, times := range map[string][]time.Duration{
		"write": writes, "watch": lag, "post-ack": afterAck, "get": gets, "page": pages,
	} {
		slices.Sort(times)
		b.ReportMetric(float64(times[len(times)*99/100].Microseconds()), metric+"-p99-us")
	}
}
