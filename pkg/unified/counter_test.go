package unified

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"slices"
	"testing"
	"time"
)

// Probe only the counter's MVCC history. Use exact decimal HLC arithmetic
// so even two changes at the same wall time can be distinguished.
func probeTimestamp(t *testing.T, b *backend, want int64, low, high string) (string, int) {
	t.Helper()
	ticks := func(stamp string) *big.Int {
		r, ok := new(big.Rat).SetString(stamp)
		if !ok {
			t.Fatal(stamp)
		}
		wall, logical := new(big.Int), new(big.Int)
		scale := big.NewInt(10000000000)
		wall.QuoRem(r.Mul(r, new(big.Rat).SetInt(scale)).Num(), scale, logical)
		return wall.Lsh(wall, 31).Add(wall, logical)
	}
	lo, hi := ticks(low), ticks(high)
	for probes := 1; lo.Cmp(hi) <= 0; probes++ {
		mid := new(big.Int).Add(lo, hi)
		mid.Rsh(mid, 1)
		wall := new(big.Int).Rsh(mid, 31)
		at := fmt.Sprintf("%s.%010d", wall, mid.Uint64()&0x7fffffff)
		var r int64
		var stamp string
		q := "SELECT revision,crdb_internal_mvcc_timestamp::STRING FROM rk_unified AS OF SYSTEM TIME " + at + " WHERE domain=$1 AND kind=0 AND seq=0 AND key=''"
		if err := b.pool.QueryRow(t.Context(), q, b.domain).Scan(&r, &stamp); err != nil {
			t.Fatal(err)
		}
		if r == want {
			return stamp, probes
		}
		if r < want {
			lo.Add(mid, big.NewInt(1))
		} else {
			hi.Sub(ticks(stamp), big.NewInt(1))
		}
	}
	t.Fatalf("missing revision %d", want)
	return "", 0
}

func TestCounterLookup(t *testing.T) {
	if os.Getenv("RK_LAYOUT_BENCH") == "" {
		t.Skip("counter history experiment")
	}
	db, _ := openDatabase(t, "", false)
	b := scope(t, db, "pods")
	ctx := t.Context()
	key := benchDomain + "/bench/a"
	r, err := b.Create(ctx, key, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for r < 1025 {
		next, _, ok, e := b.Update(ctx, key, []byte(fmt.Sprint(r+1)), r, 0)
		if !ok || e != nil {
			t.Fatal(next, ok, e)
		}
		r = next
	}
	anchor := func(rev int64) string {
		stamp, e := b.anchorTime(ctx, rev)
		if e != nil {
			t.Fatal(e)
		}
		return stamp
	}
	// Give binary search the endpoints for free. Sparse search fetches two
	// checkpoints per interval. Regular anchors are the exact-time oracle.
	lo, hi := anchor(1), anchor(r)
	for _, stride := range []int64{1, 64, 1024} {
		var times []time.Duration
		probes := 0
		for i := range 100 {
			rev := int64((i*79)%1023) + 2
			expected := anchor(rev)
			started := time.Now()
			var got string
			if stride == 1 {
				got = anchor(rev)
			} else {
				left, right := lo, hi
				if stride == 64 {
					base := 1 + ((rev-1)/stride)*stride
					left, right = anchor(base), anchor(base+stride)
				}
				var n int
				got, n = probeTimestamp(t, b, rev, left, right)
				probes += n
			}
			times = append(times, time.Since(started))
			if compareHLC(got, expected) != 0 {
				t.Fatalf("revision %d got %s want %s", rev, got, expected)
			}
		}
		slices.Sort(times)
		t.Logf("stride %d probes %.2f p50 %v p99 %v", stride, float64(probes)/100, times[50], times[98])
	}
}

func TestCompactionIndependentOfCounter(t *testing.T) {
	db, _ := openDatabase(t, "", false)
	b := scope(t, db, "pods")
	b.history = time.Nanosecond
	ctx := t.Context()
	key := benchDomain + "/default/a"
	r, err := b.Create(ctx, key, []byte("one"), 0)
	if err != nil {
		t.Fatal(err)
	}
	next, _, ok, err := b.Update(ctx, key, []byte("two"), r, 0)
	if !ok || err != nil {
		t.Fatal(err)
	}
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT revision FROM rk_unified WHERE kind=0 AND domain=$1 FOR UPDATE", b.domain); err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	n, err := b.pruneBatch(deadline, b.domain)
	if err != nil || n != next {
		t.Fatalf("prune blocked by counter: %d %v", n, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = b.anchorTime(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err = b.anchorTime(ctx, r); err == nil {
		t.Fatal("obsolete anchor retained")
	}
	tx, err = b.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT revision FROM rk_unified WHERE kind=3 AND domain=$1 FOR UPDATE", b.domain); err != nil {
		t.Fatal(err)
	}
	after, _, ok, err := b.Update(deadline, key, []byte("three"), next, 0)
	if err != nil || !ok || after != next+1 {
		t.Fatalf("writer blocked by watermark: %d %v", after, err)
	}
}
