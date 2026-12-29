package unified

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/paulgmiller/roachkine/pkg/server"
)

func lookupTime(t *testing.T, b *backend, r int64) (string, error) {
	var h head
	if err := h.read(t.Context(), b.pool, b.domain); err != nil {
		t.Fatal(err)
	}
	return b.resolve(t.Context(), h, r, "read")
}

func TestLogicalClockBoundary(t *testing.T) {
	for _, str := range []string{"100.0000000000", "100.0000000001", "100.2147483647"} {
		if decimalHLC(ticks(str)) != str {
			t.Fatal(str)
		}
	}
	if ticks("100.2147483648") != nil {
		t.Fatal("accepted invalid logical clock")
	}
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

	var h head
	if err := h.read(ctx, b.pool, b.domain); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"cold", "warm"} {
		var times []time.Duration
		for i := range 100 {
			rev := int64((i*79)%1023) + 2
			started := time.Now()
			stamp, e := b.resolve(ctx, h, rev, "read")
			times = append(times, time.Since(started))
			if e != nil {
				t.Fatal(rev, e)
			}
			var mod int64
			var actual string
			if err := b.pool.QueryRow(ctx, "SELECT mod_revision,crdb_internal_mvcc_timestamp::STRING FROM rk_unified AS OF SYSTEM TIME "+stamp+" WHERE kind=2 AND domain=$1 AND key=$2", b.domain, []byte(key)).Scan(&mod, &actual); err != nil || mod != rev || compareHLC(actual, stamp) != 0 {
				t.Fatal(err, rev, mod, stamp, actual)
			}
		}
		slices.Sort(times)
		t.Log(mode, times[50], times[98])
	}
}

func TestColdHistoryAfterRestart(t *testing.T) {
	db, open := testBackend(t, "")
	ctx := t.Context()
	key := benchDomain + "/default/reused"
	r, err := db.Create(ctx, key, []byte("old"), 0)
	if err != nil {
		t.Fatal(err)
	}
	del, _, ok, err := db.Delete(ctx, key, r)
	if err != nil || !ok {
		t.Fatal(del, ok, err)
	}
	next, err := db.Create(ctx, key, []byte("new"), 0)
	if err != nil {
		t.Fatal(err)
	}
	peer := scope(t, open(), "pods")
	if peer.recent.get(peer.domain, del) != "" {
		t.Fatal("expected cold cache")
	}
	wr := peer.Watch(ctx, del)
	if ev := nextEvent(t, wr); !ev.Delete || ev.KV.ModRevision != del || string(ev.PrevKV.Value) != "old" {
		t.Fatal(ev)
	}
	if ev := nextEvent(t, wr); !ev.Create || ev.KV.ModRevision != next || string(ev.KV.Value) != "new" {
		t.Fatal(ev)
	}
	for rev, want := range map[int64]string{1: "", r: "old", del: "", next: "new"} {
		_, kv, e := peer.Get(ctx, key, rev, false)
		if e != nil || (want == "" && kv != nil) || (want != "" && (kv == nil || string(kv.Value) != want)) {
			t.Fatal(rev, kv, e)
		}
	}
}

func TestStampCacheEviction(t *testing.T) {
	var c stampCache
	c.put("pods", 2, "10.0000000001")
	c.put("pods", 2+int64(len(c.slots)), "20.0000000001")
	if c.get("pods", 2) != "" || c.get("services", 2+int64(len(c.slots))) != "" {
		t.Fatal("cache returned a different revision or domain")
	}
	for input, want := range map[string]string{"101.0000000000": "100.2147483647", "101.0000000001": "101.0000000000"} {
		if got, err := rewindHLC(input); err != nil || got != want {
			t.Fatal(input, got, err)
		}
	}
}

func TestCachedHistoryExpiresEvenWithFreshHead(t *testing.T) {
	b := &backend{store: &store{history: 10 * time.Nanosecond}, domain: "pods"}
	b.recent.put("pods", 2, "100.0000000001")
	h := head{revision: 3, born: "99.0000000000", stamp: "109.0000000000", now: "110.0000000002"}
	for _, op := range []string{"read", "watch"} {
		if _, err := b.resolve(t.Context(), h, 2, op); !errors.Is(err, server.ErrCompacted) {
			t.Fatal(op, err)
		}
	}
}
