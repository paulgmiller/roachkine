package unified

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
)

func TestReadRetry(t *testing.T) {
	b := &backend{store: &store{metrics: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "retries_total", Help: "Test retries"}, []string{"operation"})}}
	aborted := &pgconn.PgError{Code: "40001"}
	calls := 0
	rev, rows, err := readWithRetry(t.Context(), b, func() (int64, []string, error) {
		calls++
		if calls == 1 {
			return 2, []string{"aborted"}, aborted
		}
		return 3, []string{"ok"}, nil
	})
	if err != nil || rev != 3 || len(rows) != 1 || rows[0] != "ok" || calls != 2 {
		t.Fatal(rev, rows, err, calls)
	}
	calls = 0
	rev, rows, err = readWithRetry(t.Context(), b, func() (int64, []string, error) {
		calls++
		return 4, []string{"discard"}, server.ErrCompacted
	})
	if !errors.Is(err, server.ErrCompacted) || rev != 4 || rows != nil || calls != 1 {
		t.Fatal(rev, rows, err, calls)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, _, err = readWithRetry(ctx, b, func() (int64, int, error) { cancel(); return 0, 0, aborted })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestNativeStreamSnapshot(t *testing.T) {
	b, _ := testBackend(t, "")
	ctx := t.Context()
	const start = "/registry/pods/stream/"
	const end = "/registry/pods/stream0"
	empty := b.ListStream(ctx, start, end, 0, 0, false)
	if _, ok := <-empty.KVc; ok || empty.CurrentRevision != 1 {
		t.Fatal("empty stream returned data or wrong revision")
	}
	if err := <-empty.Errorc; err != nil {
		t.Fatal(err)
	}
	first, err := b.Create(ctx, start+"a", []byte("one"), 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.Create(ctx, start+"b", []byte("two"), 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		rev, limit int64
		want       int
	}{{0, 0, 2}, {0, 1, 1}, {first, 0, 1}} {
		result := b.ListStream(ctx, start, end, tc.limit, tc.rev, false)
		n := 0
		for kv := range result.KVc {
			if n >= tc.want || kv.ModRevision != first+int64(n) {
				t.Fatalf("bad stream row: %+v", kv)
			}
			n++
		}
		if err := <-result.Errorc; err != nil || n != tc.want || result.CurrentRevision != second {
			t.Fatal(err, n, result.CurrentRevision)
		}
	}
	future := b.ListStream(ctx, start, end, 0, second+1, false)
	if err := <-future.Errorc; !errors.Is(err, server.ErrFutureRev) {
		t.Fatal(err)
	}
}
