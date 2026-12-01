package cockroach

import (
	"context"

	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/paulgmiller/roachkine/pkg/server"
)

func testBackend(t *testing.T, params string) (*backend, func() *backend) {
	t.Helper()
	dsn := os.Getenv("KINE_COCKROACH_TEST_DSN")
	if dsn == "" {
		t.Skip("set KINE_COCKROACH_TEST_DSN to a CockroachDB v26.2 database URL")
	}
	u, err := url.Parse(strings.Replace(dsn, "cockroach://", "postgres://", 1))
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.Connect(t.Context(), u.String())
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("kine_native_%d", time.Now().UnixNano())
	if _, err := admin.Exec(t.Context(), `CREATE DATABASE `+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	if params != "" {
		u.RawQuery += "&" + params
	}
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		_, err := admin.Exec(context.Background(), `DROP DATABASE `+pgx.Identifier{name}.Sanitize()+` CASCADE`)
		if err != nil {
			t.Error(err)
		}
		admin.Close(context.Background())
	})
	open := func() *backend {
		b, err := New(ctx, wg, &Config{Endpoint: "cockroach://" + strings.TrimPrefix(u.String(), "postgres://")})
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return b.(*backend)
	}
	return open(), open
}

func scope(t *testing.T, b *backend, resource string) *backend {
	t.Helper()
	s, _, err := b.Scope(t.Context(), "/registry/"+resource+"/", "/registry/"+resource+"0")
	if err != nil {
		t.Fatal(err)
	}
	return s.(*backend)
}

func TestNativeMVCCAndIndependentCounters(t *testing.T) {
	b, open := testBackend(t, "default_transaction_isolation=read+committed")
	peer := open()
	ctx := t.Context()
	var isolation string
	if err := b.pool.QueryRow(ctx, `SHOW default_transaction_isolation`).Scan(&isolation); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(isolation, "serializable") {
		t.Fatalf("native isolation was weakened: %q", isolation)
	}
	key := "/registry/pods/default/a"
	rev, err := b.Create(ctx, key, []byte("first"), 0)
	if err != nil || rev != 2 {
		t.Fatalf("create: rev=%d err=%v", rev, err)
	}
	if _, err := b.Create(ctx, key, []byte("duplicate"), 0); !errors.Is(err, server.ErrKeyExists) {
		t.Fatal(err)
	}
	r, kv, ok, err := peer.Update(ctx, key, []byte("second"), rev, 0)
	if err != nil || !ok || r != 3 || kv.Version != 2 {
		t.Fatalf("update: %d %+v %v %v", r, kv, ok, err)
	}
	if failed, _, ok, err := b.Update(ctx, key, []byte("stale"), rev, 0); err != nil || ok || failed != r {
		t.Fatalf("CAS failure: %d %v %v", failed, ok, err)
	}
	_, old, err := b.Get(ctx, key, rev, false)
	if err != nil || old == nil || string(old.Value) != "first" {
		t.Fatalf("historical read: %+v %v", old, err)
	}
	other, err := b.Create(ctx, "/registry/deployments/default/a", []byte("independent"), 0)
	if err != nil || other != 2 {
		t.Fatalf("independent counter: %d %v", other, err)
	}
	ns, err := b.Create(ctx, "/registry/pods/other/a", []byte("same resource"), 0)
	if err != nil || ns != 4 {
		t.Fatalf("namespace counter: %d %v", ns, err)
	}
	if _, _, err := b.Scope(ctx, "/registry/pods/", "/registry/services0"); !errors.Is(err, server.ErrNotSupported) {
		t.Fatalf("cross-domain range accepted: %v", err)
	}
	if _, _, err := b.Get(ctx, key, 100, false); !errors.Is(err, server.ErrFutureRev) {
		t.Fatalf("future read: %v", err)
	}
	if _, err := b.DbSize(ctx); err != nil {
		t.Fatal(err)
	}
}

func nextEvent(t *testing.T, wr server.WatchResult) *server.Event {
	t.Helper()
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	for {
		select {
		case batch, ok := <-wr.Eventc:
			if !ok {
				select {
				case err := <-wr.Errorc:
					t.Fatalf("watch closed: %v", err)
				default:
					t.Fatal("watch closed")
				}
				return nil
			}
			if len(batch.Events) > 0 {
				return batch.Events[0]
			}
		case err := <-wr.Errorc:
			t.Fatalf("watch error: %v", err)
			return nil
		case <-timer.C:
			t.Fatal("timed out waiting for changefeed event")
			return nil
		}
	}
}

func TestNativeWatchReplayDeleteAndPeerWrites(t *testing.T) {
	b, open := testBackend(t, "")
	peer := open()
	pods := scope(t, b, "pods")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	key := "/registry/pods/default/a"
	rev, err := peer.Create(ctx, key, []byte("first"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := peer.Update(ctx, key, []byte("second"), rev, 0); err != nil {
		t.Fatal(err)
	}
	deleted, _, _, err := peer.Delete(ctx, key, 0)
	if err != nil {
		t.Fatal(err)
	}
	wr := pods.Watch(ctx, rev)
	for _, kind := range []string{"create", "update", "delete"} {
		e := nextEvent(t, wr)
		if e.KV.ModRevision != rev {
			t.Fatalf("%s revision: got %d want %d", kind, e.KV.ModRevision, rev)
		}
		if kind == "delete" && (!e.Delete || e.KV.ModRevision != deleted || string(e.PrevKV.Value) != "second") {
			t.Fatalf("delete event: %+v", e)
		}
		rev++
	}
	recreated, err := peer.Create(ctx, key, []byte("third"), 0)
	if err != nil {
		t.Fatal(err)
	}
	e := nextEvent(t, wr)
	if !e.Create || e.KV.CreateRevision != recreated || string(e.KV.Value) != "third" {
		t.Fatalf("live recreate: %+v", e)
	}
}

func TestNativeRetentionAndTTL(t *testing.T) {
	b, _ := testBackend(t, "")
	key := "/registry/events/default/a"
	rev, err := b.Create(t.Context(), key, []byte("leased"), 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	domain := scope(t, b, "events")
	event := nextEvent(t, domain.Watch(ctx, rev+1))
	if !event.Delete || event.KV.ModRevision != rev+1 || event.PrevKV == nil || string(event.PrevKV.Value) != "leased" {
		t.Fatalf("lease expiry delete event: %+v", event)
	}
	cancel()
	_, kv, err := b.Get(t.Context(), key, 0, false)
	if err != nil || kv != nil {
		t.Fatalf("TTL did not expire: %+v %v", kv, err)
	}
	// Row TTL retains the predecessor for an hour. The newest delete has no TTL.
	var correctDeadlines bool
	if err := b.pool.QueryRow(t.Context(), `SELECT
		p.purge_at = d.written_at + INTERVAL '1 hour' AND d.purge_at IS NULL
		FROM rk_versions d JOIN rk_versions p ON p.domain=d.domain AND p.mod_revision=d.previous_revision
		WHERE d.domain=$1 AND d.mod_revision=$2`, domain.domain, rev+1).Scan(&correctDeadlines); err != nil || !correctDeadlines {
		t.Fatalf("lease delete retention deadlines: match=%v err=%v", correctDeadlines, err)
	}
	// Age the fixture past the fixed retention window without waiting an hour.
	if _, err := b.pool.Exec(t.Context(), `UPDATE rk_versions SET written_at=written_at-INTERVAL '2 hours',
		purge_at=purge_at-INTERVAL '2 hours' WHERE domain=$1`, domain.domain); err != nil {
		t.Fatal(err)
	}
	_, _, err = b.Get(t.Context(), key, rev, false)
	if !errors.Is(err, server.ErrCompacted) {
		t.Fatalf("expired revision: %v", err)
	}
	// Even after the last mutation ages out, reading the current resource
	// revision must remain possible for list pagination and watch startup.
	current, err := domain.CurrentRevision(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.List(t.Context(), "/registry/events/", "/registry/events0", 0, current, false); err != nil {
		t.Fatalf("idle resource: %v", err)
	}
}

func TestTombstoneCleanupAndWatchResume(t *testing.T) {
	b, open := testBackend(t, "")
	ctx := t.Context()
	const prefix = "/registry/pods/"
	const end = "/registry/pods0"
	const key = prefix + "old"
	if _, err := b.Create(ctx, key, nil, 0); err != nil {
		t.Fatal(err)
	}
	deleted, _, ok, err := b.Delete(ctx, key, 0)
	if err != nil || !ok {
		t.Fatalf("delete: %v %v", ok, err)
	}
	// Simulate a quiet prefix after TTL has reclaimed every superseded value.
	if _, err := b.pool.Exec(ctx, `UPDATE rk_versions SET written_at=written_at-INTERVAL '2 hours'
		WHERE domain='/registry/pods'`); err != nil {
		t.Fatal(err)
	}
	if _, err := b.pool.Exec(ctx, `DELETE FROM rk_versions WHERE domain='/registry/pods' AND purge_at IS NOT NULL`); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(ctx, "/registry/services/one", nil, 0); err != nil {
		t.Fatal(err)
	}
	if n, err := b.pruneTombstones(ctx); err != nil || n != 0 {
		t.Fatalf("pruned tip: count=%d err=%v", n, err)
	}
	peer := open()
	listRev, keys, err := peer.List(ctx, prefix, end, 0, 0, false)
	if err != nil || len(keys) != 0 || listRev != deleted {
		t.Fatalf("empty list after reopen: rev=%d keys=%v err=%v", listRev, keys, err)
	}
	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := scope(t, peer, "pods").Watch(watchCtx, listRev+1)
	rev, err := b.Create(ctx, prefix+"new", nil, 0)
	if err != nil || rev != listRev+1 {
		t.Fatalf("next create: rev=%d err=%v", rev, err)
	}
	// A superseded tombstone inside the watch window still has to be replayable.
	freshDelete, _, ok, err := b.Delete(ctx, prefix+"new", rev)
	if err != nil || !ok {
		t.Fatalf("fresh delete: %v %v", ok, err)
	}
	if _, err := b.Create(ctx, prefix+"other", nil, 0); err != nil {
		t.Fatal(err)
	}
	if n, err := b.pruneTombstones(ctx); err != nil || n != 1 {
		t.Fatalf("pruning former tip: count=%d err=%v", n, err)
	}
	if e := nextEvent(t, watch); !e.Create || e.KV.ModRevision != rev {
		t.Fatalf("watch after empty list: %+v", e)
	}
	if e := nextEvent(t, watch); !e.Delete || e.KV.ModRevision != freshDelete || e.PrevKV == nil {
		t.Fatalf("fresh delete after sweep: %+v", e)
	}
}

func TestNativeResourceLocksAndConcurrentCAS(t *testing.T) {
	b, _ := testBackend(t, "")
	ctx := t.Context()
	key := "/registry/pods/default/a"
	rev, err := b.Create(ctx, key, []byte("initial"), 0)
	if err != nil {
		t.Fatal(err)
	}
	scope(t, b, "deployments")
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT mod_revision FROM rk_versions WHERE domain='/registry/pods' AND mod_revision=2 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	independentCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = b.Create(independentCtx, "/registry/deployments/default/a", []byte("independent"), 0)
	cancel()
	if err != nil {
		t.Fatalf("locked pod revision blocked deployments: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make(chan bool, 16)
	errors := make(chan error, 16)
	for range 16 {
		wg.Go(func() {
			_, _, ok, err := b.Update(ctx, key, []byte("winner"), rev, 0)
			results <- ok
			errors <- err
		})
	}
	wg.Wait()
	close(results)
	close(errors)
	var wins int
	for ok := range results {
		if ok {
			wins++
		}
	}
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	current, err := scope(t, b, "pods").CurrentRevision(ctx)
	if err != nil || wins != 1 || current != rev+1 {
		t.Fatalf("concurrent CAS: wins=%d current=%d err=%v", wins, current, err)
	}
}

func TestConcurrentCreateAndFailedComparisons(t *testing.T) {
	b, open := testBackend(t, "")
	peer := open()
	ctx := t.Context()
	const key = "/registry/pods/default/contended"
	start := make(chan struct{})
	var wg sync.WaitGroup
	var winners atomic.Int32
	writers := []*backend{b, peer}
	for i := range 12 {
		writer := writers[i%len(writers)]
		wg.Go(func() {
			<-start
			rev, err := writer.Create(ctx, key, []byte("first"), 0)
			switch {
			case err == nil:
				winners.Add(1)
			case !errors.Is(err, server.ErrKeyExists):
				t.Errorf("create: %v", err)
			}
			if rev != 2 {
				t.Errorf("create revision: got %d, want 2", rev)
			}
		})
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatalf("successful creates: got %d, want 1", winners.Load())
	}
	rev, err := peer.Create(ctx, key+"-other", nil, 0)
	if err != nil || rev != 3 {
		t.Fatalf("next create: rev=%d err=%v", rev, err)
	}
	if got, err := b.Create(ctx, key, nil, 0); !errors.Is(err, server.ErrKeyExists) || got != rev {
		t.Fatalf("duplicate create: rev=%d err=%v", got, err)
	}
	if got, kv, ok, err := b.Update(ctx, key, nil, rev, 0); err != nil || ok || got != rev || kv == nil || kv.ModRevision != 2 {
		t.Fatalf("stale update: rev=%d kv=%+v ok=%v err=%v", got, kv, ok, err)
	}
	if got, kv, ok, err := peer.Delete(ctx, key, rev); err != nil || ok || got != rev || kv == nil || kv.ModRevision != 2 {
		t.Fatalf("stale delete: rev=%d kv=%+v ok=%v err=%v", got, kv, ok, err)
	}
	if got, _, ok, err := b.Delete(ctx, key, 2); err != nil || !ok || got != rev+1 {
		t.Fatalf("delete after failed comparisons: rev=%d ok=%v err=%v", got, ok, err)
	}
}

func TestNativeRejectsLegacySQLLogDatabase(t *testing.T) {
	b, _ := testBackend(t, "")
	if _, err := b.pool.Exec(t.Context(), `CREATE TABLE kine (id INT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	config := b.pool.Config().ConnConfig.ConnString()
	wg := &sync.WaitGroup{}
	_, err := New(t.Context(), wg, &Config{Endpoint: "cockroach://" + strings.TrimPrefix(config, "postgres://")})
	if err == nil || !strings.Contains(err.Error(), "migration is not supported") {
		t.Fatalf("legacy database was not rejected: %v", err)
	}
	wg.Wait()
}

// Supersession starts the old value's retention window. The creation time
// can be arbitrarily old when an idle resource is next modified.
func TestRetainSupersededIdleValue(t *testing.T) {
	b, _ := testBackend(t, "")
	ctx := t.Context()
	key := "/registry/pods/default/idle"
	first, err := b.Create(ctx, key, []byte("idle"), 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.pool.Exec(ctx, `UPDATE rk_versions SET written_at=written_at-INTERVAL '2 hours'
		WHERE domain='/registry/pods' AND mod_revision=$1`, first); err != nil {
		t.Fatal(err)
	}
	next, _, ok, err := b.Update(ctx, key, []byte("new"), first, 0)
	if err != nil || !ok {
		t.Fatalf("update: %v %v", ok, err)
	}
	_, kv, err := b.Get(ctx, key, first, false)
	if err != nil || kv == nil || string(kv.Value) != "idle" {
		t.Fatalf("previous state: %+v %v", kv, err)
	}
	event := nextEvent(t, scope(t, b, "pods").Watch(ctx, next))
	if event.PrevKV == nil || string(event.PrevKV.Value) != "idle" {
		t.Fatalf("missing before-image: %+v", event)
	}
}
