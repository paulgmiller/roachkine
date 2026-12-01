package cockroach

import (
	"context"
	"time"

	"github.com/paulgmiller/roachkine/pkg/server"
)

// Read replay and live events with the same inclusive cursor. Each page has
// its own consistent view of the latest revision, retention window and before-images.
func (b *backend) watchPage(ctx context.Context, next int64) (server.EventBatch, error) {
	tx, current, err := b.snapshot(ctx, 0)
	if err != nil {
		return server.EventBatch{}, err
	}
	defer tx.Rollback(ctx)
	batch := server.EventBatch{CurrentRev: next - 1}
	if next > current {
		return batch, nil
	}
	if err := b.checkHistory(ctx, tx, next); err != nil {
		return batch, err
	}
	rows, err := tx.Query(ctx, `SELECT v.key,v.value,v.create_revision,v.mod_revision,v.version,v.lease,
 (v.until_revision=v.mod_revision) IS TRUE, coalesce(v.previous_revision,0),
 p.value,coalesce(p.mod_revision,0),coalesce(p.version,0),coalesce(p.lease,0)
 FROM rk_versions v LEFT JOIN rk_versions p
 ON p.domain=v.domain AND p.mod_revision=v.previous_revision
 WHERE v.domain=$1 AND v.mod_revision >= $2 ORDER BY v.mod_revision LIMIT 32`, b.domain, next)
	if err != nil {
		return batch, err
	}
	defer rows.Close()
	for rows.Next() {
		var key []byte
		var previousRev int64
		var kv, prev server.KeyValue
		var deleted bool
		if err := rows.Scan(&key, &kv.Value, &kv.CreateRevision, &kv.ModRevision, &kv.Version, &kv.Lease, &deleted, &previousRev,
			&prev.Value, &prev.ModRevision, &prev.Version, &prev.Lease); err != nil {
			return batch, err
		}
		if kv.ModRevision != batch.CurrentRev+1 || prev.ModRevision != previousRev {
			return batch, server.ErrCompacted
		}
		kv.Key = string(key)
		event := &server.Event{KV: &kv, Create: previousRev == 0, Delete: deleted}
		if previousRev != 0 {
			prev.Key, prev.CreateRevision = kv.Key, kv.CreateRevision
			event.PrevKV = &prev
			if deleted {
				kv.Value = prev.Value
			}
		}
		batch.CurrentRev = kv.ModRevision
		batch.Events = append(batch.Events, event)
	}
	if err := rows.Err(); err != nil {
		return batch, err
	}
	if len(batch.Events) == 0 {
		return batch, server.ErrCompacted
	}
	return batch, nil
}

func (b *backend) Watch(ctx context.Context, revision int64) server.WatchResult {
	events, errs := make(chan server.EventBatch), make(chan error, 1)
	wr := server.WatchResult{Eventc: events, Errorc: errs}
	current, err := b.CurrentRevision(ctx)
	wr.CurrentRevision = current
	if b.domain == "" {
		err = server.ErrNotSupported
	}
	if revision == 0 {
		revision = current + 1
	}
	next := max(revision, int64(2)) // revision one is the empty domain
	var batch server.EventBatch
	if err == nil && next <= current {
		batch, err = b.watchPage(ctx, next)
	}
	if err != nil {
		if err == server.ErrCompacted {
			wr.CompactRevision = revision
		}
		errs <- err
		close(events)
		close(errs)
		return wr
	}
	if len(batch.Events) == 0 {
		batch.CurrentRev = min(current, next-1)
	}
	go func() {
		ctx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(b.ctx, cancel)
		defer stop()
		defer cancel()
		defer close(events)
		defer close(errs)
		// Cap the time a stalled consumer can hold a page.
		sendOne := func(batch server.EventBatch) bool {
			select {
			case events <- batch:
				return true
			case <-ctx.Done():
				return false
			case <-time.After(5 * time.Second):
				errs <- server.ErrGRPCUnhealthy
				return false
			}
		}
		send := func(page server.EventBatch) bool {
			if len(page.Events) == 0 {
				return sendOne(page)
			}
			for i, event := range page.Events {
				if !sendOne(server.EventBatch{CurrentRev: event.KV.ModRevision, Events: page.Events[i : i+1]}) {
					return false
				}
			}
			return true
		}
		if !send(batch) {
			return
		}
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			next = max(next, batch.CurrentRev+1)
			if len(batch.Events) < 32 {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
			batch, err = b.watchPage(ctx, next)
			if err != nil {
				errs <- err
				return
			}
			if len(batch.Events) > 0 && !send(batch) {
				return
			}
		}
	}()
	return wr
}
