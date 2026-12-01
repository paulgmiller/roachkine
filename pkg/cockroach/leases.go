package cockroach

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sirupsen/logrus"
)

// Lease expiry is a logical delete. Watchers need its revision and previous value.
// TODO: Investigate using CockroachDB row TTL to drive lease expiry while
// atomically recording the delete revision and retaining the previous value for watches.
func (b *backend) runLeaseExpiry(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.deleteExpiredLeases(ctx); err != nil && ctx.Err() == nil {
				logrus.Warnf("cockroach lease expiry: %v", err)
			}
		}
	}
}

func (b *backend) deleteExpiredLeases(ctx context.Context) error {
	rows, err := b.pool.Query(ctx, `SELECT key, mod_revision FROM rk_versions
		WHERE until_revision IS NULL AND expires_at <= now() ORDER BY expires_at LIMIT 1000`)
	if err != nil {
		return err
	}
	type leasedKey struct {
		Key         []byte
		ModRevision int64
	}
	expired, err := pgx.CollectRows(rows, pgx.RowToStructByPos[leasedKey])
	if err != nil {
		return err
	}
	for _, key := range expired {
		// A concurrent renewal or another worker's delete changes the revision.
		if _, _, _, err := b.Delete(ctx, string(key.Key), key.ModRevision); err != nil {
			return err
		}
	}
	return nil
}
