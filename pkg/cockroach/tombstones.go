package cockroach

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
)

const tombstoneBatchSize = 1000

// Remove expired delete events in batches. The newest revision in each domain
// is the list/watch cursor, even after the last live key has been deleted.
func (b *backend) pruneTombstones(ctx context.Context) (int64, error) {
	tag, err := b.pool.Exec(ctx, `DELETE FROM rk_versions WHERE (domain, mod_revision) IN (
		SELECT d.domain, d.mod_revision FROM rk_versions AS d
		WHERE d.until_revision = d.mod_revision
		  AND d.written_at <= now() - $1::FLOAT8 * INTERVAL '1 second'
		  AND EXISTS (SELECT 1 FROM rk_versions AS newer
		              WHERE newer.domain = d.domain AND newer.mod_revision > d.mod_revision)
		ORDER BY d.written_at LIMIT $2
	)`, historyRetention.Seconds(), tombstoneBatchSize)
	return tag.RowsAffected(), err
}

func (b *backend) runTombstoneCleanup(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				n, err := b.pruneTombstones(ctx)
				if err != nil {
					if ctx.Err() == nil {
						logrus.Warnf("cockroach tombstone cleanup: %v", err)
					}
					break
				}
				if n < tombstoneBatchSize {
					break
				}
			}
		}
	}
}
