package cockroach

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
)

func (b *backend) retry(ctx context.Context, fn func(pgx.Tx) error) error {
	for attempt := 0; ; attempt++ {
		tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
		if err != nil {
			return err
		}
		err = fn(tx)
		if err == nil {
			err = tx.Commit(ctx)
		}
		_ = tx.Rollback(ctx)
		var pe *pgconn.PgError
		if !errors.As(err, &pe) || pe.Code != "40001" || attempt >= 20 {
			return err
		}
		b.metrics.WithLabelValues("transaction_retry").Inc()
		delay := time.Duration(1<<min(attempt, 7)) * time.Millisecond
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

type scanner interface{ Scan(...any) error }

const columns = `key,value,create_revision,mod_revision,version,lease`

func scanKV(row scanner) (*server.KeyValue, error) {
	kv := &server.KeyValue{}
	var key []byte
	err := row.Scan(&key, &kv.Value, &kv.CreateRevision, &kv.ModRevision, &kv.Version, &kv.Lease)
	kv.Key = string(key)
	return kv, err
}

// Lock the resource counter before reading the object so the comparison and
// the next revision are ordered with every other writer in this domain.
func (b *backend) lockForWrite(ctx context.Context, tx pgx.Tx, key string) (int64, *server.KeyValue, error) {
	var rev int64
	if err := tx.QueryRow(ctx, `SELECT revision FROM rk_domains WHERE domain=$1 FOR UPDATE`, b.domain).Scan(&rev); err != nil {
		return 0, nil, err
	}
	current, err := scanKV(tx.QueryRow(ctx, `SELECT `+columns+` FROM rk_versions WHERE domain=$1 AND key=$2 AND until_revision IS NULL`, b.domain, []byte(key)))
	if errors.Is(err, pgx.ErrNoRows) {
		return rev, nil, nil
	}
	return rev, current, err
}

// Keep write times monotonic within the domain so that a retained revision
// can never depend on a predecessor that is already eligible for TTL.
func (b *backend) nextRevision(ctx context.Context, tx pgx.Tx, current int64) (int64, time.Time, error) {
	if current == math.MaxInt64 {
		return current, time.Time{}, errors.New("resource revision exhausted")
	}
	var written time.Time
	err := tx.QueryRow(ctx, `UPDATE rk_domains SET revision=revision+1, written_at=greatest(written_at,statement_timestamp())
 WHERE domain=$1 RETURNING written_at`, b.domain).Scan(&written)
	return current + 1, written, err
}

func (b *backend) closeVersion(ctx context.Context, tx pgx.Tx, previous, next int64, written time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE rk_versions SET until_revision=$3,purge_at=$4
 WHERE domain=$1 AND mod_revision=$2`, b.domain, previous, next, written.Add(b.history))
	return err
}

func (b *backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	defer prometheus.NewTimer(b.latency.WithLabelValues("create")).ObserveDuration()
	scoped, err := b.scopedRange(ctx, key, "")
	if err != nil {
		return 0, err
	}
	if value == nil {
		value = []byte{}
	}
	var rev int64
	err = b.retry(ctx, func(tx pgx.Tx) error {
		var current *server.KeyValue
		var err error
		rev, current, err = scoped.lockForWrite(ctx, tx, key)
		if err != nil {
			return err
		}
		if current != nil {
			return server.ErrKeyExists
		}
		var written time.Time
		rev, written, err = scoped.nextRevision(ctx, tx, rev)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO rk_versions
   (domain,key,value,create_revision,mod_revision,version,lease,expires_at,written_at)
   VALUES ($1,$2,$3,$4,$4,1,$5,CASE WHEN $5::INT8>0 THEN now()+$5*INTERVAL '1 second' ELSE NULL END,$6)`, scoped.domain, []byte(key), value, rev, lease, written)
		return err
	})
	if err == nil {
		b.metrics.WithLabelValues("create").Inc()
	}
	return rev, err
}

func (b *backend) Update(ctx context.Context, key string, value []byte, expected, lease int64) (int64, *server.KeyValue, bool, error) {
	defer prometheus.NewTimer(b.latency.WithLabelValues("update")).ObserveDuration()
	scoped, err := b.scopedRange(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	if value == nil {
		value = []byte{}
	}
	var rev int64
	var kv *server.KeyValue
	var updated bool
	err = b.retry(ctx, func(tx pgx.Tx) error {
		var err error
		rev, kv, err = scoped.lockForWrite(ctx, tx, key)
		if err != nil {
			return err
		}
		updated = kv != nil && kv.ModRevision == expected
		if !updated {
			return nil
		}
		var written time.Time
		rev, written, err = scoped.nextRevision(ctx, tx, rev)
		if err != nil {
			return err
		}
		if err := scoped.closeVersion(ctx, tx, kv.ModRevision, rev, written); err != nil {
			return err
		}
		kv, err = scanKV(tx.QueryRow(ctx, `INSERT INTO rk_versions
        (domain,key,value,create_revision,mod_revision,version,lease,expires_at,previous_revision,written_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,CASE WHEN $7::INT8>0 THEN now()+$7*INTERVAL '1 second' END,$8,$9)
        RETURNING `+columns, scoped.domain, []byte(key), value, kv.CreateRevision, rev, kv.Version+1, lease, kv.ModRevision, written))
		return err
	})
	if err != nil {
		return rev, nil, false, err
	}
	if updated {
		b.metrics.WithLabelValues("update").Inc()
	}
	return rev, kv, updated, nil
}

func (b *backend) Delete(ctx context.Context, key string, expected int64) (int64, *server.KeyValue, bool, error) {
	defer prometheus.NewTimer(b.latency.WithLabelValues("delete")).ObserveDuration()
	scoped, err := b.scopedRange(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	var rev int64
	var previous *server.KeyValue
	var deleted bool
	err = b.retry(ctx, func(tx pgx.Tx) error {
		var err error
		rev, previous, err = scoped.lockForWrite(ctx, tx, key)
		if err != nil {
			return err
		}
		deleted = previous != nil && (expected == 0 || previous.ModRevision == expected)
		if !deleted {
			return nil
		}
		var written time.Time
		rev, written, err = scoped.nextRevision(ctx, tx, rev)
		if err != nil {
			return err
		}
		if err := scoped.closeVersion(ctx, tx, previous.ModRevision, rev, written); err != nil {
			return err
		}
		// A tombstone has an empty validity interval. Its predecessor holds
		// the deleted value until the tombstone itself expires.
		_, err = tx.Exec(ctx, `INSERT INTO rk_versions
        (domain,key,value,create_revision,mod_revision,version,lease,previous_revision,written_at,until_revision,purge_at)
        VALUES ($1,$2,''::BYTES,$3,$4,$5,$6,$7,$8,$4,$9)`,
			scoped.domain, []byte(key), previous.CreateRevision, rev, previous.Version, previous.Lease, previous.ModRevision, written, written.Add(b.history))
		return err
	})
	if err != nil {
		return rev, nil, false, err
	}
	if deleted {
		b.metrics.WithLabelValues("delete").Inc()
	}
	return rev, previous, deleted, nil
}

// Read the counter and version rows in one snapshot. Exact reads at the
// current revision remain possible even after an idle period.
func (b *backend) snapshot(ctx context.Context, requested int64) (pgx.Tx, int64, error) {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, err
	}
	var current int64
	err = tx.QueryRow(ctx, `SELECT revision FROM rk_domains WHERE domain=$1`, b.domain).Scan(&current)
	if err == nil && requested > current {
		err = server.ErrFutureRev
	}
	if err == nil && requested > 0 && requested < current {
		err = b.checkHistory(ctx, tx, requested)
	}
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, current, err
	}
	return tx, current, nil
}

func (b *backend) checkHistory(ctx context.Context, tx pgx.Tx, rev int64) error {
	// Revision 1 is the synthetic empty state. Its first successor records
	// when that state ended.
	lookup := rev
	if lookup == 1 {
		lookup = 2
	}
	var retained bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM rk_versions WHERE domain=$1 AND mod_revision=$2
 AND written_at > now() - $3::FLOAT8 * INTERVAL '1 second')`, b.domain, lookup, b.history.Seconds()).Scan(&retained)
	if err == nil && !retained {
		return server.ErrCompacted
	}
	return err
}

func (b *backend) scopedRange(ctx context.Context, key, end string) (*backend, error) {
	d, err := b.resource(key, end)
	if err != nil {
		return nil, err
	}
	if err := b.ensure(ctx, d); err != nil {
		return nil, err
	}
	return &backend{store: b.store, domain: d}, nil
}

func (b *backend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	rev, kvs, err := b.List(ctx, key, "", 1, revision, keysOnly)
	if err != nil || len(kvs) == 0 {
		return rev, nil, err
	}
	return rev, kvs[0], nil
}

func versionRange(key, end string, revision, current int64) (string, []any) {
	where, args := rangeSQL(key, end)
	if revision == 0 || revision == current {
		return "until_revision IS NULL AND " + where, args
	}
	pos := len(args) + 2
	return fmt.Sprintf("mod_revision <= $%d AND (until_revision IS NULL OR until_revision > $%d) AND ", pos, pos) + where, append(args, revision)
}

func rangeSQL(key, end string) (string, []any) {
	if end == "" {
		return "key=$2", []any{[]byte(key)}
	}
	return "key>=$2 AND key<$3", []any{[]byte(key), []byte(end)}
}

func (b *backend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	b, err := b.scopedRange(ctx, key, end)
	if err != nil {
		return 0, nil, err
	}
	tx, current, err := b.snapshot(ctx, revision)
	if err != nil {
		return current, nil, err
	}
	defer tx.Rollback(ctx)
	where, args := versionRange(key, end, revision, current)
	args = append([]any{b.domain}, args...)
	cols := columns
	if keysOnly {
		cols = `key,''::BYTES,create_revision,mod_revision,version,lease`
	}
	query := `SELECT ` + cols + ` FROM rk_versions WHERE domain=$1 AND ` + where + ` ORDER BY key`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return current, nil, err
	}
	defer rows.Close()
	var kvs []*server.KeyValue
	for rows.Next() {
		kv, err := scanKV(rows)
		if err != nil {
			return current, nil, err
		}
		kvs = append(kvs, kv)
	}
	return current, kvs, rows.Err()
}

func (b *backend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	b, err := b.scopedRange(ctx, key, end)
	if err != nil {
		return 0, 0, err
	}
	tx, current, err := b.snapshot(ctx, revision)
	if err != nil {
		return current, 0, err
	}
	defer tx.Rollback(ctx)
	where, args := versionRange(key, end, revision, current)
	var count int64
	err = tx.QueryRow(ctx, `SELECT count(*) FROM rk_versions WHERE domain=$1 AND `+where, append([]any{b.domain}, args...)...).Scan(&count)
	return current, count, err
}

func (b *backend) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	kvc, errc := make(chan *server.KeyValue), make(chan error, 1)
	fail := func(rev int64, err error) server.ListResult {
		errc <- err
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
	}
	b, err := b.scopedRange(ctx, key, end)
	if err != nil {
		return fail(0, err)
	}
	tx, rev, err := b.snapshot(ctx, revision)
	if err != nil {
		return fail(rev, err)
	}
	where, args := versionRange(key, end, revision, rev)
	args = append([]any{b.domain}, args...)
	cols := columns
	if keysOnly {
		cols = `key,''::BYTES,create_revision,mod_revision,version,lease`
	}
	query := `SELECT ` + cols + ` FROM rk_versions WHERE domain=$1 AND ` + where + ` ORDER BY key`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		_ = tx.Rollback(ctx)
		return fail(rev, err)
	}
	go func() {
		defer tx.Rollback(ctx)
		defer rows.Close()
		defer close(kvc)
		defer close(errc)
		for rows.Next() {
			kv, err := scanKV(rows)
			if err != nil {
				errc <- err
				return
			}
			select {
			case kvc <- kv:
			case <-ctx.Done():
				errc <- ctx.Err()
				return
			}
		}
		if err := rows.Err(); err != nil {
			errc <- err
		}
	}()
	return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
}
