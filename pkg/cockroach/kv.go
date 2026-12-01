package cockroach

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
)

var hlcPattern = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

func translate(err error) error {
	if err == nil {
		return nil
	}
	// SQLSTATE 72000 is snapshot_too_old; older releases also surface the
	// GC threshold as an XX000 error. Do not translate unrelated SQL errors.
	var pe *pgconn.PgError
	if errors.As(err, &pe) && (pe.Code == "72000" || strings.Contains(pe.Message, "must be after replica GC threshold") || strings.Contains(pe.Message, "must be after GC threshold")) {
		return server.ErrCompacted
	}
	return err
}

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
			return translate(err)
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
	if err := tx.QueryRow(ctx, `SELECT revision FROM kine_crdb_domains WHERE domain=$1 FOR UPDATE`, b.domain).Scan(&rev); err != nil {
		return 0, nil, err
	}
	current, err := scanKV(tx.QueryRow(ctx, `SELECT `+columns+` FROM kine_crdb_objects WHERE domain=$1 AND key=$2`, b.domain, []byte(key)))
	if errors.Is(err, pgx.ErrNoRows) {
		return rev, nil, nil
	}
	return rev, current, err
}

// recordRevision advances the counter and creates the watch anchor in the
// same transaction as the object write.
func (b *backend) recordRevision(ctx context.Context, tx pgx.Tx, current int64, key, operation string) (int64, error) {
	if current == math.MaxInt64 {
		return current, errors.New("resource revision exhausted")
	}
	next := current + 1
	if _, err := tx.Exec(ctx, `UPDATE kine_crdb_domains SET revision=$2 WHERE domain=$1`, b.domain, next); err != nil {
		return next, err
	}
	_, err := tx.Exec(ctx, `INSERT INTO kine_crdb_anchors(domain,revision,key,operation) VALUES ($1,$2,$3,$4)`, b.domain, next, []byte(key), operation)
	return next, err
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
		rev, err = scoped.recordRevision(ctx, tx, rev, key, "create")
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO kine_crdb_objects
   (domain,key,value,create_revision,mod_revision,version,lease,expires_at)
   VALUES ($1,$2,$3,$4,$4,1,$5,CASE WHEN $5::INT8>0 THEN now()+$5*INTERVAL '1 second' ELSE NULL END)`,
			scoped.domain, []byte(key), value, rev, lease)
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
		rev, err = scoped.recordRevision(ctx, tx, rev, key, "update")
		if err != nil {
			return err
		}
		kv, err = scanKV(tx.QueryRow(ctx, `UPDATE kine_crdb_objects
   SET value=$3, mod_revision=$4, version=version+1, lease=$5,
       expires_at=CASE WHEN $5::INT8>0 THEN now()+$5*INTERVAL '1 second' ELSE NULL END
   WHERE domain=$1 AND key=$2 RETURNING `+columns, scoped.domain, []byte(key), value, rev, lease))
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
		rev, err = scoped.recordRevision(ctx, tx, rev, key, "delete")
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM kine_crdb_objects WHERE domain=$1 AND key=$2`, scoped.domain, []byte(key))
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

// anchorTime must be called after the writing transaction has committed. The
// hidden MVCC timestamp inside that transaction may still be provisional.
func (b *backend) anchorTime(ctx context.Context, revision int64) (string, error) {
	var timestamp string
	err := b.pool.QueryRow(ctx, `SELECT crdb_internal_mvcc_timestamp::STRING FROM kine_crdb_anchors WHERE domain=$1 AND revision=$2`, b.domain, revision).Scan(&timestamp)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", server.ErrCompacted
	}
	if err != nil {
		return "", translate(err)
	}
	if !hlcPattern.MatchString(timestamp) {
		return "", errors.New("invalid database HLC timestamp")
	}
	return timestamp, nil
}

// snapshot returns a transaction pinned to exactly one resource revision. For
// an idle resource the current state can be read now, even if its last mutation
// predates the GC window. Later mutations map back to the exact anchor time.
func (b *backend) snapshot(ctx context.Context, requested int64) (pgx.Tx, int64, error) {
	tx, err := b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, 0, err
	}
	var current, compact int64
	err = tx.QueryRow(ctx, `SELECT revision,compact_revision FROM kine_crdb_domains WHERE domain=$1`, b.domain).Scan(&current, &compact)
	if err != nil {
		_ = tx.Rollback(ctx)
		return nil, 0, err
	}
	if requested > current {
		_ = tx.Rollback(ctx)
		return nil, current, server.ErrFutureRev
	}
	if requested <= 0 || requested == current {
		return tx, current, nil
	}
	_ = tx.Rollback(ctx)
	if requested <= compact {
		return nil, current, server.ErrCompacted
	}
	timestamp, err := b.anchorTime(ctx, requested)
	if err != nil {
		return nil, current, err
	}
	// Timestamp interpolation is restricted to a decimal emitted by CockroachDB.
	tx, err = b.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, current, err
	}
	if _, err = tx.Exec(ctx, `SET TRANSACTION AS OF SYSTEM TIME `+timestamp); err != nil {
		_ = tx.Rollback(ctx)
		return nil, current, translate(err)
	}
	return tx, current, nil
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
	where, args := rangeSQL(key, end)
	args = append([]any{b.domain}, args...)
	cols := columns
	if keysOnly {
		cols = `key,''::BYTES,create_revision,mod_revision,version,lease`
	}
	query := `SELECT ` + cols + ` FROM kine_crdb_objects WHERE domain=$1 AND ` + where + ` ORDER BY key`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return current, nil, translate(err)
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
	return current, kvs, translate(rows.Err())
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
	where, args := rangeSQL(key, end)
	var count int64
	err = tx.QueryRow(ctx, `SELECT count(*) FROM kine_crdb_objects WHERE domain=$1 AND `+where, append([]any{b.domain}, args...)...).Scan(&count)
	return current, count, translate(err)
}

func (b *backend) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	kvc, errc := make(chan *server.KeyValue), make(chan error, 1)
	fail := func(rev int64, err error) server.ListResult {
		errc <- translate(err)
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
	where, args := rangeSQL(key, end)
	args = append([]any{b.domain}, args...)
	cols := columns
	if keysOnly {
		cols = `key,''::BYTES,create_revision,mod_revision,version,lease`
	}
	query := `SELECT ` + cols + ` FROM kine_crdb_objects WHERE domain=$1 AND ` + where + ` ORDER BY key`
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
			errc <- translate(err)
		}
	}()
	return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
}
