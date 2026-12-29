package unified

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/paulgmiller/roachkine/pkg/server"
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
	return b.retrySerializable(ctx, func() error {
		return pgx.BeginTxFunc(ctx, b.pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
	})
}

// A remote range may encounter a newer version inside the clock uncertainty
// interval after the head has been read. Retry the entire operation with a
// fresh snapshot. Never reuse rows from an aborted attempt.
func (b *backend) retrySerializable(ctx context.Context, fn func() error) error {
	for attempt := 0; ; attempt++ {
		err := fn()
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

func readWithRetry[T any](ctx context.Context, b *backend, read func() (int64, T, error)) (int64, T, error) {
	var revision int64
	var result T
	err := b.retrySerializable(ctx, func() error {
		var err error
		revision, result, err = read()
		return err
	})
	if err != nil {
		var zero T
		return revision, zero, err
	}
	return revision, result, nil
}

type scanner interface{ Scan(...any) error }

func (b *backend) columns(keysOnly bool) string {
	value := "value"
	if keysOnly {
		value = "''::BYTES"
	}
	return "key," + value + ",create_revision,mod_revision,version,lease"
}

func (b *backend) scanKV(row scanner) (*server.KeyValue, error) {
	kv := &server.KeyValue{}
	var key []byte
	err := row.Scan(&key, &kv.Value, &kv.CreateRevision, &kv.ModRevision, &kv.Version, &kv.Lease)
	kv.Key = string(key)
	return kv, err
}

func (b *backend) mutate(ctx context.Context, key string, value []byte, expected, lease int64, op string) (rev int64, kv *server.KeyValue, ok bool, err error) {
	start := time.Now()
	defer func() { b.latency.WithLabelValues(op).Observe(time.Since(start).Seconds()) }()
	domain, err := b.resource(key, "")
	if err != nil {
		return 0, nil, false, err
	}
	if err = b.ensure(ctx, domain); err != nil {
		return 0, nil, false, err
	}
	if value == nil {
		value = []byte{}
	}
	var previous *server.KeyValue
	err = b.retry(ctx, func(tx pgx.Tx) error {
		ok, kv = false, nil
		// Keep lock acquisition ahead of the object read, without waiting
		// for a second round trip while holding the resource lock.
		var reads pgx.Batch
		reads.Queue("SELECT revision FROM rk_unified WHERE kind=0 AND seq=0 AND key='' AND domain=$1 FOR UPDATE", domain)
		reads.Queue("SELECT "+b.columns(false)+" FROM rk_unified WHERE kind=2 AND seq=0 AND domain=$1 AND key=$2", domain, []byte(key))
		results := tx.SendBatch(ctx, &reads)
		if err := results.QueryRow().Scan(&rev); err != nil {
			_ = results.Close()
			return err
		}
		old, err := b.scanKV(results.QueryRow())
		if closeErr := results.Close(); closeErr != nil {
			return closeErr
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		exists := err == nil
		if op == "create" && exists {
			return server.ErrKeyExists
		}
		if op != "create" && (!exists || (expected != 0 && old.ModRevision != expected) || (op == "update" && old.ModRevision != expected)) {
			if exists {
				kv = old
			}
			return nil
		}
		previous = nil
		if exists {
			previous = old
		}
		var writes pgx.Batch
		if rev == int64(^uint64(0)>>1) {
			return errors.New("resource revision exhausted")
		}
		rev++
		writes.Queue(`UPDATE rk_unified SET revision=$2 WHERE kind=0 AND seq=0 AND key='' AND domain=$1`, domain, rev)
		if op == "delete" {
			kv = old
			writes.Queue(`DELETE FROM rk_unified WHERE kind=2 AND seq=0 AND domain=$1 AND key=$2`, domain, []byte(key))
		} else {
			create, version := rev, int64(1)
			if exists {
				create, version = old.CreateRevision, old.Version+1
			}
			writes.Queue(`UPSERT INTO rk_unified(domain,kind,key,value,create_revision,mod_revision,version,lease,expires_at)
			 VALUES ($1,2,$2,$3,$4,$5,$6,$7,CASE WHEN $7::INT8>0 THEN now()+$7*INTERVAL '1 second' ELSE NULL END)`, domain, []byte(key), value, create, rev, version, lease)
			kv = &server.KeyValue{Key: key, Value: value, CreateRevision: create, ModRevision: rev, Version: version, Lease: lease}
		}
		writes.Queue(`INSERT INTO rk_unified(domain,kind,seq,revision,event_key,operation) VALUES ($1,1,$2,$2,$3,$4)`, domain, rev, []byte(key), op)
		err = tx.SendBatch(ctx, &writes).Close()
		ok = err == nil
		return err
	})
	if err != nil {
		return rev, nil, false, err
	}
	if ok {
		if b.watching(domain) {
			b.publishCommit(domain, rev, op, kv, previous)
		}
		b.metrics.WithLabelValues(op).Inc()
	}
	return rev, kv, ok, nil
}

func (b *backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	rev, _, _, err := b.mutate(ctx, key, value, 0, lease, "create")
	return rev, err
}
func (b *backend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	return b.mutate(ctx, key, value, revision, lease, "update")
}
func (b *backend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	return b.mutate(ctx, key, nil, revision, 0, "delete")
}

// anchorTime must be called after the writing transaction has committed. The
// hidden MVCC timestamp inside that transaction may still be provisional.
func (b *backend) anchorTime(ctx context.Context, revision int64) (string, error) {
	var timestamp string
	err := b.pool.QueryRow(ctx, `SELECT crdb_internal_mvcc_timestamp::STRING FROM rk_unified WHERE kind=1 AND domain=$1 AND seq=$2 AND key=''`, b.domain, revision).Scan(&timestamp)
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
	err = tx.QueryRow(ctx, `SELECT c.revision,w.revision `+watermarks, b.domain).Scan(&current, &compact)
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

func (b *backend) readScope(ctx context.Context, key, end string) (*backend, error) {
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
	if revision == 0 {
		scoped, err := b.readScope(ctx, key, "")
		if err != nil {
			return 0, nil, err
		}
		return readWithRetry(ctx, scoped, func() (int64, *server.KeyValue, error) { return scoped.getLatest(ctx, key, keysOnly) })
	}
	rev, kvs, err := b.List(ctx, key, "", 1, revision, keysOnly)
	if err != nil || len(kvs) == 0 {
		return rev, nil, err
	}
	return rev, kvs[0], nil
}

// A single serializable statement observes the resource head and object at
// the same timestamp. The left join returns the head even for missing keys.
func (b *backend) getLatest(ctx context.Context, key string, keysOnly bool) (int64, *server.KeyValue, error) {
	value := "o.value"
	if keysOnly {
		value = "''::BYTES"
	}
	var current int64
	var found bool
	kv := &server.KeyValue{Key: key}
	const fields = ", o.key IS NOT NULL, "
	const tail = ", coalesce(o.create_revision,0), coalesce(o.version,0), coalesce(o.lease,0) "
	const join = " LEFT JOIN rk_unified AS o ON o.kind=2 AND o.seq=0 AND o.domain=$1 AND o.key="
	var err error
	query := "SELECT d.revision, coalesce(o.mod_revision,0)" + fields + value + tail + "FROM rk_unified AS d" + join + "$2 WHERE d.kind=0 AND d.seq=0 AND d.key='' AND d.domain=$1"
	err = b.pool.QueryRow(ctx, query, b.domain, []byte(key)).Scan(&current, &kv.ModRevision, &found, &kv.Value, &kv.CreateRevision, &kv.Version, &kv.Lease)
	if err != nil || !found {
		return current, nil, translate(err)
	}
	return current, kv, nil
}

func rangeSQL(key, end string) (string, []any) {
	if end == "" {
		return "key=$2", []any{[]byte(key)}
	}
	return "key>=$2 AND key<$3", []any{[]byte(key), []byte(end)}
}

func (b *backend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	b, err := b.readScope(ctx, key, end)
	if err != nil {
		return 0, nil, err
	}
	return readWithRetry(ctx, b, func() (int64, []*server.KeyValue, error) {
		return b.listOnce(ctx, key, end, limit, revision, keysOnly)
	})
}

func (b *backend) listOnce(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	tx, current, err := b.snapshot(ctx, revision)
	if err != nil {
		return current, nil, err
	}
	defer tx.Rollback(ctx)
	query, args := b.listSQL(key, end, limit, keysOnly)
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return current, nil, translate(err)
	}
	defer rows.Close()
	var kvs []*server.KeyValue
	for rows.Next() {
		kv, err := b.scanKV(rows)
		if err != nil {
			return current, nil, err
		}
		kvs = append(kvs, kv)
	}
	return current, kvs, translate(rows.Err())
}

func (b *backend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	b, err := b.readScope(ctx, key, end)
	if err != nil {
		return 0, 0, err
	}
	return readWithRetry(ctx, b, func() (int64, int64, error) {
		return b.countOnce(ctx, key, end, revision)
	})
}

func (b *backend) countOnce(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	where, args := rangeSQL(key, end)
	args = append([]any{b.domain}, args...)
	countSQL := "SELECT count(*) FROM rk_unified WHERE kind=2 AND seq=0 AND domain=$1 AND " + where
	var count int64
	// Pagination requests a count pinned to the revision just listed. Only
	// use this statement if that revision is still current at its snapshot.
	query := "SELECT revision, (" + countSQL + ") FROM rk_unified WHERE kind=0 AND seq=0 AND key='' AND domain=$1"
	if revision > 0 {
		args = append(args, revision)
		query += fmt.Sprintf(" AND revision=$%d", len(args))
	}
	var head int64
	err := b.pool.QueryRow(ctx, query, args...).Scan(&head, &count)
	if !errors.Is(err, pgx.ErrNoRows) || revision <= 0 {
		return head, count, translate(err)
	}
	args = args[:len(args)-1]
	tx, current, err := b.snapshot(ctx, revision)
	if err != nil {
		return current, 0, err
	}
	defer tx.Rollback(ctx)
	err = tx.QueryRow(ctx, countSQL, args...).Scan(&count)
	return current, count, translate(err)
}

func (b *backend) listSQL(key, end string, limit int64, keysOnly bool) (string, []any) {
	where, args := rangeSQL(key, end)
	args = append([]any{b.domain}, args...)
	cols := b.columns(keysOnly)
	query := `SELECT ` + cols + ` FROM rk_unified WHERE kind=2 AND seq=0 AND domain=$1 AND ` + where + ` ORDER BY key`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	return query, args
}

// Prime the cursor before returning the header. CockroachDB can report
// a retryable error on the first Next even when Query itself succeeded.
// After handing any data to the caller, never restart at a new snapshot.
type listCursor struct {
	tx   pgx.Tx
	rows pgx.Rows
}

func (c *listCursor) close(ctx context.Context) {
	c.rows.Close()
	_ = c.tx.Rollback(ctx)
}

func (b *backend) startList(ctx context.Context, revision int64, query string, args []any) (int64, *listCursor, error) {
	tx, rev, err := b.snapshot(ctx, revision)
	if err != nil {
		return rev, nil, err
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		_ = tx.Rollback(ctx)
		return rev, nil, err
	}
	c := &listCursor{tx: tx, rows: rows}
	if !rows.Next() {
		c.close(ctx)
		return rev, nil, rows.Err()
	}
	return rev, c, nil
}

func (b *backend) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	kvc, errc := make(chan *server.KeyValue), make(chan error, 1)
	fail := func(rev int64, err error) server.ListResult {
		errc <- translate(err)
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
	}
	b, err := b.readScope(ctx, key, end)
	if err != nil {
		return fail(0, err)
	}
	query, args := b.listSQL(key, end, limit, keysOnly)
	rev, c, err := readWithRetry(ctx, b, func() (int64, *listCursor, error) {
		return b.startList(ctx, revision, query, args)
	})
	if err != nil {
		return fail(rev, err)
	}
	if c == nil {
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
	}
	go func() {
		defer c.close(ctx)
		defer close(kvc)
		defer close(errc)
		rows := c.rows
		for {
			kv, err := b.scanKV(rows)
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
			if !rows.Next() {
				break
			}
		}
		if err := rows.Err(); err != nil {
			errc <- translate(err)
		}
	}()
	return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
}
