// Package unified implements resource-scoped Kubernetes storage using native
// CockroachDB transactions, MVCC history and sinkless changefeeds.
package unified

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgmiller/roachkine/pkg/cockroach"
	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
)

type store struct {
	pool       *pgxpool.Pool
	connConfig *pgx.ConnConfig
	wg         *sync.WaitGroup
	ctx        context.Context
	registry   string
	history    time.Duration
	gc         time.Duration
	mu         sync.Mutex
	subs       subscriptions
	published  map[string]int64
	available  bool
	metrics    *prometheus.CounterVec
	instance   string
	latency    *prometheus.HistogramVec
	watchLag   prometheus.Gauge
	buffered   prometheus.Gauge
	domains    sync.Map
}

type backend struct {
	*store
	domain string
}

var _ server.Backend = (*backend)(nil)

var errVersions = errors.New("existing rk_versions database")

// New uses unified MVCC for fresh databases and reopens explicit versions
// in place. Never reinterpret an old schema as an empty cluster.
func New(ctx context.Context, wg *sync.WaitGroup, cfg *cockroach.Config) (server.Backend, error) {
	dsn, ok := strings.CutPrefix(cfg.Endpoint, "cockroach://")
	if !ok || dsn == "" {
		return nil, errors.New("a cockroach:// endpoint is required")
	}
	u, err := url.Parse("postgres://" + dsn)
	if err != nil {
		return nil, errors.New("invalid cockroach connection URL")
	}
	q := u.Query()
	registry := q.Get("registry-prefix")
	if registry == "" {
		registry = "/registry"
	}
	if !strings.HasPrefix(registry, "/") {
		return nil, errors.New("registry-prefix must be an absolute prefix")
	}
	history, gc := time.Hour, 2*time.Hour
	for key, dst := range map[string]*time.Duration{"history-retention": &history, "gc-retention": &gc} {
		if v := q.Get(key); v != "" {
			*dst, err = time.ParseDuration(v)
			if err != nil || *dst < time.Second {
				return nil, fmt.Errorf("%s must be a duration of at least 1s", key)
			}
		}
		q.Del(key)
	}
	if gc/2 < history {
		return nil, errors.New("gc-retention must be at least twice history-retention")
	}
	q.Del("registry-prefix")
	u.RawQuery = q.Encode()
	pc, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, errors.New("invalid cockroach connection configuration")
	}
	// Native counter/anchor ordering requires serializable isolation even
	// when an operator or connection URL selects a weaker SQL default.
	pc.ConnConfig.RuntimeParams["default_transaction_isolation"] = "serializable"
	tls, err := cfg.BackendTLSConfig.ClientConfig()
	if err != nil {
		return nil, err
	}
	if tls != nil {
		if tls.ServerName == "" {
			tls.ServerName = pc.ConnConfig.Host
		}
		pc.ConnConfig.TLSConfig = tls
		pc.ConnConfig.Fallbacks = nil
	}
	if cfg.ConnectionPoolConfig.MaxOpen > 0 {
		pc.MaxConns = int32(cfg.ConnectionPoolConfig.MaxOpen)
	}
	pc.MaxConnLifetime = cfg.ConnectionPoolConfig.MaxLifetime
	if cfg.ConnectionPoolConfig.MaxIdleTime > 0 {
		pc.MaxConnIdleTime = cfg.ConnectionPoolConfig.MaxIdleTime
	}
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, err
	}
	s := &store{pool: pool, connConfig: pc.ConnConfig.Copy(), wg: wg, ctx: ctx,
		registry: strings.TrimRight(registry, "/"), history: history, gc: gc, subs: make(subscriptions), published: make(map[string]int64), instance: "kine-native-" + uuid.NewString()}
	s.metrics = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kine_cockroach_events_total", Help: "Native CockroachDB driver operations and stream events."}, []string{"operation"})
	s.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "kine_cockroach_operation_seconds", Help: "Native CockroachDB mutation latency including transaction retries.", Buckets: prometheus.DefBuckets}, []string{"operation"})
	s.watchLag = prometheus.NewGauge(prometheus.GaugeOpts{Name: "kine_cockroach_watch_lag_seconds", Help: "Age of the last resolved live changefeed frontier."})
	s.buffered = prometheus.NewGauge(prometheus.GaugeOpts{Name: "kine_cockroach_pending_bytes", Help: "Live changefeed bytes waiting for complete, contiguous resource revisions."})
	if err := s.setup(ctx); err != nil {
		if errors.Is(err, errVersions) {
			pool.Close()
			return cockroach.New(ctx, wg, cfg)
		}
		var pe *pgconn.PgError
		if !errors.As(err, &pe) || (pe.Code != "3D000" && !(pe.Code == "42602" && pe.Message == "no database or schema specified")) {
			pool.Close()
			return nil, err
		}
		adminConfig := pc.ConnConfig.Copy()
		adminConfig.Database = "defaultdb"
		admin, openErr := pgx.ConnectConfig(ctx, adminConfig)
		if openErr != nil {
			pool.Close()
			return nil, openErr
		}
		_, createErr := admin.Exec(ctx, `CREATE DATABASE IF NOT EXISTS `+pgx.Identifier{pc.ConnConfig.Database}.Sanitize())
		_ = admin.Close(ctx)
		if createErr != nil {
			pool.Close()
			return nil, createErr
		}
		if err := s.setup(ctx); err != nil {
			if errors.Is(err, errVersions) {
				pool.Close()
				return cockroach.New(ctx, wg, cfg)
			}
			pool.Close()
			return nil, err
		}
	}
	if cfg.MetricsRegisterer != nil {
		var registered []prometheus.Collector
		for _, collector := range []prometheus.Collector{s.metrics, s.latency, s.watchLag, s.buffered} {
			if err := cfg.MetricsRegisterer.Register(collector); err != nil {
				for _, c := range registered {
					cfg.MetricsRegisterer.Unregister(c)
				}
				pool.Close()
				return nil, err
			}
			registered = append(registered, collector)
		}
	}
	wg.Go(func() { <-ctx.Done(); pool.Close() })
	return &backend{store: s}, nil
}

func (s *store) setup(ctx context.Context) error {
	var version string
	if err := s.pool.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		return err
	}
	if !strings.Contains(version, "CockroachDB") || !strings.Contains(version, "v26.2.") {
		return errors.New("experimental cockroach driver requires CockroachDB v26.2.x")
	}

	var versions, settings, legacy, unified bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('rk_versions') IS NOT NULL,
 to_regclass('kine_crdb_settings') IS NOT NULL,
 to_regclass('kine') IS NOT NULL OR to_regclass('rk_domains') IS NOT NULL OR
 to_regclass('kine_crdb_domains') IS NOT NULL OR to_regclass('kine_all') IS NOT NULL,
 to_regclass('rk_unified') IS NOT NULL`).Scan(&versions, &settings, &legacy, &unified); err != nil {
		return err
	}
	if versions && !settings && !legacy && !unified {
		return errVersions
	}
	if legacy || versions || unified && !settings {
		return errors.New("unrecognized storage format requires a fresh database; migration is not supported")
	}
	var enabled bool
	if err := s.pool.QueryRow(ctx, "SHOW CLUSTER SETTING kv.rangefeed.enabled").Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return errors.New("unified MVCC requires kv.rangefeed.enabled=true")
	}
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS kine_crdb_settings (
 id INT PRIMARY KEY CHECK(id=1), unified_format INT NOT NULL,
 registry STRING NOT NULL, history_seconds FLOAT8 NOT NULL, gc_seconds FLOAT8 NOT NULL)`); err != nil {
		return err
	}
	var supported bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM [SHOW COLUMNS FROM kine_crdb_settings] WHERE column_name='unified_format')`).Scan(&supported); err != nil {
		return err
	}
	if !supported {
		return errors.New("original anchor format requires a fresh database; migration is not supported")
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO kine_crdb_settings VALUES(1,1,$1,$2,$3) ON CONFLICT DO NOTHING`, s.registry, s.history.Seconds(), s.gc.Seconds()); err != nil {
		return err
	}
	var matches bool
	if err := s.pool.QueryRow(ctx, `SELECT unified_format=1 AND registry=$1 AND history_seconds=$2 AND gc_seconds=$3 FROM kine_crdb_settings WHERE id=1`, s.registry, s.history.Seconds(), s.gc.Seconds()).Scan(&matches); err != nil {
		return err
	}
	if !matches {
		return errors.New("unified format, registry or retention mismatch")
	}
	// Kind 0 is the counter, 1 the newest-first anchors, 2 the live keys,
	// and 3 the compaction floor. Metadata always uses the empty primary key.
	// The affected key is payload on anchors so each revision has one slot.
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS rk_unified (
 domain STRING NOT NULL, kind INT NOT NULL, seq INT NOT NULL DEFAULT 0, key BYTES NOT NULL DEFAULT '',
 revision INT8, operation STRING, event_key BYTES, value BYTES, create_revision INT8,
 mod_revision INT8, version INT8, lease INT8, expires_at TIMESTAMPTZ,
 PRIMARY KEY(domain,kind,seq DESC,key),
 INDEX rk_keys(domain,key) WHERE kind=2,
 INDEX rk_expiry(expires_at) WHERE expires_at IS NOT NULL,
 INDEX rk_floors(domain) WHERE kind=3
 )`); err != nil {
		return err
	}
	gcSeconds := int64(s.gc / time.Second)
	if s.gc%time.Second != 0 {
		gcSeconds++
	}
	if _, err := s.pool.Exec(ctx, fmt.Sprintf("ALTER TABLE rk_unified CONFIGURE ZONE USING gc.ttlseconds=%d", gcSeconds)); err != nil {
		return err
	}
	_, err := s.pool.Exec(ctx, "ALTER TABLE rk_unified SET (schema_locked=true)")
	return err
}

const watermarks = ` FROM rk_unified c JOIN rk_unified w ON w.domain=c.domain AND w.kind=3 AND w.seq=0 AND w.key=''
 WHERE c.domain=$1 AND c.kind=0 AND c.seq=0 AND c.key=''`

func (b *backend) Start(ctx context.Context) error {
	if b.domain != "" {
		return nil
	}
	var cursor string
	if err := b.pool.QueryRow(ctx, "SELECT cluster_logical_timestamp()::STRING").Scan(&cursor); err != nil {
		return err
	}
	ready := make(chan error, 1)
	b.wg.Go(func() { b.live(ctx, cursor, ready) })
	_, err := b.Create(ctx, server.HealthKey, []byte(server.HealthVal), 0)
	if errors.Is(err, server.ErrKeyExists) {
		err = nil
	}
	if err != nil {
		return err
	}
	select {
	case err := <-ready:
		if err != nil {
			return fmt.Errorf("starting native changefeed: %w", err)
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(30 * time.Second):
		return errors.New("native changefeed did not reach an initial resolved frontier within 30s")
	}
	b.wg.Go(func() { b.maintenance(ctx) })
	return nil
}

// resource identifies the actual storage prefix, not API group/version names.
// Aliases sharing a Kubernetes storage prefix consequently share a counter.
func (b *backend) resource(key, end string) (string, error) {
	// K3s stores bootstrap records outside the Kubernetes registry. This
	// reserved prefix has its own counter and never shares resource revisions.
	if strings.HasPrefix(key, "/bootstrap") {
		if (end != "" && (end <= key || end > "/bootstraq")) || (b.domain != "" && b.domain != "@bootstrap") {
			return "", server.ErrNotSupported
		}
		return "@bootstrap", nil
	}
	// Non-path bookkeeping keys occupy one separate internal domain. This
	// also supports prefix queries on such keys without inventing revisions
	// comparable to any Kubernetes resource.
	if key != "" && !strings.HasPrefix(key, "/") && key != "\x00" && key != "compact_rev_key" && key != "compact_rev_key_apiserver" {
		if (end != "" && (end <= key || strings.HasPrefix(end, "/"))) || (b.domain != "" && b.domain != "@internal") {
			return "", server.ErrNotSupported
		}
		return "@internal", nil
	}
	if key == server.HealthKey {
		if end != "" || (b.domain != "" && b.domain != "@health") {
			return "", server.ErrNotSupported
		}
		return "@health", nil
	}
	if key == "compact_rev_key" || key == "compact_rev_key_apiserver" {
		if end != "" || (b.domain != "" && b.domain != "@compact") {
			return "", server.ErrNotSupported
		}
		return "@compact", nil
	}
	prefix := b.registry + "/"
	if !strings.HasPrefix(key, prefix) {
		return "", server.ErrNotSupported
	}
	resource, _, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
	if resource == "" || strings.ContainsAny(resource, "\x00\x01") {
		return "", server.ErrNotSupported
	}
	domain := prefix + resource
	if end != "" {
		// The exclusive upper bound of domain+"/" is domain+"0".
		upper := domain + "0"
		if end == "\x00" || end > upper || end <= key {
			return "", server.ErrNotSupported
		}
	}
	if b.domain != "" && b.domain != domain {
		return "", server.ErrNotSupported
	}
	return domain, nil
}

func (b *backend) Scope(ctx context.Context, key, end string) (server.Backend, string, error) {
	domain, err := b.resource(key, end)
	if err != nil {
		return nil, "", err
	}
	if err := b.ensure(ctx, domain); err != nil {
		return nil, "", err
	}
	return &backend{store: b.store, domain: domain}, domain, nil
}

func (b *backend) ensure(ctx context.Context, domain string) error {
	if _, ok := b.domains.Load(domain); ok {
		return nil
	}
	// The anchor and domain must be created together, including for an empty
	// resource first encountered by a list or watch.
	err := b.retry(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO rk_unified(domain,kind,revision) VALUES ($1,0,1) ON CONFLICT DO NOTHING`, domain)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO rk_unified(domain,kind,seq,revision,operation) VALUES ($1,1,1,1,'init'),($1,3,0,0,NULL)`, domain)
		return err
	})
	if err == nil {
		b.domains.Store(domain, struct{}{})
	}
	return err
}

func (b *backend) CurrentRevision(ctx context.Context) (int64, error) {
	if b.domain == "" {
		return 0, nil
	} // no synthetic global revision
	var rev int64
	err := b.pool.QueryRow(ctx, `SELECT revision FROM rk_unified WHERE kind=0 AND seq=0 AND key='' AND domain=$1`, b.domain).Scan(&rev)
	return rev, err
}

func (b *backend) Compact(ctx context.Context, _ int64) (int64, error) { return b.CurrentRevision(ctx) }

func (b *backend) DbSize(ctx context.Context) (int64, error) {
	var size int64
	err := b.pool.QueryRow(ctx, `SELECT COALESCE(sum(range_size),0)::INT8 FROM [SHOW RANGES FROM TABLE rk_unified WITH DETAILS]`).Scan(&size)
	return size, err
}

func (b *backend) maintenance(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	lastPrune := time.Now()
	pruneInterval := max(time.Second, min(30*time.Second, b.history/2))
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := b.expire(ctx); err != nil && ctx.Err() == nil {
			logrus.Warnf("cockroach TTL: %v", err)
		}
		if time.Since(lastPrune) >= pruneInterval {
			if err := b.prune(ctx); err != nil && ctx.Err() == nil {
				logrus.Warnf("cockroach retention: %v", err)
			}
			lastPrune = time.Now()
		}
	}
}

func (b *backend) expire(ctx context.Context) error {
	rows, err := b.pool.Query(ctx, `SELECT key,mod_revision FROM rk_unified WHERE expires_at <= now() LIMIT 1000`)
	if err != nil {
		return err
	}
	type item struct {
		key string
		rev int64
	}
	var items []item
	for rows.Next() {
		var key []byte
		var rev int64
		err = rows.Scan(&key, &rev)
		if err != nil {
			rows.Close()
			return err
		}
		items = append(items, item{string(key), rev})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, i := range items {
		if _, _, _, err := b.Delete(ctx, i.key, i.rev); err != nil {
			return err
		}
	}
	return nil
}

func (b *backend) prune(ctx context.Context) error {
	rows, err := b.pool.Query(ctx, "SELECT domain FROM rk_unified WHERE kind=3")
	if err != nil {
		return err
	}
	domains, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, domain := range domains {
		for {
			n, err := b.pruneBatch(ctx, domain)
			if err != nil {
				return err
			}
			if n < pruneLimit {
				break
			}
		}
	}
	return nil
}

const pruneLimit = 500

// Only lock the watermark. Anchors are immutable and ordered by commit
// within a domain. Bound the oldest-first scan even when nothing has aged out.
func (b *backend) pruneBatch(ctx context.Context, domain string) (int64, error) {
	var n int64
	err := b.retry(ctx, func(tx pgx.Tx) error {
		var err error
		n, err = pruneTx(ctx, tx, domain, b.history)
		return err
	})
	return n, err
}
func pruneTx(ctx context.Context, tx pgx.Tx, domain string, history time.Duration) (int64, error) {
	var floor, next int64
	if err := tx.QueryRow(ctx, `SELECT revision FROM rk_unified WHERE domain=$1 AND kind=3 AND seq=0 AND key='' FOR UPDATE`, domain).Scan(&floor); err != nil {
		return 0, err
	}
	if err := tx.QueryRow(ctx, `SELECT coalesce(max(seq),$2) FROM (
 SELECT seq,crdb_internal_mvcc_timestamp AS stamp FROM rk_unified
 WHERE domain=$1 AND kind=1 AND seq>$2 ORDER BY seq ASC LIMIT $3
 ) WHERE stamp < ((extract(epoch FROM now())-$4)*1e9)::DECIMAL`, domain, floor, pruneLimit, history.Seconds()).Scan(&next); err != nil {
		return 0, err
	}
	n := next - floor
	if n == 0 {
		return 0, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE rk_unified SET revision=$2 WHERE domain=$1 AND kind=3 AND seq=0 AND key=''`, domain, next); err != nil {
		return 0, err
	}
	_, err := tx.Exec(ctx, `DELETE FROM rk_unified WHERE domain=$1 AND kind=1 AND seq>=$2 AND seq<$3`, domain, floor, next)
	return n, err
}
