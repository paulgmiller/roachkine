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
	"github.com/paulgmiller/roachkine/pkg/server"
	"github.com/paulgmiller/roachkine/pkg/tls"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
)

type Config struct {
	Endpoint             string
	BackendTLSConfig     tls.Config
	MetricsRegisterer    prometheus.Registerer
	ConnectionPoolConfig PoolConfig
}

type PoolConfig struct {
	MaxOpen     int
	MaxLifetime time.Duration
	MaxIdleTime time.Duration
}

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
	recent     stampCache
}

type backend struct {
	*store
	domain string
}

var _ server.Backend = (*backend)(nil)

// New opens a unified MVCC database or initializes an empty database.
func New(ctx context.Context, wg *sync.WaitGroup, cfg *Config) (server.Backend, error) {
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
	// Native counter/object ordering requires serializable isolation even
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

	var incompatible bool
	if err := s.pool.QueryRow(ctx, `SELECT
   to_regclass('rk_versions') IS NOT NULL OR to_regclass('rk_domains') IS NOT NULL OR
   to_regclass('kine') IS NOT NULL OR to_regclass('kine_crdb_domains') IS NOT NULL OR
   to_regclass('kine_all') IS NOT NULL OR
   (to_regclass('rk_unified') IS NOT NULL AND to_regclass('kine_crdb_settings') IS NULL)`).Scan(&incompatible); err != nil {
		return err
	}
	if incompatible {
		return errors.New("unified MVCC requires a fresh database; migration is not supported")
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
	if _, err := s.pool.Exec(ctx, `INSERT INTO kine_crdb_settings VALUES(1,3,$1,$2,$3) ON CONFLICT DO NOTHING`, s.registry, s.history.Seconds(), s.gc.Seconds()); err != nil {
		return err
	}
	var matches bool
	if err := s.pool.QueryRow(ctx, `SELECT unified_format=3 AND registry=$1 AND history_seconds=$2 AND gc_seconds=$3 FROM kine_crdb_settings WHERE id=1`, s.registry, s.history.Seconds(), s.gc.Seconds()).Scan(&matches); err != nil {
		return err
	}
	if !matches {
		return errors.New("unified format, registry or retention mismatch")
	}
	// The empty key holds the domain's head revision. Nonempty keys store
	// live objects and their last modification revision. The partial index
	// keeps counts independent of the size of the object values.
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS rk_unified (
 domain STRING NOT NULL, key BYTES NOT NULL,
 revision INT8 NOT NULL, born DECIMAL, value BYTES, create_revision INT8,
 version INT8, lease INT8, expires_at TIMESTAMPTZ,
 PRIMARY KEY(domain,key),
 INDEX rk_keys(domain,key) WHERE key<>'',
 INDEX rk_expiry(expires_at) WHERE expires_at IS NOT NULL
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
	// Empty keys are reserved for counters, including in internal domains.
	if key == "" {
		return "", server.ErrNotSupported
	}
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
	if !strings.HasPrefix(key, "/") && key != "\x00" && key != "compact_rev_key" && key != "compact_rev_key_apiserver" {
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
	err := b.retry(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO rk_unified(domain,key,revision,born) VALUES ($1,'',1,cluster_logical_timestamp()) ON CONFLICT DO NOTHING`, domain)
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
	err := b.pool.QueryRow(ctx, `SELECT revision FROM rk_unified WHERE key='' AND domain=$1`, b.domain).Scan(&rev)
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
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := b.expire(ctx); err != nil && ctx.Err() == nil {
			logrus.Warnf("cockroach TTL: %v", err)
		}
	}
}

func (b *backend) expire(ctx context.Context) error {
	rows, err := b.pool.Query(ctx, `SELECT key,revision FROM rk_unified WHERE expires_at <= now() LIMIT 1000`)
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
