// Package cockroach implements resource-scoped Kubernetes storage using native
// CockroachDB transactions, explicit SQL versions and row-level TTL.
package cockroach

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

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
	pool     *pgxpool.Pool
	wg       *sync.WaitGroup
	ctx      context.Context
	registry string
	history  time.Duration
	gc       time.Duration
	metrics  *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	domains  sync.Map
}

type backend struct {
	*store
	domain string
}

var _ server.Backend = (*backend)(nil)

// New opens the explicitly selected, experimental CockroachDB-native driver.
// Like the SQL drivers, it creates a missing database when privileges permit.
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
	if gc < 2*history {
		return nil, errors.New("gc-retention must be at least twice history-retention")
	}
	q.Del("registry-prefix")
	u.RawQuery = q.Encode()
	pc, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, errors.New("invalid cockroach connection configuration")
	}
	// Native per-resource revision ordering requires serializable isolation even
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
	s := &store{pool: pool, wg: wg, ctx: ctx,
		registry: strings.TrimRight(registry, "/"), history: history, gc: gc}
	s.metrics = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kine_cockroach_events_total", Help: "Native CockroachDB driver operations and stream events."}, []string{"operation"})
	s.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "kine_cockroach_operation_seconds", Help: "Native CockroachDB mutation latency including transaction retries.", Buckets: prometheus.DefBuckets}, []string{"operation"})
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
		for _, collector := range []prometheus.Collector{s.metrics, s.latency} {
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
	var legacy bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('kine') IS NOT NULL OR to_regclass('kine_crdb_settings') IS NOT NULL`).Scan(&legacy); err != nil {
		return err
	}
	if legacy {
		return errors.New("explicit versions require a fresh database; migration is not supported")
	}
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS rk_settings (id INT PRIMARY KEY CHECK (id=1), registry STRING NOT NULL, history_seconds FLOAT8 NOT NULL, gc_seconds FLOAT8 NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS rk_domains (domain STRING PRIMARY KEY, revision INT8 NOT NULL, written_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp())`,
		`CREATE TABLE IF NOT EXISTS rk_versions (
            domain STRING NOT NULL, key BYTES NOT NULL, value BYTES NOT NULL,
            create_revision INT8 NOT NULL, mod_revision INT8 NOT NULL, version INT8 NOT NULL,
            lease INT8 NOT NULL, expires_at TIMESTAMPTZ, previous_revision INT8,
            written_at TIMESTAMPTZ NOT NULL, until_revision INT8, purge_at TIMESTAMPTZ,
            PRIMARY KEY (domain, mod_revision),
            UNIQUE INDEX live_keys (domain,key) WHERE until_revision IS NULL,
            INDEX historical_keys (domain,key,mod_revision),
            INDEX expiring_leases (expires_at) WHERE expires_at IS NOT NULL AND until_revision IS NULL
        ) WITH (ttl_expiration_expression = 'purge_at', ttl_job_cron = '@hourly')`,
	} {
		if _, err := s.pool.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO rk_settings VALUES (1,$1,$2,$3) ON CONFLICT DO NOTHING`, s.registry, s.history.Seconds(), s.gc.Seconds()); err != nil {
		return err
	}
	var registry string
	var history, gc float64
	if err := s.pool.QueryRow(ctx, `SELECT registry,history_seconds,gc_seconds FROM rk_settings WHERE id=1`).Scan(&registry, &history, &gc); err != nil {
		return err
	}
	if registry != s.registry || history != s.history.Seconds() || gc != s.gc.Seconds() {
		return errors.New("cockroach instances sharing a database must use identical registry and retention settings")
	}
	_, err := s.pool.Exec(ctx, fmt.Sprintf("ALTER TABLE rk_versions CONFIGURE ZONE USING gc.ttlseconds = %d", int64(s.gc/time.Second)))
	return err
}

func (b *backend) Start(ctx context.Context) error {
	if b.domain != "" {
		return nil
	}
	_, err := b.Create(ctx, server.HealthKey, []byte(server.HealthVal), 0)
	if errors.Is(err, server.ErrKeyExists) {
		err = nil
	}
	if err != nil {
		return err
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
	_, err := b.pool.Exec(ctx, `INSERT INTO rk_domains(domain,revision) VALUES ($1,1) ON CONFLICT DO NOTHING`, domain)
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
	err := b.pool.QueryRow(ctx, `SELECT revision FROM rk_domains WHERE domain=$1`, b.domain).Scan(&rev)
	return rev, err
}

func (b *backend) Compact(ctx context.Context, _ int64) (int64, error) { return b.CurrentRevision(ctx) }

func (b *backend) DbSize(ctx context.Context) (int64, error) {
	var size int64
	err := b.pool.QueryRow(ctx, `SELECT COALESCE(sum(range_size),0)::INT8 FROM [SHOW RANGES FROM TABLE rk_versions WITH DETAILS]`).Scan(&size)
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
	rows, err := b.pool.Query(ctx, `SELECT key,mod_revision FROM rk_versions WHERE until_revision IS NULL AND expires_at <= now() LIMIT 1000`)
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
		if err := rows.Scan(&key, &rev); err != nil {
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
