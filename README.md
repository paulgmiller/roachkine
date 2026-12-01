# RoachKine — explicit version experiment

This branch serves the Kubernetes etcd v3 storage interface from explicit
version rows in CockroachDB v26.2.x. Start it against a **fresh database**.
The anchor-format native driver and this branch use incompatible schemas.
The branch rejects an existing anchor database on startup. Use separate
databases when comparing binaries.

```sh
make build
bin/roachkine --endpoint 'cockroach://user:password@host:26257/kubernetes?sslmode=verify-full'
```

## CockroachDB tables

| Table | What it stores |
| --- | --- |
| `rk_domains` | One row per revision domain holds its latest revision and write timestamp. A write locks and advances its domain’s counter in the same transaction as the key change. For example, pods across namespaces share a counter, while services have their own. |
| `rk_versions` | One row per create, update, or delete, keyed by `(domain, mod_revision)`. A unique partial index finds the live row for a key. Historical lists use the revision interval from `mod_revision` (inclusive) to `until_revision` (exclusive). Watches read rows in revision order, including delete tombstones. |

On `rk_versions`, `expires_at` tells the lease worker when to issue a revisioned delete for a live key. `purge_at` tells CockroachDB when it can discard a superseded version or tombstone. A live key can have a lease deadline while its `purge_at` stays null.

Use the same `registry-prefix` on all instances serving a database. The driver creates these tables and indexes in [cockroach.go](pkg/cockroach/cockroach.go).

## How it works

Each successful create, update or delete advances the resource counter in a
serializable transaction. Updates close the previous row's validity interval
and insert a new version. Deletes close the live row and insert a tombstone.
A partial unique index holds live keys. Historical lists select the versions
whose intervals contain the requested revision.

The old value becomes eligible for row-level TTL one hour after supersession.
CockroachDB’s MVCC garbage collection window on `rk_versions` is fixed at two
hours. Delete events have the same retention period. Live values have no
history cleanup deadline. The TTL job runs hourly. Reads enforce the logical
history window even when the physical TTL job has yet to run. The separate
lease deadline on a live object still produces a revisioned delete event.

Watches read contiguous pages ordered by resource revision and join each
event to its predecessor for the previous value. Replay and live delivery use
the same cursor. An idle watch polls every 50 ms. This removes changefeed
decoding and replay handoff, at the cost of database work per idle watch.

## Comparison with the anchor implementation

In three paired single-node runs, a writer updated 64 keys 1,024 times with
1 KiB values while a second client repeatedly listed all 64 keys at current
and historical revisions. CockroachDB reported about 2.33 KB of additional
total KV bytes per update on this branch and 1.15 KB on the anchor baseline.
These figures include MVCC and index data before expiration. Current-list p95
was higher with explicit versions in all three runs. The third pair overlapped
other test activity and had substantially higher latency on both builds.

The benchmarked TTL implementation had 567 fewer production storage lines than the baseline.
The simpler watch path is a readability win. The extra retained bytes and
per-watch polling make this an experiment pending tests with many idle watchers
and sustained churn across several retention windows.

### API-server watch-cache memory to measure

RoachKine reports a global compaction revision of zero because each resource
has its own revision sequence. The API server skips snapshot pruning based on
that marker. Kubernetes 1.35 also prunes historical list snapshots when the
per-resource watch-event buffer fills, using its oldest retained event as the
cutoff. A quiet resource can therefore retain snapshots after a burst. The
open question is how much API-server heap those snapshots retain and for how
long. [Kubernetes 1.35.4 watch-cache eviction](https://github.com/kubernetes/apiserver/blob/v0.35.4/pkg/storage/cacher/watch_cache.go#L297-L359)

For a K3s 1.35 comparison, run the same workload with the defaults and then
with `--kube-apiserver-arg=feature-gates=ListFromCacheSnapshot=false`. This
disables historical list snapshots while preserving watch caching. To measure
the cost of bypassing the whole watch cache, use
`--kube-apiserver-arg=watch-cache=false` in a separate run. Apply the setting
to each K3s server. [K3s server flags](https://docs.k3s.io/cli/server#customized-flags-for-kubernetes-processes)

Hold the live object count and watcher count steady, repeatedly update the same
objects, then stop writes. Compare live heap after garbage collection during
churn and after the quiet period, LIST latency, and RoachKine read and watch
load. The existing K3s smoke test used the defaults. These memory and load
comparisons remain open.

## Verification

Run `go test ./...` for the default suite. Set `KINE_COCKROACH_TEST_DSN` to a PostgreSQL connection URL for a disposable CockroachDB v26.2.x cluster with rangefeeds enabled to run the native database tests with `go test -race ./pkg/cockroach ./pkg/endpoint`. Set `KINE_ORIGINAL_BINARY` to the pre-fork native executable to include the original-schema rejection check.

Run `scripts/test-apiserver` with `KINE_ENDPOINT` pointing at a disposable database using `registry-prefix=/`. The harness creates a database per fixture and exercises both single-instance and split-instance reads and writes. Six global-compaction tests and the WatchFromZero subtest are excluded. Destroy the disposable cluster after testing.
