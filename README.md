# RoachKine

RoachKine serves the Kubernetes etcd v3 storage interface on CockroachDB
v26.2.x using unified MVCC. Start with a fresh database or reopen an
existing unified store. Older formats, including `rk_versions`, are rejected.
RoachKine does not migrate existing data.

## Start a unified store

Enable rangefeeds on the CockroachDB cluster with an administrator account.
The service account needs permission to create and configure its tables and
open sinkless changefeeds. Use the same registry prefix on every replica.

```sql
SET CLUSTER SETTING kv.rangefeed.enabled = true;
```

```sh
make build
bin/roachkine --endpoint 'cockroach://user:password@host:26257/kubernetes?sslmode=verify-full'
```

Each resource prefix owns a sequential revision counter. One serializable
transaction updates the counter, changes the live key and records the key
and operation at that revision. The anchor's committed timestamp pins
historical LISTs to the correct CockroachDB snapshot. Watches pair object
changes with anchors and replay by revision, including physical deletes.

The `rk_unified` primary key is `(domain, kind, seq DESC, key)`. The four
row kinds are counter, revision anchor, live object and compaction floor,
in that order. New anchors sort next to the counter. One resource may
still span several ranges. Cleanup locks the floor and removes at most
500 expired anchors per transaction. CockroachDB reclaims object history.
The default history window is one hour and the MVCC GC window is two
hours. Unified endpoints can set `history-retention` and `gc-retention`
as Go durations. GC must be at least twice the history window. Replicas
must agree with the persisted settings.

See the [unified implementation](pkg/unified) and
[layout experiment results](docs/unified-layout.md).

## API-server watch-cache memory to measure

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

Run `go test ./...` for the default suite. Set `KINE_COCKROACH_TEST_DSN` to a PostgreSQL connection URL for a disposable CockroachDB v26.2.x cluster with rangefeeds enabled to run the native database tests with `go test -race ./pkg/unified ./pkg/endpoint`.

Run `scripts/test-apiserver` with `KINE_ENDPOINT` pointing at a disposable database using `registry-prefix=/`. The harness creates a database per fixture and exercises both single-instance and split-instance reads and writes. Six global-compaction tests and the WatchFromZero subtest are excluded. Destroy the disposable cluster after testing.
