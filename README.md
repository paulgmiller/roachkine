# RoachKine

RoachKine serves the Kubernetes etcd v3 storage interface on CockroachDB
v26.2.x using unified MVCC. Start with a fresh database or reopen an
existing format 3 store. Older formats, including `rk_versions`, are rejected.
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

Each resource prefix owns a sequential revision counter. A serializable
mutation updates that counter and changes one live key. The primary key
of `rk_unified` is `(domain, key)`. The empty key holds the resource
counter. Nonempty keys hold live objects. The `revision` column records the
domain head on the counter and the last modification on each object. A
domain can span multiple ranges.

The counter and object share a commit timestamp. Watches pair their
changefeed events by domain and timestamp, including physical deletes.
Latest reads and live watches skip historical lookup. For older revisions
each process caches 8,192 committed timestamps across all domains. On a
miss the server probes the counter's MVCC history, starting immediately
before the head for the two most recent prior revisions. CockroachDB
reclaims history. No per-revision row or cleanup transaction is needed.

Track `kine_cockroach_events_total` by `operation`. Divide the rate of
`read_search` by the combined rate of `read_get`, `read_list`, `read_stream`
and `read_count` to estimate how often reads search history. Pinned GETs
use the list path. Compare `watch_search` with `watch_start` for watches.
The corresponding `*_cache` counters count timestamp hits and `*_probe`
counts individual SQL probes. Retries may cause multiple lookups per read.

The default history window is one hour and the MVCC GC window is two
hours. Unified endpoints can set `history-retention` and `gc-retention`
as Go durations. GC must be at least twice the history window. Replicas
must agree with the persisted settings.

See [how watches work](docs/watches.md), the [unified implementation](pkg/unified) and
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
