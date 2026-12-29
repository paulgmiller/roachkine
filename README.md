# RoachKine

RoachKine serves the Kubernetes etcd v3 storage interface on CockroachDB
v26.2.x. **Fresh databases use unified MVCC.** The endpoint reopens
existing `rk_versions` databases with the explicit-version driver. There
is no automatic conversion. Use a separate empty database for experiments.
Do not start different schema versions against the same new database.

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
[layout experiment results](docs/unified-layout.md). Older separate
anchor tables, SQL-log and `rk_domains` formats require a fresh database.
The following sections describe the earlier explicit-version experiment.

## Existing explicit-version databases

`rk_versions` stores creates, updates, and delete tombstones under the primary
key `(domain, mod_revision)`. A domain is a resource prefix such as
`/registry/pods`. All pods share one revision sequence across namespaces.
A partial unique index finds the live version of a key. Historical lists use
the interval from `mod_revision` (inclusive) to `until_revision` (exclusive).

Use the same `registry-prefix` on all instances serving a database.
[Table and index definitions](pkg/cockroach/cockroach.go)

### How explicit versions work

A serializable write reads the newest row in the domain and inserts its
successor. The first write uses revision 2. Concurrent writers can propose
the same revision. A serialization conflict or a duplicate revision retries
the entire transaction, including the key comparison.

An update or delete closes the old value’s interval and sets its `purge_at`
one hour ahead. CockroachDB’s hourly row TTL job reclaims those rows. Separate
from history retention, `expires_at` on a live key tells the lease worker when
to issue a revisioned delete. The table’s MVCC garbage collection window is
two hours.

A delete tombstone has an empty validity interval and no row TTL. Once a minute,
a worker deletes tombstones in batches of 1,000 when they are over an hour old
and a higher committed revision exists in the same domain. If the last pod was
deleted at revision 42, its value can expire while the tombstone stays. An
empty list can still report 42 and a watch can resume at 43. Reads enforce the
one-hour history window even if cleanup is delayed.

Watches read contiguous pages ordered by resource revision and join each
event to its predecessor for the previous value. Replay and live delivery use
the same cursor. An idle watch polls every 50 ms. This removes changefeed
decoding and replay handoff, at the cost of database work per idle watch.

## One table versus the prefix counter

Compared with the two-table TTL driver at `e1aeaa8`, the one-table driver
removes prefix initialization and the counter write. Each successful mutation
still reads the latest prefix revision before inserting. Cleanup now requires
a partial index, a batched delete, and a rule that preserves the newest
tombstone. Secondary indexes can still span multiple CockroachDB ranges.

| Measure | Two tables | One table |
| --- | ---: | ---: |
| Production Go statements in `pkg/cockroach` | 522 | 532 |
| Test statements | 268 | 316 |
| Weighted `go-statement` score | 548.8 | 563.6 |
| Median successful updates/s, one writer | 277 | 281 |
| Median successful updates/s, eight writers | 343 | 289 |
| Requests exhausting retries, eight writers | 0 / 2,880 | 2 / 2,880 |

Of the ten additional production statements, the tombstone worker accounts
for seventeen (two for the delete and fifteen for scheduling and draining
batches). Setup and scoping in `cockroach.go` remove nine, and `kv.go` adds
two net. The create, update, and delete methods have the same statement counts.
Run `go-statement diff e1aeaa8` to reproduce the package comparison.
The throughput figures are from three paired runs on one CockroachDB v26.2.7
node. Each writer issued 120 conditional updates to its own pod in the same
prefix. With eight writers the one-table median of the successful-request p95s
was 28 ms versus 55 ms, despite lower total throughput and two requests
exhausting the 20-retry limit. A preliminary eight-writer run also hit the
limit.

A second eight-writer comparison used three CockroachDB processes on one host.
All ranges had three voting replicas. The SQL gateway and version range
leaseholder were on node 1. The two-table counter range held its lease on
either node 1 or node 3. Placement was checked before and after each trial.
The trials used the same workload as above and rotated the order of the three
layouts. Throughput is the median of three runs. Retry exhaustion is the
total across 2,880 attempted writes per layout.

| Leaseholder placement | Successful updates/s | Requests exhausting retries |
| --- | ---: | ---: |
| Two tables, counter on node 1 | 25.4 | 1 |
| Two tables, counter on node 3 | 18.8 | 3 |
| One table, versions on node 1 | 31.9 | 35 |

Moving the counter lease reduced throughput in all three rounds. One table
had the highest throughput and the most exhausted requests in each round.
All nodes shared hardware and used loopback transport. Cross-host latency
and production throughput remain unmeasured.

In three cleanup runs, each with 65 aged tombstones per prefix across 100
prefixes, the worker removed 6,400 in about 0.76 seconds and preserved all 100
latest revisions. A separate regression test covers an empty list, reopening the backend,
watch resumption, and cleanup once a newer revision exists. The one-table write path removes the separate counter. The two-table driver
has simpler cleanup and exhausted fewer requests in both contention tests.

## Comparison with the anchor implementation

In three paired single-node runs, a writer updated 64 keys 1,024 times with
1 KiB values while a second client repeatedly listed all 64 keys at current
and historical revisions. CockroachDB reported about 2.33 KB of additional
total KV bytes per update on the earlier two-table TTL build and 1.15 KB on the anchor baseline.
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

Run `go test ./...` for the default suite. Set `KINE_COCKROACH_TEST_DSN` to a PostgreSQL connection URL for a disposable CockroachDB v26.2.x cluster with rangefeeds enabled to run the native database tests with `go test -race ./pkg/cockroach ./pkg/unified ./pkg/endpoint`. Set `KINE_ORIGINAL_BINARY` to the pre-fork native executable to include the original-schema rejection check.

Run `scripts/test-apiserver` with `KINE_ENDPOINT` pointing at a disposable database using `registry-prefix=/`. The harness creates a database per fixture and exercises both single-instance and split-instance reads and writes. Six global-compaction tests and the WatchFromZero subtest are excluded. Destroy the disposable cluster after testing.
