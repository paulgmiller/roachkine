# RoachKine

`cockroach://` uses native CockroachDB serializable transactions, MVCC history,
and sinkless SQL changefeeds. It targets **CockroachDB v26.2.x** and native
databases, including those initialized by the original native driver. It rejects the existing PostgreSQL-compatible Kine schema.

The maintained [design issue register](docs/cockroach-native-issues.md)
records limitations, observed failures, workarounds, and remaining validation,
including problems that already have mitigations.

```sh
cockroach sql --url "$ADMIN_DATABASE_URL" \
  -e 'SET CLUSTER SETTING kv.rangefeed.enabled = true'
roachkine --endpoint 'cockroach://user:password@host:26257/kubernetes?sslmode=verify-full'
```

The connection URL otherwise accepts pgx PostgreSQL connection options. Existing
Kine backend TLS flags are supported. The configured database is created if it
is missing and the user has permission. The user must own the driver tables and
have permission to configure their GC zones and run changefeeds. No broker is
required. Watch connections are separate from the request connection pool.

Build with `make build` or build the container with `make image`. Start the binary with the database endpoint above and point K3s's `--datastore-endpoint` at its gRPC listener (default port 2379). RoachKine is a standalone fork of [Kine](https://github.com/k3s-io/kine).

## Transaction isolation

Native mutation transactions explicitly select `SERIALIZABLE` and atomically
check the expected object revision, increment the resource counter, mutate the
object, and insert its revision anchor. Serializable ordering is a correctness
requirement for the counter/anchor mapping and contiguous watch delivery.
SQLSTATE `40001` retries the complete transaction with bounded backoff; ambiguous
commit/connection errors are returned rather than blindly replayed as new writes.

Current reads, lists, and counts use serializable read-only transactions;
historical reads use serializable read-only `AS OF SYSTEM TIME` snapshots. The
native driver's SQL connection default is also forced to `serializable`, including
changefeed connections, even if the URL or server default requests read committed.
Do not lower isolation to reduce contention: the supported boundary for write
independence is the resource counter, and changing isolation requires a new
correctness argument.

## Revision contract

This is a Kubernetes storage backend with **resource-scoped revisions**, not a
general etcd implementation. By default, the first component below `/registry/`
defines the resource domain. `/registry/pods/default/a` and
`/registry/pods/other/b` share a counter; deployments have an independent counter.
Each domain starts at revision 1. Cross-domain ranges and transactions are
rejected. Revisions must never be compared across resources.

| URL option | Default | Meaning |
| --- | --- | --- |
| `registry-prefix` | `/registry` | Prefix above resource storage prefixes; `/` supports root-level storage prefixes such as `/pods/` in the upstream test fixture. |
| `history-retention` | `1h` | Logical history window before revisions expire. |
| `gc-retention` | `2h` | CockroachDB table MVCC retention; must be at least twice the logical window. |

All instances sharing a database must use identical registry and retention
settings. Health, K3s `/bootstrap` records, non-path bookkeeping keys, and
Kubernetes compactor metadata use separate internal domains. K3s should use the
default `/registry` prefix so its Kubernetes resources remain independent.
Registry and retention settings are fixed when the database is initialized;
changing them requires a coordinated administrative migration rather than just
changing one instance's URL. Databases containing the legacy `kine` SQL-log table
are rejected so switching endpoint schemes cannot silently hide existing objects.

## Range distribution

| Table/index | Ordered key | Placement implications |
| --- | --- | --- |
| `kine_crdb_objects` primary | `(domain, key)` | Objects of a resource are adjacent; namespace/name ordering supports prefix lists and continuation scans. A large resource can span multiple ranges. |
| `kine_crdb_anchors` primary | `(domain, revision)` | History metadata is grouped by resource, with sequential writes at that resource's right edge. |
| `kine_crdb_domains` primary | `domain` | One counter row per resource; all writes to that resource serialize on this row. |
| Object expiry index | `expires_at` | TTL workers scan due deadlines independently of resource ordering. |

CockroachDB distributes contiguous index key spans as ranges, splitting them as
data size and load warrant and placing their replicas and leaseholders according
to database policy. See its [distribution architecture](https://docs.cockroachlabs.com/docs/stable/architecture/distribution-layer)
and [load-based splitting](https://docs.cockroachlabs.com/docs/stable/load-based-splitting).

The driver currently adds **no hash buckets, explicit splits, scatter commands,
table partitions, locality rules, or dedicated node assignments**. A revision
domain is not a physical range boundary. Multiple resources' counters or object
spans can initially occupy the same range; separate counters avoid a shared SQL
row lock, but do not guarantee separate Raft groups or physical capacity. A hot
resource still has one counter bottleneck, and its sequential anchor writes can
hotspot their range. Namespaces do not introduce additional counters or explicit
range boundaries.

Inspect the actual layout with the following queries; repeat for anchors and
domains when evaluating contention. A multi-node load test is needed to establish
physical scaling; single-node correctness tests cannot establish distribution.

```sql
SHOW RANGES FROM TABLE kine_crdb_objects WITH DETAILS;
SHOW RANGES FROM TABLE kine_crdb_anchors WITH DETAILS;
SHOW RANGES FROM TABLE kine_crdb_domains WITH DETAILS;
```

## What multi-node distribution and failover validation means

The tests so far used one CockroachDB node, including cases with two independent
Kine instances. Two Kine readers/writers prove cross-instance visibility and
watch behavior; they do not exercise a distributed database's range placement
or database-node failures.

**Distribution validation** means running a real multi-node CockroachDB cluster,
loading several resource domains, and inspecting where their ranges, replicas,
and leaseholders end up. Measure whether adding nodes spreads active work and
improves useful capacity, whether busy domains interfere with quiet ones, and
whether counters or sequential anchors remain concentrated in a hot range. Also
check that reads, pagination, and watches remain correct while ranges split,
replicas relocate, and leaseholders move. Replicating copies across nodes alone
does not establish that write load is well distributed.

**Failover validation** means deliberately interrupting components during reads,
writes, and watches, then checking recovery:

- Stop the CockroachDB node serving the SQL connection or changefeed coordinator.
  Verify connections recover through a configured reachable alternative endpoint
  and clients can resume watches without missing changes or applying duplicates.
- Stop a node serving relevant ranges or introduce a network partition. Verify
  correct behavior while the database has quorum, and failures rather than false
  success when the required quorum is unavailable.
- Crash a Kine instance and reconnect clients to another instance. Verify that
  resource versions and retained MVCC history suffice to resume; local watch
  buffers must not be required for correctness.
- Interrupt transaction commit. A client may not know whether its write committed;
  verify that the driver returns the ambiguity and Kubernetes reconciles through
  reads/CAS rather than the driver blindly issuing another mutation.

The existing connection-termination regression covers one part of recovery. It
does not simulate node loss, quorum loss, range movement, alternate SQL endpoints,
or a crashed Kine process. Database replication also cannot compensate for a
client configured with only an unreachable SQL endpoint. These remain validation
items in the [issue register](docs/cockroach-native-issues.md).

## Snapshots, watches, and expiration

Each mutation atomically updates its resource counter and object and inserts a
small immutable revision anchor. The anchor's committed MVCC timestamp maps the
integer revision to an exact historical snapshot. Object history is retained
only by CockroachDB, not copied into a Kine event log. Empty or idle resources can
still be read at their current revision after their last mutation ages out.

Watches consume object changes and revision anchors with before-images and
correlate physical deletes with deletion revisions. The counter baseline is read
at the exact feed cursor. Complete object/anchor pairs are emitted in contiguous
resource-revision order, so a slow resolved frontier does not delay delivery.
Resolved frontiers establish recovery checkpoints and detect incomplete input.
Replays begin immediately before the requested revision's
commit timestamp and join buffered live events with deduplication. Buffers are
bounded; lagging or disconnected consumers are canceled and must resume/relist.
Sinkless feeds are not assumed to pin history indefinitely.
The object and anchor tables use `schema_locked=true` to avoid per-row descriptor
refresh delays; their schemas are driver-owned and fixed in this experimental
version. A future schema migration must explicitly unlock and coordinate changes.
Changefeed connections disable pgwire result buffering for prompt notifications.

CockroachDB GC reclaims MVCC history. The driver expires obsolete anchor metadata
and reports expired history as the standard etcd compacted error. Explicit etcd
compaction requests are acknowledged without triggering GC. Kubernetes' global
compactor bookkeeping advertises revision/value zero, so a resource counter
cannot invalidate unrelated caches. Leases use persisted expiration deadlines
and compare-and-swap deletes, including after restart; expiration is checked
every second in batches of up to 1,000 keys.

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

Run `go test ./...` for the default suite. Set `KINE_COCKROACH_TEST_DSN` to a PostgreSQL connection URL for a disposable CockroachDB v26.2.x cluster with rangefeeds enabled to run the native database tests with `go test -race ./pkg/cockroach ./pkg/endpoint`. Set `KINE_ORIGINAL_BINARY` to the pre-fork native executable to include the database reopen check.

Run `scripts/test-apiserver` with `KINE_ENDPOINT` pointing at a disposable database using `registry-prefix=/`. The harness creates a database per fixture and exercises both single-instance and split-instance reads and writes. Six global-compaction tests and the WatchFromZero subtest are excluded. Destroy the disposable cluster after testing.
