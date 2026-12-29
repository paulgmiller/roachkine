# Unified MVCC experiments

## Format 3 uses a two-column primary key

The empty key holds the domain counter. The same revision column represents
the last modification on each nonempty object key. The partial key index
excludes counters. See [watch delivery and replay](watches.md).

On millerbee, ran the mixed workload below three times on format 2
(`f3dd5fe`), then three times on format 3, against one disposable vanilla
CockroachDB v26.2.12 node with the same memory settings as below.
Each run used 600 updates with a peer watch. Medians of per-run results:

| Format | Writes/s | Write p99 ms | Peer watch p99 ms | GET p99 ms | Page + count p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 | 514.2 | 7.98 | 8.39 | 4.34 | 15.53 |
| 3 | 525.5 | 6.80 | 7.04 | 3.85 | 13.28 |

The 2.2% throughput difference is small for this short sequential test.
The K3s replay and concurrent pagination exercise passed with the API
server watch cache disabled, as did the native and endpoint race tests.

## Format 2 removes revision anchors

Measured on millerbee with a single vanilla CockroachDB v26.2.12 node,
3 GiB in-memory storage, 384 MiB each of SQL memory and cache, rangefeeds
enabled and a 100 ms closed timestamp target. This is a short local test.
It does not estimate production traffic or replicated throughput.

### How often does a request need history?

K3s v1.35.4 started with a fresh database, created, patched and deleted a
ConfigMap and replayed changes starting at its creation. After this smoke
test we created ten more ConfigMaps, patched one twenty times and ran ten
lists with chunk size two concurrently with those patches. Each row covers
startup through the end of the exercise, including background controllers.

| API server watch cache | Historical reads / storage reads | Historical replays / watch starts | SQL searches for a timestamp |
| --- | ---: | ---: | ---: |
| Enabled | 0 / 609 | 0 / 61 | 0 |
| Disabled | 13 / 728 | 1 / 118 | 0 |

With the API cache disabled, all 13 historical reads occurred in the
160 reads after the smoke test (8.1%). The shared changefeed supplied
the timestamps for all 14 lookups. The API server and RoachKine caches
are independent. Storage reads are GET, LIST, streaming LIST and COUNT
calls, including pagination counts. A continuing watch delivers many
events per start. Neither count is a count of kubectl commands.

Run with the local image built and a disposable database container:

```sh
RK_LOOKUP_TEST=true scripts/test-k3s crdb
RK_LOOKUP_TEST=false scripts/test-k3s crdb
scripts/bench-unified lookup
go test ./pkg/unified -run '^$' -bench '^BenchmarkNativeMixed$' -benchtime=600x -count=3
```

The last two commands need `KINE_COCKROACH_TEST_DSN`. The lookup test
samples 100 prior revisions from 1,024 writes and checks each returned
timestamp against the object's actual MVCC commit. With the head already
read, cold p50/p99 was 3.623/6.005 ms. Repeating the same requests from
the timestamp cache took 7.4/23.6 microseconds. These measurements exclude
the actual GET, LIST or replay. Cold searches remain relevant after a
restart or eviction, when the feed lags, or for infrequently used history.

### Mixed workload

Three runs per version in order new, old, old, new, new, old. Each run
used four concurrent writers, 600 updates, 600 peer GETs, 75 pages and
75 counts pinned to those pages. A peer watch checked every mutation.
The table gives medians of per-run results. Latencies are milliseconds.

| Version | Writes/s | Write p99 | Watch p99 | GET p99 | Page + count p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| c41f94c | 466.4 | 9.43 | 9.99 | 4.60 | 14.94 |
| Format 2 | 506.9 | 7.27 | 7.56 | 4.00 | 15.69 |

The pinned counts needed an older revision 43, 44 and 45 times, or
132 of 225 counts (58.7%) and 132 of 2,250 total reads (5.9%).
All hit the timestamp cache. Throughput rose 8.7%. Page p99 moved
up 5.1% with only 75 samples per run and substantial variation.
An earlier exploratory run overlapped K3s and is excluded from this
comparison. It recorded 131 cache hits and no searches over 2,250 reads.

## Archived format 1 experiments

The remaining results and command variants refer to commit `c41f94c`.
The format 2 measurements above supersede its schema recommendations.

## Setup

Ran on millerbee with vanilla CockroachDB v26.2.12 and three replicated
nodes sharing the host and SSD. Each had three CPUs, 768 MiB cache,
512 MiB SQL memory and a 20 GiB store. SQL entered node 1. The
localities were region=local,host=n1 through host=n3. Rangefeeds were
enabled, closed timestamp target 100 ms. No mux.

Use a disposable cluster with the same node and store numbering and
set KINE_COCKROACH_TEST_DSN to the node 1 admin URL. Each run creates
and drops an isolated database. The script uses Go overlays to keep
incompatible test layouts out of the server.

```sh
scripts/bench-unified current --million
scripts/bench-unified ascending --million
scripts/bench-unified no-anchor
scripts/bench-unified no-index
scripts/bench-unified current
scripts/bench-unified lookup
scripts/bench-unified compaction
```

The history workload fixes 10,000 live pod keys, splits the primary
index at the middle key and prefers leases on node 1. Synthetic changes
use 4 KiB compressible values in transactions of 1,000. Only the timed
mutations have separate commit timestamps. No watches run during these
storage benchmarks. Three trials per layout each measure 30 counts,
30 keys-only LISTs, five full LISTs, 100 create/delete pairs and 400
individual CAS updates across four writers. The tables report medians
across trials. Read latency is the median of the trial p50s. Background
load, placement and caches can vary on a shared machine.

## Counter and anchor ordering

The new primary key puts the counter first, followed by anchors in
descending revision order and then live keys. The control puts live
keys before ascending anchors. Both use the same separate cleanup row.
After one million updates, range probes before and after timing showed
the counter and newest end of the anchor span together on range 83.
The final pod was on range 107. The ascending control placed the
counter on 123 and the newest end on 119. All probes had store 1 as
leaseholder. Neither arrangement guarantees a single-range transaction.

| Layout | Updates/s | Write p99 ms | Create/delete pairs/s | COUNT ms | Keys ms | Full LIST ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ascending | 253.17 | 43.67 | 43.22 | 19.63 | 28.31 | 87.87 |
| Descending | 294.38 | 17.99 | 46.04 | 25.98 | 34.92 | 95.83 |

Keep descending anchors. Median update throughput improved 16%, with
slower reads in this sweep. Individual update trials ranged from 114
to 271/s for ascending and 254 to 299/s for descending. The physical
placement result is stronger evidence than any one latency ratio.

## Historical revision lookup

For 1,024 individually committed changes, compare 100 historical
revision lookups against the exact timestamp of the corresponding
anchor. Binary search probes the counter at past timestamps and
uses its MVCC timestamp to tighten the high bound. The coordinate is
wall nanoseconds followed by 31 logical bits. Searching the base-10
timestamp as a continuous number produced illegal logical values.
A separate sparse variant reads checkpoints every 64 revisions.

| Mapping | Median ms | p99 ms | Mean counter probes |
| --- | ---: | ---: | ---: |
| One anchor per revision | 0.247 | 0.596 | 0 |
| Checkpoints every 64 | 3.516 | 5.603 | 5.25 |
| Counter history | 4.481 | 6.834 | 9.19 |

All timestamp comparisons matched. The counter-only search gets its
first and last bounds for free. Even with that advantage, median latency
was 18 times the direct lookup. An earlier run measured 0.277, 3.852 and
4.572 ms respectively. Keep anchors for snapshot selection and for the
revision and operation of physical deletes in the watch feed.

## Independent compaction floor

Each trial ran four writers for 400 updates while the compactor advanced
by 5,000 revisions in ten batches. The compactor waited 30 ms between
batches. Both paths used the same cleanup SQL. The control also acquired
the counter lock for each batch. A test explicitly held each lock and
verified that the opposite operation completed. The final floor and
committed head were checked after 15,000 revisions of cleanup per layout.

| Cleanup lock | Median updates/s | Median write p99 ms |
| --- | ---: | ---: |
| Counter and floor | 271.22 | 32.35 |
| Floor only | 296.20 | 16.39 |

An earlier sweep measured 283.29 versus 283.13 updates/s and 34.88
versus 23.06 ms write p99. Separating the lock helped tail latency
in both sweeps. Only the second sweep verified lease placement at
both ends. The worker scans the oldest 500 unprocessed anchors at a
time and keeps the anchor at the cutoff. An expired current revision
still supports current reads. Full object history is reclaimed by the
database's MVCC GC policy.

## Partial key index and the cost of writing anchors

On a fresh 10,000-key fixture with 10,000 updates, EXPLAIN ANALYZE on
the current COUNT statement showed use of rk_keys. It decoded 740 KiB
and made two KV gRPC calls. Forcing the primary index decoded 40 MiB
and made five calls for the same 10,001 rows including the counter.
The narrow index is useful for counts. Keys-only LIST also needs object
metadata, so the same savings cannot be assumed for it.

For the write-cost control, seed the normal fixture and omit only
the anchor insertion during timed writes. This isolates the SQL cost.
That control cannot serve historical reads or watches on new mutations.

The final short-history sweep ran after the Kubernetes suite stopped,
with the leases checked before and after each variant.

| Timed writes | Updates/s | Write p99 ms | Create/delete pairs/s | COUNT ms | Keys ms | Full LIST ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Normal | 302.70 | 15.86 | 46.52 | 10.71 | 24.53 | 92.32 |
| No key index | 236.78 | 33.86 | 47.00 | 10.64 | 23.45 | 84.83 |
| No new anchors | 304.32 | 15.04 | 46.25 | 9.89 | 24.19 | 84.87 |

Keep the key index. Removing it saved about 1% on create/delete pairs
and offered no repeatable update advantage. The hot COUNTs were similar
in latency, but the reduction in decoded bytes matters on larger data.
Skipping anchor writes improved median update throughput by only 0.5%.

The initial short-history runs saw lease changes. The script now waits
for lease placement and rejects misplaced primary probes. An additional
reverse-order sweep with concurrent API-server testing saw 72 updates/s
for normal, 207 without the key index and 294 without new anchors. The
normal trials ranged from 38 to 312/s. These runs show the impact of
host load and do not establish a precise causal throughput difference.

## Verification

Only unified MVCC is supported. Schema rejection tests check that older
stores are refused without initializing a new unified table or altering
their rows. During the original layout comparison, the Kubernetes apiserver
storage harness passed in single and split modes with the repository's
six global-compaction exclusions and WatchFromZero exclusion. The K3s
smoke test passed create, update, delete and replay. No existing
application database was migrated.
