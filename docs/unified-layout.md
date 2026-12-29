# Unified MVCC experiments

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
