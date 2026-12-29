# From CockroachDB commits to Kubernetes watches

Each RoachKine process runs one live, sinkless changefeed over
`rk_unified`. CockroachDB streams rows directly over a dedicated SQL
connection. All live watches on that process share the feed. Historical
replay can temporarily open additional feeds.

```mermaid
flowchart TD
    T[One serializable commit] --> C[Resource counter]
    T --> O[Object change]
    C --> F[Shared changefeed]
    O --> F
    F --> D[Pair by domain and commit timestamp]
    D --> R[Release contiguous revisions per domain]
    R --> P[Publish each revision once]
    T -->|Local commit when next in order| P
    P --> S[Subscribers for that domain]
    S --> K[Filter by key or range and send gRPC events]
```

## How the feed produces a delete

Suppose the pods counter is 103 and a pod was last updated at revision
97. A transaction deletes the pod and advances the counter to 104.
The feed supplies two changes with the same `updated` timestamp.

| Row | Before | After |
| --- | --- | --- |
| Pods counter | 103 | 104 |
| Pod key | Pod at revision 97 | Absent |

The decoder pairs them using the domain and the full CockroachDB hybrid
logical timestamp, including logical ticks. It emits a single DELETE at
104 with the previous object at 97. For a PUT, the new object's revision
must match the counter. Each mutation must change exactly one object
and one counter. Revision 1 initializes an empty domain.

The decoder buffers changes arriving out of order. If 105 is complete
while 104 is missing, 105 waits. Other domains can advance independently.
The live feed also populates the process's recent revision timestamp cache.

## Delivery and recovery

At startup, RoachKine reads the counters at a database timestamp and
starts the feed immediately after that same timestamp. The feed requests
`diff` for previous values and `updated` for commit times. It requests
resolved timestamps every 100 ms. These checkpoints certify that changes
through that time have arrived. A complete next revision can go out
immediately. An incomplete pair at a checkpoint is an error.

A local write can publish after SQL confirms commit if the feed is
available and that revision is next in order. Publication tracks the
last revision per domain, suppressing the later feed duplicate. Other
RoachKine processes learn about the commit through their own feeds.

A new watch subscribes before reading the head. For a start revision of
zero it follows new changes. If requested changes have already been
published, RoachKine resolves the starting commit time and opens a
temporary changefeed starting one logical tick earlier. It filters that
table stream by domain, replays through the captured head, then consumes
queued live changes and skips overlap. This makes concurrent historical
replays more expensive than steady live subscriptions.

The gRPC bridge filters events by key or range. A full subscriber queue
cancels that watch so one slow client cannot stall the shared feed.
A feed disconnect cancels active watches and the process reconnects from
its last resolved timestamp. Clients can resume from their last observed
revision. Expired history requires a fresh list.

See the [feed and decoder](../pkg/unified/watch.go), [timestamp lookup](../pkg/unified/history.go)
and [gRPC bridge](../pkg/server/watch.go).
