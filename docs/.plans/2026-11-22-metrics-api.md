# Plan: Serve the protobuf MetricsAPI (#154)

## Where the work stands

The protobuf bump, the cluster ID, the move of the event-stream service, the
schema changes for the bindings, the service with its two calls, and the three
metrics of the cluster call that need no queue are done. The branch is
`metrics-api`, and the protobuf release is v0.15.0. The next task moves the
measuring out of the `MetricsAPI` code into `internal/instrumentation`, so that
the running totals and the other node metrics can be built on it.

## Context

[#154](https://github.com/dogmatiq/runkit/issues/154) serves
`MetricsAPI.WatchNodeMetrics` and `MetricsAPI.WatchClusterMetrics`, which
dogmatiq/protobuf v0.12.0 defines in its `metricsgrpc` package, from every
RunKit node. A client such as Stories can then read the metrics that a node
supports without consuming event payloads. It is part of
[#140](https://github.com/dogmatiq/runkit/issues/140).

This issue chooses the set of metrics that RunKit supports. `ProjectionAPI`
reports the compaction state and the reset state, and
[#156](https://github.com/dogmatiq/runkit/issues/156) serves that API, so this
plan includes neither state.
[#153](https://github.com/dogmatiq/runkit/issues/153), the EngineAPI, needs the
same node ID, cluster ID and application identity in its preamble. The
OpenTelemetry metrics are [#120](https://github.com/dogmatiq/runkit/issues/120),
and stay out of this plan.

What the code shows today:

- [go.mod](../../go.mod) pins dogmatiq/protobuf v0.12.0.
- The engine serves one gRPC service, `EventStreamConsumerAPI`, through
  [internal/grpcserver/server.go](../../internal/grpcserver/server.go). A
  service is a plain struct with exported fields, such as `source.Server`, and
  is registered in `serve()`. The engine builds the server in
  [engine.go](../../engine.go) only if `WithListenAddress` was given, so
  without it no metrics are served. Authentication is whatever
  `grpc.ServerOption` values the application passes.
- The cluster ID is in the `runkit.cluster` table, and `Engine.nodeID` is random
  for each process start. `xconfig.FromApplication` converts an application's
  configuration to `configpb.Application`, because neither RunKit nor enginekit
  v0.32.0 did.
- RunKit has no counters, and it holds no aggregate or process instance in
  memory between deliveries.
- RunKit never calls `ProjectionMessageHandler.Reset`.
- The `inspector` branch is far behind `main` and uses the old table names. It
  is inspiration only, and nothing in this plan follows it as a specification.
  It shows one way to read the same state: a read-only transaction with a
  statement timeout, caps on counts, and queries for the queues and for pending
  events. Each task decides for itself whether any of that suits an engine that
  serves a public API.

## Decided in planning

- **The supported set.** `EventStreamLength`; `AggregateInstanceEventStreamBindings`;
  `QueueCommands{Pending,Due,Failing,Removed}` and
  `QueueDeadlines{Pending,Due,Failing,Removed}`;
  `HandlerCommands{Pending,Due,Failing,Handled}`;
  `HandlerDeadlines{Pending,Due,Failing,Handled,Canceled}`;
  `HandlerEvents{Recorded,Handled,Failing}`; `HandlerEventStreamLag`; and
  `ProcessInstancesEnded`.
  `ProcessInstanceQueueBindings` is in the set, because its index measured well,
  as the task for the schema changes says. The set is every metric in protocol
  v0.12.0, except two groups. `AggregateInstancesInMemory` and
  `ProcessInstancesInMemory` are left out because RunKit keeps no instance
  between deliveries, so it can't report what those two define.
  [dogmatiq/protobuf#49][protobuf-issue] proposes to remove them from the
  protocol. The four compaction totals,
  `ProjectionCompactions{Completed,Failed,DeadlineExceeded,Canceled}`, are left
  out because `ProjectionAPI` reports compactions, and a total suits a metrics
  system such as OpenTelemetry. [dogmatiq/protobuf#51][protobuf-compactions]
  proposes to remove them from the protocol.
- **Reach.** The protocol has two calls. The node call describes only the work
  that the node owns, and the cluster call describes the whole cluster, and any
  node can serve it. A metric that every node can read exactly from the database
  belongs to the cluster call, counted for every queue, stream and handler with
  no ownership rule: `EventStreamLength`,
  `AggregateInstanceEventStreamBindings`, and the pending, due and failing
  counts of queues and handlers. The task for each other metric chooses its
  call. The running totals are what only a node knows, from its own work, so
  they are the node call's.
- **The bindings are counted over an index, not in a counter table.** An index
  on `aggregate_instances (handler_key, stream_id) WHERE stream_id IS NOT NULL`
  gives the count for each handler and stream, and the database maintains it, so
  no function, trigger or second statement has to, and it can't drift from the
  instances. On a scratch database with three million instances, a count over
  the index took 0.2 to 0.4 s, and a new instance cost no more to write, against
  about 130 us for the upsert of a counter table. The count grows with the
  instances, but each group runs under a duty cycle, so only the age of the
  figure grows, and the figure changes slowly. If a deployment finds the count
  too slow, the step after is a counter table, keyed by handler and stream and
  counted in `runkit.save_aggregate_instance`, which reads in under a
  millisecond at any size. A first version of that table was built and is
  replaced by the index, in its own task.
- **The process bindings use a partial index** on
  `process_instances (handler_key, deadline_queue_id) WHERE NOT ended`, because
  process instances end, and a counter would need decrements and would have one
  hot row for each handler and queue. On a scratch database with 1M in-progress
  and 2M ended instances, the exact count took 45 ms with the index and 87 ms
  without it, which scans the whole 658 MB table, and inserts cost about 1 µs
  more for each row. The metric is read on a slower interval than the other
  gauges. If 45 ms proves too slow on a real workload, the next step is
  counters in several rows for each handler and queue, which are exact, and not
  a sample, because a client adds the queue values to get the handler's total.
- **The cluster ID is stored in the database.** The table `runkit.identity`
  becomes `runkit.cluster`. Its one row holds the identity of the cluster and of
  what the cluster runs: `id`, a random UUID made when the database is first
  bound; `application_key`;
  `application_name`; and, when RunKit supports a site, `site_key` and
  `site_name`, which are nullable and added with `ADD COLUMN IF NOT EXISTS`. A
  cluster is the set of nodes that share one database, which is one installation
  of one application. `cluster.Join` creates the ID on first use, and keeps refusing a
  database that is bound to a different application key. `runkit.identity`
  exists only in the unreleased v2.0.0 schema, so the change goes into the
  v2.0.0 migration and needs no new schema version. #153 uses the same ID.
- **Parallel workers are off for the metrics queries.** The duty cycle paces
  each group by the elapsed time of its measurement, because PostgreSQL doesn't
  return a query's processor time to its client. A group that queries the
  database, made with `NewDatabaseGroup`, runs each measurement in a read-only
  transaction that sets `max_parallel_workers_per_gather` to 0 with `SET LOCAL`,
  so that the elapsed time is never less than the processor time. On a scratch
  database with a million queued messages, the counts of `QueuedMessages` took
  140 to 185 ms with workers off, and one `GROUP BY` with `FILTER` took 136 to
  139 ms with 600-byte envelopes and 250 to 520 ms with 2 KB envelopes, because
  it reads every envelope. That is why the group uses one count for each state,
  each with its own index.
- **One collector for each call, not for each client.** The cluster call and the
  node call each have a `Collector`, which measures the engine only while at
  least one client is watching, and publishes the latest samples to every
  watching call. Each call holds only the sample set that it last sent, and
  sends the changes since. A sample replaces the earlier one of the same metric
  and subject, so nothing is lost, and a slow client never builds an unbounded
  queue.
- **Revisions** are the time of the measurement, as a fixed-width big-endian
  integer that the node forces to increase. All samples that one measurement of
  one group changes share one revision.
- **A failing group is retried, and it ends the calls only after the engine logs
  an ERROR.** A group whose measurement fails keeps its last sample set in the
  published result, and its loop retries with the delays of a `failure.Streak`,
  as the engine's other work does. When the streak logs its ERROR, the collector
  also publishes the error, and every call ends with `UNAVAILABLE` and a fixed
  message that has no database error text. A later successful measurement of
  that group clears the error. Ending the calls at once on the first failure
  would make every client reconnect together.
- **Groups are measured on their own timers, only while someone watches.** A
  `Group` is a set of metrics that one check reports together, and each group
  has its own loop under `dutycycle.Run`, which limits the fraction of the time
  that the loop spends measuring. The collector uses no signals to wake the
  loops. It measures on the timer, and a client sees a change within the
  interval. A group that has a cheap signal for a metric can add one in the task
  that adds the metric. Anything added to another package only for the metrics
  is called out to the user when it comes up in review, and the user decides how
  it is marked.
- **A group is named for the part of the engine that its metrics describe**,
  with no `Group` suffix. A group with one metric may take the metric's plural.
  Each metric of a manifest belongs to exactly one group, and `ClusterGroups`
  panics if one has none.
- **The preamble gives the node ID, the cluster ID, the application's
  configuration and the metrics.** The application's version is the version of
  the module that provides the application's Go type, as the running binary's
  build info records it. `xbuildinfo.VersionOfPackage` finds it, and EngineAPI
  can use the same function for the engine's own version.
- **`grpcserver.Server` registers the service whether or not its field is set**,
  as it does for the event-stream service. The engine always sets both.

- **The engine's gRPC services live in `grpcserver`.** Each service's
  implementation is one exported type, in one file of
  [internal/grpcserver](../../internal/grpcserver), which the engine constructs
  and gives to `Server`. It stays a thin layer over the engine's other packages.
  The groups, measurements, sample sets and the collector are in the package
  `internal/grpcserver/metrics`, which is a package of its own so that the
  engine can build the groups and give them to the service. The event-stream
  service moved into `grpcserver` from `source.Server`, in its own task. The
  conversion of the application's configuration to `configpb.Application` is
  `xconfig.FromApplication`, which returns the engine's configuration and the
  `configpb.Application` form together. The engine converts once, and passes the
  result to each service that needs it.

## Words

The protocol's own terms are used exactly: metric, sample, subject, reach,
revision, preamble. The names below are the ones in the code.

- A `Group` is a set of metrics that are reported together. Its check measures
  part of the engine and reports each sample to a `Measurement`.
- A `Measurement` collects the samples that one run of a group's check reports.
  Only a group makes one.
- A `SampleSet` holds the latest samples of one or more groups, one for each
  metric and subject. `AfterMeasuring` returns the sample set that follows a
  measurement, `ChangesSince` gives the messages that bring a reader up to date,
  and `Merge` combines the sample sets of several groups.
- A `Collector` measures a list of groups repeatedly while at least one caller
  is watching, and publishes a `Result`: the merged sample set and the error of
  any failing group.
- The type that holds a running total. Recommended `Total`: "A Total counts the
  occurrences of one event since the node started counting, and only ever
  increases." Alternatives: `Counter`: "A Counter counts the occurrences of one
  event since the node started."; `Tally`: "A Tally counts the occurrences of
  one event since the node started." A total of each kind is a field named for
  what it counts, such as `Handled` and `Removed`. The counters task chooses the
  name.

## Tasks

### [x] Bump dogmatiq/protobuf to v0.9.0

Do it in its own change, because #153 and #156 need the same release, and
whichever lands first makes the bump. Change [go.mod](../../go.mod) and
[go.sum](../../go.sum), and whatever the build needs. The build and the existing
tests must still pass. No changelog entry unless the build changes in a way that
a user can see.

v0.9.0 adds `ListEventStreams` and `ReadEventSegment` to
`EventStreamConsumerAPI`, so `source.Server` no longer satisfied the interface.
The change embeds `messaginggrpc.UnimplementedEventStreamConsumerAPIServer` in
it, so those two methods answer UNIMPLEMENTED, as they would from a server
that lacks them. Nothing a client can see has changed, so there is no
changelog entry.

### [x] Rename the identity table to `cluster`, and add the cluster ID

Shared with #153. Rename `runkit.identity` to `runkit.cluster`, with the columns
`id`, `application_key` and `application_name`, in
[internal/schema/internal/current/00-application.sql](../../internal/schema/internal/current/00-application.sql).
The table has no `singleton` column. A unique index on `((TRUE))` limits it to
one row, and `Join` conflicts on that index. Because a database at schema
version v1.1.0 has `application.identity`, the v2.0.0 migration, which is not
yet released, creates `runkit.cluster`, copies the row with a new random ID, and
drops the old table.

Replace `application.Bind` in
[internal/application/bind.go](../../internal/application/bind.go) with
`cluster.Join` in [internal/cluster](../../internal/cluster), and delete the
then-empty `internal/application` package. `Join` returns the cluster ID: "Join
returns the ID of the cluster that uses the database, and creates the cluster if
the database has none. It updates the stored name of the application, and
returns an error if the cluster runs a different application." The code that
creates the ID generates it in Go, and the ID is a plain `uuid.UUID`, like the
node ID. Update every document that says "identity" for this table. The engine
reads the cluster ID when it starts.

Tests, against a real database: two engines on one database report the same
cluster ID; two databases report different IDs; joining a cluster of a
different application key is still refused.

### [x] Move the event-stream service into `grpcserver`

Move `source.Server` from
[internal/eventstream/source/server.go](../../internal/eventstream/source/server.go)
into a file of [internal/grpcserver](../../internal/grpcserver), with its tests,
as the exported type `EventStreamConsumerService`, so that every gRPC service of
the engine is in one package, one file each. `Server` keeps its field that holds
the service, and the engine constructs the service.
Nothing a client can see changes. Done before the metrics service, so that the
metrics service lands beside it.

### [x] Make the schema changes for the bindings

Add the partial index to
[internal/schema/internal/current/20-process.sql](../../internal/schema/internal/current/20-process.sql).
It was measured on a scratch database already, as "Decided in planning" says.

Then add the bindings counter table, `aggregate_stream_binding_counts`, and
change `save_aggregate_instance` in
[internal/schema/internal/current/20-aggregate.sql](../../internal/schema/internal/current/20-aggregate.sql).

Tests, against a real database: the count for each handler and stream after
several binds; no double count when an instance records more events; a
rolled-back bind leaves the count unchanged.

The index is created only if it doesn't exist. `CREATE INDEX` locks its table
even when the index exists, and the engine's transactions lock
`process_instances` and `queued_messages` in both orders, so the lock-ordering
block at the top of
[internal/schema/internal/current/00-application.sql](../../internal/schema/internal/current/00-application.sql)
can't make an upgrade safe for this table. The v2.0.0 migration has a step for
each change: one creates the counter table and fills it from the instances that
are already bound, and one builds the index concurrently. The changelog entry
for the schema change says that the upgrade takes longer the more instances
there are.

### [x] Replace the aggregate counter table with an index

Remove the table `aggregate_stream_binding_counts` from
[internal/schema/internal/current/20-aggregate.sql](../../internal/schema/internal/current/20-aggregate.sql),
the block in `save_aggregate_instance` that counts a binding, the migration step
`40-count-aggregate-stream-bindings` and their tests. Add the index, created in
the v2.0.0 migration only if it doesn't exist, because `CREATE INDEX` locks its
table even when the index exists, as the comment on the index of the process
instances explains. The schema is unreleased, so no upgrade path is needed. The
group that reads the count is rewritten for the typed subjects of protocol
v0.13.0 in any case, and it then counts over the index.

### [x] Serve the two calls with the collector ([6b8262a], [52c5806])

The protocol has two calls, so the service is `MetricsService`, in
[internal/grpcserver/metrics.go](../../internal/grpcserver/metrics.go), with a
collector for each call. The cluster call reports the metrics of
`ClusterManifest`, and the node call reports none until a node metric exists.
The engine builds the service with `MinInterval` 1 s and `MaxDutyCycle` 0.1, and
registers it.

The pipeline is `Group`, `Measurement`, `SampleSet`, then `Collector`, in
[internal/grpcserver/metrics](../../internal/grpcserver/metrics).
The commits are [SampleSet][69b66ab], [Group][6b5d2a7],
[dutycycle.Run][a2908f9], [Merge][d85d5e5], [Collector][c246401], [its
rename][dfad5e3] and [the service][6b8262a].

The preamble gives the node ID and the metrics, and [the cluster ID and the
application's configuration][52c5806]. The conversion to `configpb.Application`
is `xconfig.FromApplication`, with tests, and `xbuildinfo.VersionOfPackage`
gives the version. The conversion leaves support for compaction and reset
absent, because RunKit can't tell a real `Compact` or `Reset` from a no-op.

Tests: the groups, sample sets and collector have their own tests. The service
has tests with a server that is given a database, and with real engines, for the
preamble, the metrics, new calls, a restart after the last call ends, and
`UNAVAILABLE`.

### [x] Report `EventStreamLength` and `AggregateInstanceEventStreamBindings` ([85bc862], [0db592b])

Both are `REACH_CLUSTER`, and are groups named `EventStreamLengths` and
`AggregateInstanceEventStreamBindings`, listed by `ClusterGroups`. The subject
of a length is the stream's ID, and the subject of a binding count is the
handler's key followed by the stream's ID. The `event_streams` table holds only
the application's own streams, because a checkpoint can name a remote stream
that the table doesn't hold, so remote streams are excluded.

### [ ] Report the gauges of queues and handlers for commands and deadlines

The version for protocol v0.12.0 was [68ece0e] and [8580e9e], and protocol
v0.13.0 removed its metrics. A version for v0.13.0 is shelved on the branch
`wip/metrics-api-queued-messages-v0.13`, and is rebuilt on the measuring in
`internal/instrumentation`, after the task that moves it there. Protocol v0.14.0
added `QueueCommandsOrphaned` and `QueueDeadlinesOrphaned`, which count the
queued messages that the application has no handler for. The other gauges no
longer count them, so the rebuild reports the orphaned messages in these two
metrics instead.


The scheduled, ready and failing counts for each queue, and for each handler and
message type, are the group `QueuedMessages`, and the count of in-progress
process instances for each handler and queue is the group
`ProcessInstanceQueueBindings`. Both are in the cluster call. A message is
failing if it has failed at least once. A deadline that isn't failing is
scheduled if its scheduled time is after the time of the measurement, by the Go
clock, as delivery uses it. Every other message is ready, including one that the
engine delays for its own reasons, so the group never reads `next_attempt_at`.

A command's handler isn't in its row, so the group maps each command type to
the handler that handles it. A message that the application has no handler for
counts toward its queue only, so that a metric for those messages can be added
later without changing the others. One statement counts all the messages, the failing
messages and the scheduled deadlines of each queue, type and handler key, from
one snapshot, and each count has an index that holds every column it needs. The
index `metrics_queued_messages_scheduled_by_queue` covers the deadlines that
haven't failed, and exists only for this count. An index that exists only for the
metrics has a name that starts with `metrics_`. Every group runs under the duty
cycle, which bounds how much time it spends measuring, so the groups need no
interval of their own. Measuring the cost of the queries on a large engine is
part of the verification task.

### [ ] Move the measuring into `internal/instrumentation`

The measuring becomes independent of `MetricsAPI`, so that OpenTelemetry
([#120][otel]) can use the same values later without measuring them again.

How the parts fit together, once the task is done:

```text
           components (deliveries, consumers)           database
                  │ record a total, register state           │
                  ▼                                          ▼
 ┌──────────────── internal/instrumentation ───────────────────────────┐
 │  counters, keyed by handler and message type   counting functions   │
 │  each consumer's position and failing streak   (EventStreamLengths…)│
 │                                                                     │
 │  collector: runs the database counts on the duty cycle while some   │
 │  transport has acquired them, and publishes in-memory values when   │
 │  they change. It publishes the engine's own values, no protobuf.    │
 └───────────────┬───────────────────────────────────┬─────────────────┘
                 │                                   │
     MetricsAPI (internal/grpcserver)      OpenTelemetry (#120, later)
     measurers map values to samples       counters recorded in the same call
     SampleSet: revisions, tombstones      observable gauges read the latest
     each call sends what changed          published values
```

OpenTelemetry is its own branch, after this task. For metrics, the components
know nothing of OpenTelemetry: they call `internal/instrumentation`. Whether the
same holds for traces is decided with [#120][otel].

- **`internal/instrumentation` measures, and knows nothing of protobuf or
  gRPC.** It holds the functions that count what the database keeps, such as the
  queued messages, which take an `xsql.Querier` and return the engine's own
  values. It also holds the collector, which runs each measurement while at least
  one transport has acquired it, and publishes each new value.
- **A database measurement runs on the duty cycle**, in a read-only transaction
  with parallel workers off, which begins on the first query, so a measurement
  that reads only memory never takes a connection.
- **Every poller on a node draws from one shared duty-cycle budget.** One poll
  runs at a time, and the node's total time spent polling stays within
  `MaxDutyCycle`, however many pollers there are. Each poller keeps its own
  `MinInterval`. The budget lives in `internal/dutycycle`, and OpenTelemetry's
  pollers will draw from it too.
- **An in-memory value is published when it changes.** A component records the
  change in `internal/instrumentation`, which signals without blocking. The first
  change after a quiet period is published at once, and later changes are merged
  into at most one publication per `MinInterval`. A component that stops removes
  its values, so their subjects become tombstones.
- **A running total is recorded in one call** in `internal/instrumentation`,
  which increments the counter that `WatchNodeMetrics` reads, and which will also
  record the OpenTelemetry counter.
- **The two scopes are separate measurements.** The cluster call needs the whole
  cluster, measured while a client watches it. The node call and OpenTelemetry
  need the node's own share. Each runs at most once at a time, whatever needs it.
- **`MetricsAPI` keeps only the mapping.** Each `Measurer` turns each value of
  one poller into a `Measurement`, which holds samples built with the generated
  builders. The service keeps the list of supported metrics by hand, and panics
  if a measurer reports a metric that isn't on it. Samples are keyed by the
  metric's message name and the subject from `metricsgrpc.Metric`, with no
  reflection. The `SampleSet`, revisions and tombstones stay.
- **The service builds its own measurers**, from the database and the protobuf
  form of the application, which also gives the handler keys and routes that the
  measurers need. The engine passes no measurers.
- **`MetricsAPI` isn't driven by OpenTelemetry.** The cluster call and the
  metrics for each queue have no OpenTelemetry instrument, OpenTelemetry's
  in-process reader is pull only, and `MetricsAPI` must work without it.

The names in the new layer are chosen before any code is written.

### [ ] Add counters, the running totals

Handled, canceled, recorded, removed and ended.

This is the hardest design. `Sink.Deliver` returns only an error, so it can't
say whether a message was handled or canceled, and counts must increase only
after the transaction commits. Show the design in words, before any code.

The protocol counts for each handler.
[dogmatiq/protobuf#50][protobuf-by-type] asks it to count by message type as
well, so this task counts for each handler until the protocol changes.

### [ ] Report each handler's event stream lag, and its handled and failing events

For process and projection handlers, and never by calling application code from
the metrics path. Both go on the node call, because only the node that consumes
a stream for a handler knows how far the handler has read.

`HandlerEventStreamLag` counts the events of any type after the offset that the
handler has reached, so it needs no count of the events of the handler's types.
It comes from the consumer's reading position and the stream's length, not from
the stored checkpoint, because the stored checkpoint can trail past the events
that the handler skips, as the contract of the sink in
[internal/eventstream/sink.go](../../internal/eventstream/sink.go) says. A
segment's stream length is absent if its source doesn't know it, and the task
decides what to report then.

`HandlerEventsFailing` counts the streams on which the handler's sink is
failing, because a stream stops at a failing event and the consumer retries it.
It comes from the tracker of the sink's failures, in
[internal/eventstream/consumer.go](../../internal/eventstream/consumer.go),
which needs a read-only accessor that says whether a streak is in progress. That
tracker has no quiet period, so a streak ends at the next success.

### [ ] Write the documentation and the changelog

The supported set, each omission, and each protocol gap. The omissions are
`AggregateInstancesInMemory` and `ProcessInstancesInMemory`, which
[dogmatiq/protobuf#49][protobuf-issue] proposes to remove from the protocol, and
the four compaction totals, which
[dogmatiq/protobuf#51][protobuf-compactions] proposes to remove. A protocol gap
is the count by message type, which [dogmatiq/protobuf#50][protobuf-by-type]
asks for.

Also update the `WithListenAddress` doc comment, which must say that metrics are
served to any client that can connect, as events are; the README; and
[CHANGELOG.md](../../CHANGELOG.md).

### [ ] Verify against a real cluster

With three nodes: the reach of each metric, revisions, resets and zeros,
ownership moving between nodes, the unsupported and unavailable cases,
consistent IDs, cancellation and reconnecting.

## Verification

Use `make` targets only: `make test` and `make precommit`. Precommit can fail
with port exhaustion in `internal/eventstream/source`; rerun it with `-p 1`.
Tests use a real PostgreSQL through `xtesting.RunEngines` and
`xtesting.StartCluster`, and `xtesting.DialGRPC` for the client. Don't write
tests for the xtesting helpers themselves.

## Risks

- Running totals restart from zero with the process. The protocol allows it,
  and the docs must say so.
- Per-queue subjects include the IDs of old nodes, so zero subjects need
  pruning, or the maps grow.
- Metrics are served only where `WithListenAddress` is set, and with whatever
  authentication the application configured.

## Not in this plan

- The OpenTelemetry metrics and traces
  ([#120](https://github.com/dogmatiq/runkit/issues/120)).
- The engine API ([#153](https://github.com/dogmatiq/runkit/issues/153)) and the
  projection API ([#156](https://github.com/dogmatiq/runkit/issues/156)), apart
  from the groundwork that they share.
- The compaction totals. `ProjectionAPI.GetCompactions` reports the compaction
  that is running, the previous one and the planned next one, and #156 serves
  that call. OpenTelemetry records how long each compaction took, by outcome,
  which also gives the totals. Check how the compactor treats a deadline there:
  the supervisor retries it as a failure today, and the protocol says it isn't
  one.

<!-- references -->

[0db592b]: https://github.com/dogmatiq/runkit/commit/0db592b
[52c5806]: https://github.com/dogmatiq/runkit/commit/52c5806
[68ece0e]: https://github.com/dogmatiq/runkit/commit/68ece0e
[69b66ab]: https://github.com/dogmatiq/runkit/commit/69b66ab
[6b5d2a7]: https://github.com/dogmatiq/runkit/commit/6b5d2a7
[6b8262a]: https://github.com/dogmatiq/runkit/commit/6b8262a
[8580e9e]: https://github.com/dogmatiq/runkit/commit/8580e9e
[85bc862]: https://github.com/dogmatiq/runkit/commit/85bc862
[a2908f9]: https://github.com/dogmatiq/runkit/commit/a2908f9
[c246401]: https://github.com/dogmatiq/runkit/commit/c246401
[d85d5e5]: https://github.com/dogmatiq/runkit/commit/d85d5e5
[dfad5e3]: https://github.com/dogmatiq/runkit/commit/dfad5e3
[protobuf-by-type]: https://github.com/dogmatiq/protobuf/issues/50
[protobuf-compactions]: https://github.com/dogmatiq/protobuf/issues/51
[protobuf-issue]: https://github.com/dogmatiq/protobuf/issues/49
[otel]: https://github.com/dogmatiq/runkit/issues/120
