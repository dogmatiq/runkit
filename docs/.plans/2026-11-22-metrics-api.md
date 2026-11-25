# Plan: Serve the protobuf MetricsAPI (#154)

## Where the work stands

The protobuf bump, the cluster ID, the move of the event-stream service, the
schema changes for the bindings, the service with its two calls, and the two
metrics that the cluster call reports are done. The branch is `metrics-api`. The
protobuf release is v0.12.0, which has the two calls `WatchNodeMetrics` and
`WatchClusterMetrics`. The next task reports the gauges of queues and handlers.

## Context

[#154](https://github.com/dogmatiq/runkit/issues/154) serves
`MetricsAPI.WatchNodeMetrics` and `MetricsAPI.WatchClusterMetrics`, which
dogmatiq/protobuf v0.12.0 defines in its `metricsgrpc` package, from every
RunKit node. A client such as Stories can then read the metrics that a node
supports without consuming event payloads. It is part of
[#140](https://github.com/dogmatiq/runkit/issues/140).

This issue chooses the set of metrics that RunKit supports.
[#156](https://github.com/dogmatiq/runkit/issues/156), the ProjectionAPI, needs
the set to include the compaction state now, and the reset state once #156
builds reset. [#153](https://github.com/dogmatiq/runkit/issues/153), the
EngineAPI, needs the same node ID, cluster ID and application identity in its
preamble. The OpenTelemetry metrics are
[#120](https://github.com/dogmatiq/runkit/issues/120), and stay out of this
plan.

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
  `AggregateInstancesInMemory`; `ProcessInstancesInMemory`;
  `QueueCommands{Pending,Due,Failing,Removed}` and
  `QueueDeadlines{Pending,Due,Failing,Removed}`;
  `HandlerCommands{Pending,Due,Failing,Handled}`;
  `HandlerDeadlines{Pending,Due,Failing,Handled,Canceled}`;
  `HandlerEvents{Recorded,Handled,Pending,Failing}`; `ProcessInstancesEnded`;
  `ProjectionCompactionState` and
  `ProjectionCompactions{Completed,Failed,DeadlineExceeded,Canceled}`.
  `ProcessInstanceQueueBindings` is in the set, because its index measured well,
  as the task for the schema changes says. `ProjectionResetState` is not in the
  set, because RunKit cannot reset a projection yet, and advertising a metric
  that a node can't measure fails the whole call. #156 adds it when reset
  exists.
- **The two in-memory metrics count the instances that are loaded for a
  delivery in progress.** The protocol's definition of `value`, "the
  instances that the engine holds in memory", is met. Its purpose clause,
  "without loading them from storage", is not, because RunKit keeps no instance
  between deliveries. The docs say so. The protocol is expected to gain separate
  counts for "warm" and "active" instances, so these two metrics may move to the
  new "active" one later.
- **Reach.** The protocol has two calls. The node call describes only the work
  that the node owns, and the cluster call describes the whole cluster, and any
  node can serve it. A metric that every node can read exactly from the database
  belongs to the cluster call, counted for every queue, stream and handler with
  no ownership rule: `EventStreamLength`,
  `AggregateInstanceEventStreamBindings`, and the pending, due and failing
  counts of queues and handlers. The task for each other metric chooses its
  call. The running totals, the in-flight instance counts and the compaction
  state are what only a node knows, from its own work, so they are the node
  call's.
- **The bindings counter table.** A table keyed by `(handler_key, stream_id)`,
  with a count of instances, goes into the unreleased v2.0.0 schema, so it needs
  no handling of mixed versions. The v2.0.0 migration fills it from the
  instances that a database at the earlier schema version already has bound.
  The table is named `aggregate_stream_binding_counts`, and it needs no striped
  rows, because the stream's lock already serializes its updates.
  `runkit.save_aggregate_instance` increments it at the one place where an instance's `stream_id` changes from
  NULL to a stream. The transaction already holds the stream's lock there, so
  the increment adds no wait. An index on `aggregate_instances` would still
  count every entry of the handler on each refresh, and aggregate instances are
  never deleted, so the table is better. A column on `event_streams` can't hold
  the count, because the metric reports a separate count for each handler.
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

### [x] Report the gauges of queues and handlers for commands and deadlines

The pending, due and failing counts for each queue and each handler are the
group `QueuedMessages`, and the count of in-progress process instances for each
handler and queue is the group `ProcessInstanceQueueBindings`. Both are in the
cluster call. "Due" uses the Go clock, as delivery does. One statement reads the
indexes of the queue table, and another reads the index of the in-progress
process instances. Every group runs under the duty cycle, which bounds how much
time it spends measuring, so the bindings need no interval of their own.
Measuring the cost of the queries on a large engine is part of the verification
task.

### [ ] Add counters, the running totals and the in-flight instance counts

Handled, canceled, recorded, removed and ended, and the instances that are
loaded for a delivery in progress. The count of those goes up when a delivery
loads an instance, and down when the delivery's transaction ends, in
[internal/aggregate/commandsink.go](../../internal/aggregate/commandsink.go) and
[internal/process/instance.go](../../internal/process/instance.go).

This is the hardest design. `Sink.Deliver` returns only an error, so it can't
say whether a message was handled or canceled, and counts must increase only
after the transaction commits. Show the design in words, before any code.

### [ ] Report the events that handlers have pending, handled and failing

For process and projection handlers, from the consumer's tracked checkpoint, and
never by calling application code from the metrics path. Add a read-only
accessor to the failure tracker. Measure the exact count of pending events on
about a million events, and decide on a timeout, before relying on it.

### [ ] Report the compaction state and totals

In [internal/projection/compactor.go](../../internal/projection/compactor.go):
the compaction that is running, the previous one with its outcome and interval,
the planned next one, and the four totals. Check how the compactor treats a
deadline: the supervisor retries it as a failure today, and the protocol says it
isn't one.

### [ ] Write the documentation and the changelog

The supported set, each omission, and each protocol gap. File an issue in
dogmatiq/protobuf, after the maintainer approves its wording because that
repository is public. The issue makes three points about
`AggregateInstancesInMemory` and `ProcessInstancesInMemory`:

- Each defines `value` as the instances that the engine holds in memory. An
  engine that loads an instance for each delivery can report that.
- Each also gives a purpose, "without loading them from storage". An engine
  that loads an instance for each delivery can't meet that purpose.
- RunKit is an engine of that kind, because it keeps no instance between
  deliveries.

It asks which of the two the protocol requires, or whether to add the "warm" and
"active" counts that are expected.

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
- An exact count of pending events may be slow on a large stream.
- Metrics are served only where `WithListenAddress` is set, and with whatever
  authentication the application configured.

## Not in this plan

- The OpenTelemetry metrics and traces
  ([#120](https://github.com/dogmatiq/runkit/issues/120)).
- `ProjectionResetState`, which #156 adds when reset exists.
- The engine API ([#153](https://github.com/dogmatiq/runkit/issues/153)) and the
  projection API ([#156](https://github.com/dogmatiq/runkit/issues/156)), apart
  from the groundwork that they share.

<!-- references -->

[0db592b]: https://github.com/dogmatiq/runkit/commit/0db592b
[52c5806]: https://github.com/dogmatiq/runkit/commit/52c5806
[69b66ab]: https://github.com/dogmatiq/runkit/commit/69b66ab
[6b5d2a7]: https://github.com/dogmatiq/runkit/commit/6b5d2a7
[6b8262a]: https://github.com/dogmatiq/runkit/commit/6b8262a
[85bc862]: https://github.com/dogmatiq/runkit/commit/85bc862
[a2908f9]: https://github.com/dogmatiq/runkit/commit/a2908f9
[c246401]: https://github.com/dogmatiq/runkit/commit/c246401
[d85d5e5]: https://github.com/dogmatiq/runkit/commit/d85d5e5
[dfad5e3]: https://github.com/dogmatiq/runkit/commit/dfad5e3
