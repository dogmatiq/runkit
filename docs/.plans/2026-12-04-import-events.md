# Plan: Import events recorded outside runkit

## Where the work stands

The behavior and the API are agreed. The import scope is written and
reviewed. Recording an instance's history is written and awaiting review. The
branch `import-events` starts at the `v0.2.0` tag.

## Context

An application that moves to runkit needs the events it recorded before the move
in its event streams, so that its aggregates rebuild their state from them and
its projections can be built from them. An import must work at any time in the
application's life, including against a database that running engines use.

The work ships first as a hotfix to v0.2.0, and is then ported to `main`.

What the code at `v0.2.0` shows:

- `eventstream.events` stores each event's envelope, its stream and offset, the
  aggregate handler key and instance ID when an aggregate recorded it, and
  `recorded_at`, which defaults to the time the row is written. No code reads
  `recorded_at`. A handler's `RecordedAt()` comes from the envelope's
  `created_at`.
- `aggregate.instances` ties each aggregate instance to one stream, in
  `stream_id`, and an aggregate rebuilds its state from that stream in offset
  order. An instance whose `stream_id` is null has no events.
- The aggregate command pump
  ([commandpump.go](../../internal/aggregate/commandpump.go)) locks the
  instance's row with `FOR UPDATE SKIP LOCKED`, and tries the command again
  later when another transaction holds the row. It creates a missing instance
  with `INSERT ... ON CONFLICT`, which waits for a transaction that holds the
  row.
- `eventstream.acquire_for_write()` locks and returns the shortest stream that
  no other transaction holds, or creates a stream.
- enginekit's `envelope.Packer` builds the envelopes of live messages.
- `eventstream.append()` takes one correlation ID for all of the events it
  appends, and has no parameter for `recorded_at`.
- Triggers on `eventstream.streams` and `eventstream.events` send the signals
  that running engines wait for, whatever writes the rows.
- v0.2.0 has no schema version and no migrations. `CreateSchema` creates each
  object that is missing. `main`'s migrations move a v0.2.0 database into the
  `runkit` schema, and drop v0.2.0's functions and triggers by name.
- The envelope format in dogmatiq/protobuf v0.7.0 is the same as on `main`.
- Dogma has no way to destroy an aggregate instance.
- `Engine.Run` builds and validates the application's configuration
  ([engine.go](../../engine.go)). `ExecuteCommand`
  ([execute.go](../../execute.go)) waits until the engine is ready before it
  does anything.
- In Dogma v0.25.0, an aggregate's `HandleCommand` receives an
  `AggregateCommandScope`, which offers `InstanceID()`, `RecordEvent()`, `Now()`
  and `Log()`. `RecordEvent()` applies the event to the aggregate root at once.
- After a command that records events, the aggregate command pump saves a
  snapshot of the root, if the root supports snapshots.

## Decided in planning

- **The hotfix imports aggregate instances only.** Importing other events, such
  as those of integrations, may follow in a later release.
- **An engine method.** `ImportAggregateInstance()` is a method of `Engine`,
  because it needs the application's handler configuration, which the engine
  builds and validates. Like `ExecuteCommand`, it waits until the engine is
  ready.
- **It looks like handling a command that has no name.** The caller passes a
  function, which the method calls with a new aggregate root, from the
  handler's `New()`, and an `AggregateImportScope` for the instance being
  imported, as `HandleCommand` is called, but with no command. The caller
  records each of the instance's events through the scope, in the order in
  which they were recorded. The scope offers `InstanceID()`, `RecordEvent()`
  and `Log()`, but not `Now()`, because the time that matters is each event's
  own. Recording an event takes the event and the time it was recorded, and
  nothing else. Recording an event applies it to the root at
  once, as a normal scope does, so an event that the root can't apply fails the
  call before anything is recorded. After the function returns, the import
  saves a snapshot of the root, as handling a command does.
- **The aggregate is named by its identity name.** The method takes the
  context, the aggregate's identity name, the instance ID and the caller's
  function, and has a type parameter for the root type, which Go infers from
  the function. The engine finds the aggregate with `HandlerByName`, and fails
  the call if there is no such aggregate, or if its `New()` returns a root of
  another type. The caller never passes the handler itself.
- **The caller's function returns an error.** An error abandons the import of
  the instance: the method rolls back and returns the error, wrapped with the
  aggregate's name and the instance ID.
- **Errors.** The method returns an error if the aggregate name or root type is
  wrong, if the instance already exists, if the caller's function fails, or if
  the database or the context does. Only the error for an instance that already
  exists is exported, as `ErrAggregateInstanceExists`, wrapped with the
  aggregate's name and the instance ID, so that a caller running an import again
  can recognize the instances it has already imported. `RecordEvent()`
  panics on an event that the aggregate doesn't record, or one that fails
  validation, as the scope for live aggregates does, and the method rolls back
  as the panic passes through it.
- **The engine builds each envelope.** It fills in the source application from
  the application, and the source handler and instance from the call. No
  command is modelled: the engine generates each event's message ID, and uses
  that same ID as the event's causation ID and correlation ID, as for a message
  that nothing caused. The
  caller never sees an envelope or a packer, and can't supply envelope
  extensions or baggage.
- **Checks.** The scope refuses an event whose type the aggregate doesn't
  record, when the caller records it.
- **One transaction per call.** The instance's history is recorded in full, or
  not at all.
- **One stream, chosen as usual.** Each call acquires one stream with
  `eventstream.acquire_for_write()`, as the transaction that handles one command
  does, ties the instance to it, and appends the instance's events to it in the
  order recorded.
- **Recorded time.** The time the caller supplies goes in the envelope's
  `created_at`, so handlers see an imported event as recorded at that time.
  The row's `recorded_at` is the time of the import, because no code reads it.
  [#166](https://github.com/dogmatiq/runkit/issues/166) removes the column in
  0.3.0.
- **Events are appended as usual.** The import calls `eventstream.append()`
  once for each event, so that each row takes its own event's correlation ID.
- **It fails if the instance already exists,** meaning it already has events.
  Imported history can only come before an instance's live events if there are
  none. This also covers running an import again: the second call for an
  instance fails. To import the history of an instance that exists, the caller
  gives it a new ID.
- **An empty history records nothing.** If the caller's function records no
  events, the call records nothing and succeeds, as a command that records no
  events leaves no instance behind.
- **Every handler receives imported events,** on every engine, as it receives
  any other event. That includes process handlers that are already running, so
  the doc comment must say so.
- **Experimental.** The method's doc comment says that it is experimental, and
  that while an import runs, nothing guarantees that the engine performs its
  other work well.
- **No metrics for imports.** When the work is ported to `main`, the import
  reports no facts, such as `EventRecorded`, for the events it imports.
- **No schema change in the hotfix.** The import uses only the tables and
  functions that v0.2.0 has.
- **The hotfix is v0.2.1,** although an "Added" changelog section would
  otherwise make it a new minor version, because v0.3.0 is the next release of
  `main`.

## Open

- **Where the hotfix's pull request goes.** It needs a base branch at
  `v0.2.0` on GitHub, which doesn't exist yet.

## Tasks

Work one task at a time, with a review after each.

### 1. Agree the API — [x]

- Words before code, one part at a time: the scope, then the method, then the
  errors.

### 2. The import scope — [x]

- `AggregateImportScope`, and its implementation in [import.go](../../import.go).
  It checks each event's type, builds its envelope, applies the event to the
  root, and keeps the envelopes for the engine method to record.
- It has no tests of its own. Only the engine method can reach it, so its
  tests are in that task.

### 3. Record an instance's history — [ ]

- In one transaction: lock or create the instance's row, fail if it has events,
  acquire a stream and tie the instance to it, append each event with
  `eventstream.append()`, and save the root's snapshot.
- `ImportInstance()` in
  [internal/aggregate/import.go](../../internal/aggregate/import.go).
- Tests, against the database alone:
  - the events are appended after a stream's existing events, the stream's
    `next_offset` advances, and the instance is bound to the stream;
  - each row's correlation ID is its envelope's;
  - the snapshot is saved at the last event's offset, or not at all if the
    root doesn't support snapshots;
  - an instance that already has events is refused, and nothing is recorded;
  - an instance that has a row but no events is imported;
  - an empty history records nothing;
  - a call that fails partway records nothing.
- The tests that need running engines are in the engine method's task.

### 4. The engine method — [ ]

- `Engine.ImportAggregateInstance()`: wait until the engine is ready, find the
  aggregate's configuration, call the caller's function with the scope, then
  record the history.
- Tests:
  - through the engine, an imported instance handles a later command with its
    history applied, both from the snapshot and by replaying the events;
  - a projection receives imported events, with `RecordedAt()` set to the time
    the caller supplied;
  - a command for an instance being imported waits until the import commits;
  - the scope refuses an event of a type that the aggregate doesn't record,
    and the call records nothing;
  - the scope applies each event to the root as it is recorded;
  - the recorded envelopes have the application, the aggregate and the
    instance as their source, the caller's time as `created_at`, and one ID as
    the message, causation and correlation ID.

### 5. Document — [ ]

- The doc comments of the method and the scope. The method's says that it is
  experimental, that nothing guarantees that the engine performs its other work
  well while an import runs, that every handler receives imported events, and
  that an instance that already exists is refused.
- A changelog entry, naming no tables, that says the method is experimental.

### 6. Release the hotfix — [ ]

### 7. Port to `main` — [ ]

- On its own branch from `main`, adapting the code to the `runkit` schema and
  its renamed tables and functions.
- Each imported event is its own correlation, so on `main` a call sends one
  correlation signal for each event. Nothing waits for those signals, so this
  is accepted, but a long history sends many notifications in one transaction.
- The import reports no facts for the events it imports, if the metrics work
  has landed.
- Add the 0.2.1 section to `main`'s changelog.

## Risks

- Each call is one transaction, so PostgreSQL can't vacuum rows that become dead
  anywhere in the database while it runs. The import sends one statement for
  each event, so an instance with a very long history makes a long transaction.
- Until a call commits, it holds the locks on the stream it appends to and on
  the instance. Commands for that instance wait. Live writers skip the stream.
- A consumer that is caught up on the chosen stream sees none of the stream's
  later live events until it has handled the imported history.
- Process handlers that are already running, on this engine and on engines that
  consume this application's events, act on imported events as if they were
  new.
- An import of many instances that stops partway leaves the finished instances
  imported. Running it again fails for each of them with
  `ErrAggregateInstanceExists`. The same error is returned for an instance
  that has live events, so a caller that skips the error can't tell the two
  apart.
