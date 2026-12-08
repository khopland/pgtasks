# Changelog

What changes in each release of pgtasks. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, a minor version may
break the API; from 0.3.0 onward, the schema only ever moves forward, with migrations the store
applies itself.

## [Unreleased]

> **Upgrading from 0.4.0:** fan-in's headers are renamed from `pgtasks.fanin.*` to
> `pgtasks-fanin-*`, and nothing needs doing. Fan-in reads each header under its new name first and
> its old name second, so children pushed before the upgrade still join their barriers.
> `FanIn.batch` writes both names, so in a rolling upgrade, nodes still on 0.4.0 count the children
> that upgraded nodes push. The release after this one drops the old names: upgrade every node,
> and let barriers opened under 0.4.0 complete, before moving on to it.
>
> The schema moves to version 5 (`V005__running_tasks.sql`): four nullable columns on
> `pgtasks.queue` (`progress`, `progress_message`, `progress_at`, `cancel_requested_at`) and a
> small partial index, applied by the store at start. It records `compatible_from = 4`, so 0.4.0
> nodes keep running beside upgraded ones during a rolling upgrade. They don't report progress
> and don't act on a request to stop, which waits for the task's next claim by an upgraded node.

### Added

- Pushing from SQL ([docs/sql.md](docs/sql.md)): `pgtasks.push(topic, identifier, payload, ...)`
  pushes a task from any transaction, from any language, psql, `pg_cron` or a trigger, with every
  option of a Java `Creation` as a named argument and all four insertions, under the same locks as
  the Java store. It returns the task's id, or `NULL` for a duplicate dedup key, and refuses a
  topic nobody registered, as a JVM push does. It is `SECURITY DEFINER`: a role that pushes needs EXECUTE on it and USAGE
  on the schema, no rights on the tables. EXECUTE is revoked from `PUBLIC`.
- `pgtasks.create_trigger(table, topic, ...)` turns a table's inserts, updates or deletes into
  tasks in the same commit, and registers the topic: identifier from the primary key or a named column, the row as a JSON
  payload, the headers `pgtasks-table` and `pgtasks-operation`, an optional `WHEN` condition.
  `pgtasks.drop_trigger(table, topic)` removes it.
- Workers in any language ([docs/sql.md](docs/sql.md#workers-in-any-language)):
  `pgtasks.register_worker`, `claim`, `complete`, `fail`, `heartbeat` and `unregister_worker`. A
  worker is a node; completions are fenced by the claim number; a claim requeues the tasks of
  workers past their expiry and promotes due tasks itself, so workers need no JVM node. Claims are
  FIFO by priority, without SINGULAR orderings or fairness groups. A Python worker in
  `examples/python-worker`.
- Repeatable schema files `R__push.sql`, `R__push_trigger.sql` and `R__worker.sql`.
- Durable workflows (incubating): new module `pgtasks-flow`. A `Workflow<I, O>` is plain Java run
  with a `Flow`, whose calls are journaled in Postgres (`flow_run`, `flow_event`, applied as the
  extension schema `flow`) or in memory, so a run survives crashes and restarts and resumes from its
  journal on any node. `Flows.of(Flows.register(ref, workflow))` registers workflows under a
  `WorkflowRef`; `flows.start(ref, key, input)` starts a run in the caller's transaction
  (`on(connection)`, `independently()`), once per key. Each workflow is driven through the topic
  `flow.<name>`, one driver task per run; each activation raises the run's fence, and every
  checkpoint is written only while it holds. Steps: `step` (at least once, journaled once), `call`
  (with an idempotency key), `transact` (JDBC writes committed with the checkpoint, exactly once),
  with `StepOptions` retries and `StepFailedException`; `now`, `uuid` and `random` replay the same.
  A run whose code no longer matches its journal is `STUCK` (`NonDeterminismException`, driver task
  dead-lettered). `RunHandle.await` and `result()` are told of finished runs on every node.
  `FlowTester` runs workflows in memory and checks `crashAfterEachStep`. Operator views follow.
- Workflows wait without holding a thread: `Flow.sleep`, `sleepUntil`, `await(SignalRef)` and
  `await(SignalRef, timeout)` end the activation with the run `WAITING` (`RunView.waitingFor`,
  `wakeAt`), and a step whose next attempt is more than 5 s off waits the same way (`step_retry`
  in the journal). `Flows.signal(workflow, key, signal, payload[, dedupKey])` keeps a signal in the
  new table `flow_signal` and wakes the run, in the caller's transaction (also on `on(connection)`
  and `independently()`); awaits consume signals oldest first, including ones sent before the run
  waited. `Flows.cancel(workflow, key, reason)` and `WorkflowRegistration.Options.deadline` end a
  run `CANCELLED`: the next call that does new work throws `CancelledException`; a `STUCK` run is
  cancelled without running its code. `FlowTester` adds `signal`, `cancel`, `pendingSignals` and
  `runToEnd()`; `run` and `runUntilIdle` now stop at waits instead of jumping the clock, and
  `advance` runs what came due.
- Composing workflows: `Flow.startChild` / `child` run another workflow as a child run, started in
  the checkpoint's transaction (`RunView.parentRunId`); a finished child signals its parent, whose
  `ChildHandle.result()` returns the output or throws `ChildFailedException`, and a parent that
  ends failed or cancelled cancels its unfinished children. `Flow.all` and `any` run branches in
  parallel on virtual threads, journaled under `<seq>.<branch>.<n>`; `any` journals the winner and
  stops the others. `Flow.onFailure(name, step)` registers compensations, run as `undo <name>`
  steps last first when the workflow fails or is cancelled (`COMPENSATING`, then `FAILED` or
  `CANCELLED`, or `COMPENSATION_FAILED`). `Flow.continueAsNew(input)` starts the run over with an
  empty journal (`RunView.generation`); journals hold at most `Flow.MAX_JOURNAL` (10,000) events,
  with a warning at 80 %. `Flow.version(changeId, min, current)` and
  `WorkflowRegistration.Options.minRunVersion` let code change under runs in flight.
  `Flow.publish(key, value)` keeps a value (new table `flow_state`) that `RunHandle.query(key,
  type)` reads.
- Operating workflows: the operator views `flows` (runs by status per workflow, the runs that
  finished in the last 24 hours by status and by hour, and a topic status for stuck runs) and
  `flow-runs` (stuck, failed and unfinished runs, with Signal, Cancel, Terminate, Retry and Skip
  compensation). A run opens in full by its id or as `<workflow>/<key>`, with its journal and its
  driver tasks (`GET /actuator/tasks/extensions/flow-runs/row?key=order/o-1`), and so do its
  actions. `Flows.run(workflow, key)` finds a run by its key, and `Flows.finished(since)` counts
  finished runs by workflow, status and hour. `Flows.terminate(runId, reason)` ends a run `TERMINATED` without compensating; `retry(runId)`
  runs a `STUCK` run again (its dead-lettered driver task discarded) or a `FAILED` /
  `COMPENSATION_FAILED` one from the step that failed; `skipCompensation(runId)` goes on as if the
  failed compensation succeeded; `counts()` counts runs by workflow and status. The leader's job
  `flow-retention` deletes finished runs after the per-topic setting `flow.retention` (30 days;
  `flows.retention-interval`, hourly). `Flows.listener(FlowListener)` is told of activations, steps
  and status changes. `FlowTester.replay(workflow, run, journal)` replays an exported journal
  through the code without doing new work, throwing if it no longer matches.
- `pgtasks-micrometer`: `FlowMetrics`, with `pgtasks.flow.runs`, `pgtasks.flow.run.duration`,
  `pgtasks.flow.step.duration`, `pgtasks.flow.step.failures`, `pgtasks.flow.replay.events`, and the
  gauges `pgtasks.flow.waiting` and `pgtasks.flow.needs.operator`. The alert rules add
  `PgtasksFlowNeedsOperator` and `PgtasksFlowStepsFailing`.
- Spring Boot starter: `TaskFlowsAutoConfiguration` makes a `Flows` bean of every
  `WorkflowRegistration` bean, and `FlowMetrics` with a meter registry; flow settings are topic
  properties, as `pgtasks.topics.flow.<name>.flow.retention`.
- `ExtensionContext.codec(type)`: the engine's codec for a type outside any topic.
- Docs: [Workflows](docs/flows.md), a guide to `pgtasks-flow` with its guarantees, determinism
  rules and a comparison with Temporal, DBOS and Restate; [the workflow benchmark](docs/benchmarks/2026-12-07-flows.md)
  (`FlowSoakBenchmark`: a soak under node kills, freezes and restarts, throughput, replay and
  100,000 sleeping runs); and the order service's profile `flow`, the order as a workflow.
- The operator API: each topic in the overview and in `topics` has an `owner`, the extension that
  registered it on this node (`feeds` for `feed.<name>`, `flows` for `flow.<name>`), or `null` for
  the application's own. The `feeds` view has the columns `source` (what the source reads, as its
  new `FeedSource.description()` says: "Kafka topic orders", "SQS queue ...", a feed's or log's
  URL without its user info and query), `source-type` (its class) and `into` (the topics the feed
  pushes into). `ByteLog.description()` describes a log the same way. A view's value may be a
  list, such as the topics of a `topic` column.
- Operator views open rows: `OperatorView.hasDetail()` and `detail(key)` return a row in full, an
  `OperatorView.Detail` with fields, values, actions and `OperatorView.Table`s of its own, served
  at `GET /actuator/tasks/extensions/{view}/row?key=` (and by `pgtasks-http`). Column kinds
  `STATUS` (a badge), `TASK` (a link to a task) and `SERIES` (numbers over time, as a bar chart).
  `Column.payload()` marks a column of task data, which the endpoint hides as `******` unless the
  caller may read values, as it hides payloads.
- Waiting for a result ([docs/concepts.md](docs/concepts.md#waiting-for-a-result)):
  `tasks.pushAndAwait(topic, identifier, payload, timeout)` pushes a task in a transaction of its
  own and returns its handler's output once it finishes, on any node. A dead letter, cancel,
  discard or expiry throws `TaskFailedException`. `Creation.awaited()` marks a task pushed in your
  own transaction, and `tasks.result(id)` gives a future of the finished `TaskView`. An awaited
  task's completion sends its id on the engine's `result` channel at commit. Each node also checks
  its waiters' tasks on every heartbeat, for a lost message or a task that ends another way.
- `Awaiters<K, V>` (`engine.extension`): waits on any node for something to finish, looked at on a
  channel's messages and on every heartbeat. `Tasks.result` and `RunHandle.await` both use it.

- Long-running tasks ([docs/concepts.md](docs/concepts.md#long-running-tasks)). Claims have no
  lease to renew; the topic's `batchDeadline` is the only limit, and the docs now say when to raise
  it.
  - `Work.extendDeadline(atLeast)` and `Batch.extendDeadline(atLeast)` move the batch's deadline
    later, by up to 365 days, from inside the handler; `deadline()` reads it. It never moves
    earlier, and can't be extended once it has passed. Health counts a claim as stuck only past
    its extended deadline.
  - `Work.progress(fraction, message)`, `progress(message)` and `Batch.progress(task, ...)` report
    how far a task has got. The engine keeps the latest report of each task and writes those of
    every task a node runs at most once a second, in one statement. `TaskView.progress()`
    (`TaskProgress`: fraction, message, reportedAt) shows it while the task is active, in
    `admin()`, the endpoint (`progress` on a task) and the dashboard (a progress bar on the task
    page and in a topic's queue).
  - `TaskAdmin.cancelRunning(topic, ids)` and `cancelRunning(topic, query)` ask running tasks to
    stop. The request reaches the task's node over NOTIFY on the engine's new `cancel` channel, or
    on its next heartbeat, and interrupts the task's decider. `Work.cancelRequested()` and
    `Batch.cancelRequested(task)` let handlers check it. A task asked to stop finishes as
    `cancelled` whatever its handler returns, unless it was decided first. One whose node dies is
    cancelled at its next claim, before it runs. `TaskView.cancelRequestedAt()` shows the request.
  - `Decision.cancelled(reason)`: a handler ends a task as `cancelled` itself.
  - The endpoint's and dashboard's cancel also asks running tasks to stop, and answers with
    `cancelling` beside `cancelled`. The dashboard has "Stop and cancel…" on running tasks.
  - TCK: `RunningTaskTck`, for the store's side of all three.
- Payload encryption ([docs/encryption.md](docs/encryption.md)): new module `pgtasks-crypto`.
  `PayloadEncryption` wraps a codec (`codec(delegate)`) or every codec of a source
  (`codecs(new JacksonPayloadCodecs())`), so what it stores is AES-GCM ciphertext,
  `pgtasks-enc:v1:<key id>:...`: task payloads in the queue, the history, dead letters and the
  archive, and a workflow's input, output, step results, published values and signals in
  `flow_run`, `flow_event`, `flow_state` and `flow_signal`. A `KeyProvider` gives the key to
  encrypt with and finds any key by its id, so keys rotate and old values stay readable;
  `KeyRing` keeps keys in memory, shared or per subject. A `SubjectResolver` picks a value's
  subject from the value, the task's identifier or headers, or the run's key: deleting a subject's
  keys (`KeyRing.shred`) shreds its values everywhere they are stored. Values in clear are refused
  unless `acceptPlaintext(true)`, for rolling it out.
- `PayloadShreddedException`: what a codec throws for a value whose key was deleted. A task whose
  payload is shredded finishes `filtered` without running (no attempt, no dead letter); a workflow
  run whose values are shredded ends `FAILED` without running its compensations.
- `PayloadContext`: the topic, identifier and headers a value is encoded for, which the engine
  sets while it encodes a push's or an operator's payload, and `pgtasks-flow` while it encodes a
  run's values (the driver topic and the run's key), for codecs that choose by them.
- `PayloadCodec.encodeText(text)`: the stored form of a payload given as text in the codec's format;
  `PayloadCodec.gzip` compresses it.

### Changed

- Breaking, for long-running tasks:
  - `Work` and `Batch` have new abstract methods (`progress`, `cancelRequested`, `deadline`,
    `extendDeadline`), so implementations outside pgtasks must add them.
  - `Decision` has a new subtype, `Decision.Cancelled`: a `switch` over decisions needs a case for
    it. Decisions merge by severity, cancelled first.
  - The `TaskStore` SPI has three new methods, `recordProgress`, `requestCancel` and
    `cancelRequests`, and a `ProgressReport` record. `ClaimedTask` has `cancelRequested()`, and
    `Resolution.Finished` also takes `Outcome.CANCELLED`.
  - `TaskView` has `progress()` and `cancelRequestedAt()`. `EngineCore` has a new component.
  - `cancel` is one of the engine's channels now, so an extension can't register a channel of that
    name.
  - The schema version is 5; the repeatable view `R__task_view.sql` is at revision 5.
- `TaskEndpoint.readPart`, the Actuator read operation, takes one more query parameter, `key`, for
  `extensions/{view}/row?key=`. Spring calls it; code that called it directly passes one more
  `null`.
- A new dashboard, built with React and Vite from `pgtasks-http/src/main/dashboard` into the same
  four files under the same Content-Security-Policy. The overview opens on what needs a look, or
  "All clear". Topics that extensions registered for themselves (a feed's `feed.<name>`, a
  workflow's `flow.<name>`) are hidden from the topic lists unless asked for, and their pages say
  which feed or workflow they belong to. A topic opens on its recently finished tasks, with a count
  per outcome and filters, beside tabs for the queue, dead letters and settings. Feeds have a page
  showing what each reads, through which topic, into which topics, and its partitions' lag and
  health; workflows have one with each workflow's runs in flight, the runs that need an operator,
  and how runs finished over the last 24 hours as an hourly chart, and every run has a page with
  its journal as a timeline, its input, output and error, and its driver tasks. Any extension
  view whose rows open shows them on a page of their own. Global search in the header, a dark theme,
  and a layout for narrow screens. The Maven build downloads Node (into the local Maven repository)
  to build it.
- `Tasks` has two new methods, `pushAndAwait(topic, creation, timeout)` and `result(taskId)`, so a
  `Tasks` implemented outside pgtasks must add them.
- `result` is one of the engine's channels now, so an extension can't register a channel of that name.
- Header names starting with `pgtasks-` are now documented as reserved for pgtasks and its
  extensions (`Creation.withHeader`, [docs/concepts.md](docs/concepts.md#tasks-and-identifiers)).
  Setting one by hand may change how a task is handled. Nothing enforces this.
- Fan-in's headers use dashes now, like every other pgtasks header: `FanIn.BARRIER_HEADER` is
  `pgtasks-fanin-barrier` (was `pgtasks.fanin.barrier`), `FanIn.EXPECTED_HEADER` is
  `pgtasks-fanin-expected` (was `pgtasks.fanin.expected`) and `FanIn.RULE_HEADER` is
  `pgtasks-fanin-rule` (was `pgtasks.fanin.rule`). Code that uses the constants needs no change.
  Code that sets or reads these headers by their literal names should switch to the constants or
  the new names.

- An operator's edited payload (`TaskAdmin.reviveWithPayload`, `revive-with-payload`) is typed
  in the codec's format and stored as `PayloadCodec.encodeText` makes it: as it is for most codecs,
  compressed by `PayloadCodec.gzip` when it is long enough, encrypted by `pgtasks-crypto`. It was
  stored exactly as sent.
- A signal an operator sends a workflow run is kept in `flow_signal` as the engine's codec for
  `String` stores text, and journaled as the signal's codec stores it (`encodeText`), so with
  encrypting codecs it is never in clear.
- A coalescing push (`merge`) onto a waiting task whose payload is shredded stores the pushed
  payload, instead of failing.

### Deprecated

- Fan-in's dotted header names (`pgtasks.fanin.barrier`, `pgtasks.fanin.expected`,
  `pgtasks.fanin.rule`): still read, and still written by `FanIn.batch`, for this release only.

## [0.4.0] - 2026-12-07

> **Upgrading from 0.3.x:** the schema moves from version 1 to 4 (`V002__task_ttl.sql`,
> `V003__fencing.sql` and `V004__fairness_groups.sql`), and each records `compatible_from` at its
> own version, so 0.3.x nodes refuse to start against it. 0.3.x nodes already running would claim
> tasks past their deadline, fail to read `OutcomeRollup`'s rollups, claim without raising the
> claim number, start extension data versions over at 1, miss grouped ready tasks (they left
> `queue_ready_idx`'s rows), and drop the group in their pushes and completions. Stop every 0.3.x
> node before the first node of this release applies the migrations; this upgrade can't be rolled.
> A role that runs a `validate` schema needs USAGE on the new `extension_data_version_seq`.
> Open fan-in barriers needn't drain first. See **Changed** for the API and SPI breaks.

### Added

- Task deadlines: `Creation.withTtl(Duration)` (counted from the push) and
  `Creation.withExpiresAt(Instant)` (by the store's clock). A task no node has claimed by its
  deadline never runs: the housekeeping leader sweeps it out of the queue as the new
  `Outcome.EXPIRED`, reported to completion hooks and batch listeners as
  `TaskObserver.Result.EXPIRED`. A claim clears the deadline, so retried and dead-lettered tasks
  never expire. Expired tasks are skipped by claims and promotion and stop holding back later
  tasks under an ordering until the sweep reaches them. The handler sees the deadline on
  `Task.expiresAt()` / `Work.findExpiresAt()`, operators on `TaskView.expiresAt()`, the task
  endpoint's `expiresAt` and the dashboard. Expired tasks are kept for 7 days by default
  (`retain.expired`), and `ephemeral()` keeps none.
- Schema version 2 (`V002__task_ttl.sql`): `pgtasks.queue.expires_at`, the partial index
  `queue_expires_idx`, the `expired` value of `pgtasks.task_outcome`, and `expires_at` at the end
  of `pgtasks.task_view`.
- `OutcomeRollup` counts expired tasks (`Counts.expired()`); it still reads rollups stored by 0.3.x.
- Fairness groups: `Creation.withGroup(String)` puts a task in a group, such as its tenant. A
  topic with grouped ready tasks claims round-robin across its groups instead of by priority and
  push order alone: tasks without a group form one shared group in every claim, the groups are
  visited in code point order after where the node's last claim ended (wrapping around), each
  gets an equal share of the batch, and the batch comes in rounds (every group's first task, then
  every group's second). Priority orders tasks within a group and within a round. A claim visits
  at most four times its batch size of groups, and the node claims again at once to go on from
  where it stopped. Topics without grouped tasks claim as before. The group is on `Task.group()` /
  `Work.findGroup()`, `TaskView.group()`, the task endpoint's `group` and the dashboard, kept by
  retries, coalescing pushes (the new creation's), replay and history, and searchable with
  `TaskQuery.withGroup`, `FinishedQuery.withGroup` and `group=` on the topic's `tasks` and
  `finished` endpoints. The `cancel`, `release` and `run-now` actions take `{"group": "..."}`.
- Per-group caps: `TopicOptions.maxActivePerGroup(n)` and the override
  `topics.<topic>.max-active-per-group` (a number, or `unlimited`): no group runs more than `n`
  tasks at once across every node. A claim passes over a group at its cap and takes from the
  others, and a node that finishes a batch of a capped topic claims again at once to fill the
  freed slots. Exact under concurrent claims (Postgres takes a transaction-scoped advisory lock per
  capped group while it claims). It generalises `SINGULAR_BY_IDENTIFIER`'s one at a time to `n`
  for a group, and combines with every ordering. Tasks without a group are never capped.
- Schema version 4 (`V004__fairness_groups.sql`): a `group_key` column on `pgtasks.queue`,
  `pgtasks.task` and `pgtasks.task_archive`; `queue_ready_idx` now covers only ungrouped ready
  tasks, beside the new partial `queue_group_ready_idx (topic_id, group_key, priority DESC, task_id)`
  for grouped ones and `queue_group_active_idx (topic_id, group_key)` for counting a group's active
  tasks; `task_group_idx` and `task_archive_group_idx` for finished search by group. `group_key`
  is added at the end of `pgtasks.task_view`. A claim walks the groups with a loose index scan, so
  its cost grows with the groups it visits, not with the backlog.
- `Retry.deadLetterWhen(Predicate<? super Throwable>)` and `Retry.notCountingWhen(Predicate<? super Throwable>)`:
  classify failures by a test of the exception, such as an HTTP status or an SQLState on one
  exception class, not only by type. Tests run over the cause chain like the type lists, dead
  letters first; a test that throws counts as not matching and is logged, so it can't lose the
  batch's completion. A policy with a test is equal only to one with the same test instance;
  policies with types alone keep value equality.
- `Decision.failed(Throwable, Duration atLeast)` and `Decision.failed(String, Duration atLeast)`:
  a failure that retries no sooner than `atLeast`, such as an upstream's `Retry-After`. It is
  classified, recorded and counted (or not) like any failure, so a 429 keeps its error and the
  failure streak, which `later(Retry-After)` dropped; the retry waits the longer of the policy's
  backoff and `atLeast`, and dead-letters when no attempts are left or the time budget would be
  passed. Merging two failures keeps the first, with the longer minimum delay.
- Choose which topics a node processes, for one application deployed as several worker pools:
  `TaskEngineBuilder.includeTopics(...)` / `excludeTopics(...)` and the Spring properties
  `pgtasks.processing.include` / `pgtasks.processing.exclude` (topic names or `*` patterns such
  as `reports.*`; exclude wins over include; an entry that matches no registered topic fails
  startup). A topic left out stays registered and pushable and shows on the endpoint and
  dashboard, but the node starts no worker for it: no claims and no wake-ups. Housekeeping and
  extensions' jobs run as before. `TaskEngine.excludedTopics()` lists them, and the `tasks`
  health indicator shows them as `notProcessing`. Under `processing` rather than `topics`,
  whose keys are topic names.
- Edit & revive a dead letter: `TaskAdmin.reviveWithPayload(topic, id, payload[, payloadType])`
  revives one dead letter of the topic with a new payload in one update. The payload must decode
  with the topic's `PayloadCodec` (as the stored or new payload type) and fit `maxPayloadLength`,
  so it runs on a node that processes the topic. Suspended tasks aren't taken. Operator action
  `POST .../tasks/{id}/revive-with-payload` (`payload`, optional `payloadType`), needing both the
  mutate and the read-values permission, and an "Edit & revive…" dialog on the dashboard. The
  audit event records `payloadEdited=true` and the SHA-256 and length of the old and new payload,
  never the payloads.
- Replay: `TaskAdmin.replay(id)` pushes a finished task or a dead letter again with its topic,
  identifier, payload, payload type, headers, reference and priority, appended with no dedup key,
  as a child of the original that keeps its root. Operator action `POST .../tasks/{id}/replay` and
  a "Replay…" button on the dashboard.
- Search every topic by reference or identifier: `TaskSearch`, `TaskAdmin.search(search, limit)`,
  `TaskStore.search(...)` over the queue, history and archive (partitioned history included),
  highest id first and paged by `before`. `GET .../tasks?reference=&identifier=&before=&limit=`, and
  a "Find tasks in every topic" box on the dashboard's overview. It uses the existing per-topic
  reference and identifier indexes; no migration.
- `TaskTester.drainOnly(topic)` (and a timeout overload): drains a topic while every other topic's
  workers are held back in memory, not paused in the store, and restored when it returns or
  throws. `TaskTester.claimOnly(topic)` returns a `TaskTester.Hold` that does the same until
  closed, so a test can push a step's input, drain it and inspect what it left queued downstream.
- `TaskTester.deliverTwice(topic)` / `deliverOnce(topic)`: delivers each task of a topic twice,
  throwing the first completion away just before it commits (after the handler, resources'
  `review` and `beforeCommit`, and completion hooks ran), to prove handlers and batch resources
  survive at-least-once delivery.
- Extension API: `Extension.topics(TaskRegistry, Supplier<ExtensionContext>)` registers topics an
  extension handles itself, as a module named after it; the handlers get the engine's context once
  the extension is installed.
- Fan-in failure policies (`pgtasks-fanin`): a join's `FailurePolicy` says what a child that
  finishes without succeeding (discarded from the dead letters, cancelled, expired, or any finishing
  result added later) does to its barrier. `countTerminal()` (the default) joins once every child
  has finished; `failFast(topic, payload)` pushes a failure task, exactly once, on the first
  unsuccessful child and ignores the rest; `waitForSuccess()` keeps 0.3's behaviour. Succeeded and
  filtered children count as succeeded. The join (or failure) payload is built from a `JoinSummary`:
  succeeded and unsuccessful counts, the unsuccessful children by result, the first of them, and
  why the barrier closed. The `fan-in` operator view and `BarrierStatus` show each barrier's policy
  and its finished, succeeded and failed counts.
- Feeds: new modules `pgtasks-feed` and `pgtasks-feed-test`. `Feeds.of(Feed...)` reads each
  partition of a feed on one node at a time, through a topic of its own (`feed.<name>`) with one
  poll task per partition, and moves its cursor (stored in extension data) in the completion that
  pushes the tasks made from the page, only from the version the poll read. Sources implement
  `CursorSource<E, C>` (`read(partition, cursor, max)` returning a `Page`, `beginning`, `cursors`,
  `partitions`), optionally `SeeksToLatest`. Operators pause and resume a feed or a partition, seek,
  reset to the beginning or the latest entry, and read now, in Java and in the `feeds` operator view.
  Settings `feed.page-size` and `feed.poll-interval` per feed topic, `feeds.keeper-interval` per
  engine. `pgtasks-feed-test` has `CursorSourceTck` and `MemoryFeed`.
- Feed replays and time: `Feeds.replay(feed, partition, from, to)` (cursors or instants) reads a
  part of a partition again beside the live reading, through a poll task of its own with its own
  cursor, pushing with the `pgtasks-feed-replay` header; `replays`, `cancelReplay`,
  `seekToTime` (one partition, or every partition of a feed together), and `history` (pauses,
  seeks and replays of the last 30 days). Sources opt in with `Bounded` (where an entry ends,
  cursor order) and `TimeSeekable`. Operator views `feed-replays` and `feed-history`, and
  seek-to-time and replay actions in `feeds`. Partition names can't start with `~`.
  `CursorSourceTck` checks `Bounded` and `TimeSeekable` sources.
- Feeds whose broker keeps the position: `AckSource<E, R>` (`receive`, `ack`, `nack`) and
  `Delivery`, declared with `Feed.builder(name, AckSource)`. Messages are acknowledged after the
  completion that pushed their tasks commits, and given back otherwise; such feeds pause but can't
  be moved. `Feed.source()` now returns `FeedSource`, and `Feed.acknowledged()` says which kind.
  `pgtasks-feed-test` adds `AckSourceTck` and `MemoryQueue`.
- Feeds with no position: `LiveSource<E>` (`subscribe(partition, sink)`) for Redis Pub/Sub, core
  NATS and the like, read at most once through `LiveBridge`, a `CursorSource` that listens on the
  node reading a partition and buffers what arrives between reads (`buffer`, `waitTime`,
  `takeoverAfter`, `idleTimeout`; `dropped()`, `listening()`). A node leaves a partition another
  node handed over from lately, and takes over one whose cursor was still. `pgtasks-feed-test`
  adds `MemoryPubSub`.
- Feed operations: sources can implement `Lag<C>` (`behind(partition, cursor)`, how many entries
  come after a cursor; `MemoryFeed` does). `PartitionStatus` gains `lag()`, `failures()` (failed
  reads in a row) and `failingSince()`. The `feeds` view shows them, offers `read-now` on every
  partition, and offers seek, beginning, latest and replays only where the source can: not for a
  broker-acknowledged feed or a `LiveBridge`.
- New module `pgtasks-feed-web`: `WebFeedSource` reads Atom, RSS 1.0/2.0 and JSON Feed documents as
  `FeedItem`s in order of time and id (cursor `ItemCursor`), walking back through RFC 5005 or
  `next_url` pages to the cursor, reporting a `FeedGap` when the feed no longer reaches it, and
  fetching the newest page conditionally; `Bounded`, `TimeSeekable`, `SeeksToLatest`. `SseSource`
  reads Server-Sent Events, resumed with `Last-Event-ID`. `LogSource` reads framed records by byte
  offset from a `ByteLog` (`ByteLog.file`, `HttpByteLog` by range) with a `Framing` (`jsonSeq`,
  `lines`, `lengthPrefixed`) and an `EntryDecoder`; `Bounded`, `SeeksToLatest`.
- New module `pgtasks-feed-sqs` with `SqsSource`, an `AckSource` for Amazon SQS (lanes, long
  polling, visibility timeout, decoding).
- New module `pgtasks-feed-kafka` with `KafkaSource`: a Kafka topic's partitions read as a feed's,
  from offsets pgtasks keeps (assign and seek, no consumer group), through a pool of consumers per
  node; partitions added to the topic are picked up. `Bounded`, `TimeSeekable` (offsets for a
  time) and `SeeksToLatest`, so partitions can be moved, sought by time and replayed, and `Lag`
  (the end offset less the cursor), for the `feeds` view and the `pgtasks.feed.lag` gauge. Unlike
  the other modules it has no `module-info`: `kafka-clients` declares no module name, so the jar
  is an automatic module, named `io.github.khopland.pgtasks.feed.kafka` by its manifest.
- `pgtasks-micrometer`: `FeedMetrics`, a `MeterBinder` for `Feeds`: `pgtasks.feed.partitions`, and
  per feed and partition `pgtasks.feed.lag` (for a source with `Lag`), `pgtasks.feed.cursor.age`,
  `pgtasks.feed.failures`, `pgtasks.feed.failing` (seconds since reads began failing) and
  `pgtasks.feed.paused`, from a status read at most every 10 s. `pgtasks-feed` is an optional
  dependency.
- Spring: with a `Feeds` bean, `TaskFeedsAutoConfiguration` adds the `feeds` health indicator
  (`FeedHealthIndicator`: partitions, paused ones, and failing ones with how many reads failed in a
  row and since when; failing reads don't change the status) and the `FeedMetrics` gauges.
  `docs/monitoring/pgtasks-alerts.yml` gains `PgtasksFeedFailing` and `PgtasksFeedFallingBehind`,
  and [operations](docs/operations.md#feeds) a section on running feeds.
- `examples/order-service` reads its carrier's deliveries from a JSON Feed with `WebFeedSource`
  into `orders.delivered`, and its stub publishes them.
- Docs: [Writing a feed source](docs/feed-sources.md), and `examples/feed-json-seq`, a source of
  rotated JSON text sequence segments with a composite cursor, written outside pgtasks and tested
  with `CursorSourceTck`.

### Changed

- **Breaking:** `Decision.Failed` gains a third component, `@Nullable Duration atLeast`; the
  two-argument constructor `Decision.Failed(String, Throwable)` is gone. Create failures with the
  `Decision.failed(...)` factories.
- **Breaking:** `Retry.notCounting()` and `Retry.deadLetterAt()` (the accessors listing the types)
  are removed: a policy now classifies by tests, which a list of types can't show. The
  `notCounting(Class...)` and `deadLetterAt(Class...)` builders are unchanged.
- **Breaking:** `TaskQuery.matches(...)` and `FinishedQuery.matches(...)` take the task's group
  after its reference. `TopicSettings` gains a `maxActivePerGroup` component (its canonical
  constructor takes it last) and `TopicOptions` the abstract `maxActivePerGroup(int)`.
- **Breaking:** `Outcome` and `TaskObserver.Result` have a new `EXPIRED` constant: a `switch` that
  covers every constant needs a case for it.
- **Breaking (SPI):** `TaskStore.claim` claims fairly across groups and honours
  `ClaimRequest.maxActivePerGroup()` (see its javadoc), which a custom store must implement.
  `ClaimRequest` gains `groupCursor()` and `maxActivePerGroup()` (with `withGroupCursor` and
  `withMaxActivePerGroup`); `TaskStore.Claim` gains the `groupCursor` and `moreGroups` components
  (the one-argument constructor stays). `NewTask`, `ClaimedTask` and `TaskView` carry the group,
  which a store must store, return and filter by (`TaskQuery.group()`, `FinishedQuery.group()`).
- **Breaking (SPI):** completions are fenced by a claim number (see **Fixed**).
  `ClaimedTask.builder(...)` takes the claim number after the attempt, and `ClaimedTask.claim()`
  returns it. `Completion` carries it: `Completion.of(ClaimedTask, Resolution)`,
  `Completion.of(ActiveClaim, Resolution)` or `Completion.of(taskId, attempt, claim, Resolution)`
  replace `Completion.of(taskId, attempt, Resolution)`. `ActiveClaim` gains a `claim` component
  after `attempt`. A store fences completions and `noteError` by it.
- **Breaking (SPI):** `TaskStore` gains the abstract `expireTasks(StoreTransaction, int)` (like
  `cancelTasks`), `reviveWithPayload(...)` and `search(...)`, which a custom store must implement.
  `NewTask` and `ClaimedTask` carry the deadline (`ttl()`, `expiresAt()`).
- Spring: `TaskEndpoint.readPart(...)` takes a `group` parameter, and `TaskEndpoint.act(...)`
  takes `group`, `payload` and `payloadType` parameters (binary break for code that calls them
  directly).
- Spring: the `tasks` endpoint takes an extension action's `params` as a JSON object written as a
  string (`"params": "{\"cursor\": \"12\"}"`), since an Actuator request body holds only strings: a
  nested object was refused with 400, so an action with parameters, such as a feed's seek, couldn't
  be run through `/actuator/tasks`. `TaskEndpoint.act(...)` takes `params` as a `String` (binary
  break for code that calls it directly). The `pgtasks-http` operator API takes either form.
- `pgtasks-fanin`: a barrier no longer waits forever for a child that was discarded, cancelled or
  expired: by default (`FailurePolicy.countTerminal()`) it joins once every child has finished,
  however it ended. Pass `join -> join.failurePolicy(FailurePolicy.waitForSuccess())` to keep
  0.3's behaviour.
- **Breaking:** `pgtasks-fanin` API: `FanIn.Builder.join(...)` builds the join payload from a
  `JoinSummary` instead of the barrier key (`summary.barrierKey()`; mind string concatenation such
  as `key -> "x:" + key`, which still compiles), and the
  `join(name, child, join, barrierKeyOf, payload)` overload is replaced by the options argument:
  `join(name, child, join, payload, join -> join.barrierKeyOf(...))`. `BarrierStatus.completed()`
  is replaced by `succeeded()`, `unsuccessful()` and `finished()`; the operator view's `progress`
  column by `finished`, `succeeded` and `failed`, plus `policy`. Barriers stored by 0.3.x are still
  read, so open barriers needn't drain before upgrading.
- The order-service example and the docs answer a 429 with `failed(e, retryAfter)` and
  `notCounting`, instead of `later(retryAfter)`.

### Fixed

- A completion could finish a later claim of its task than its own. Completions were fenced by
  task, node and attempt, but the attempt goes down: an uncounted failure gives it back and a
  revive resets it. So after a revive, or a release from a stale read of the node's claims, a node
  could claim a task again with the attempt and node of an earlier claim, and a handler of that
  earlier claim still running (one that ignored cancellation past a lapsed heartbeat) would
  complete the new one. Completions are now fenced by a claim number that every claim raises and
  nothing lowers: the new `pgtasks.queue.claims` column (schema version 3, `V003__fencing.sql`).
- A compare-and-set write of extension data (`putIf`, `deleteIf`) could match an entry it never
  read: a key deleted and written again, or written again once it expired, started over at
  version 1, so a write at a version read before the delete went through. A cluster circuit
  breaker could thus overwrite a breaker opened again with the state of the one before, and a
  rate-limit override cleared and set again took an operator's edit of the cleared one. Versions
  now come from one sequence for every key (`extension_data_version_seq`, created by
  `V003__fencing.sql` above the highest version stored): a write never gets a version an earlier
  write had. They no longer count 1, 2, 3 per key, and a role that runs a `validate` schema needs
  USAGE on the new sequence.
- A page of a topic's finished tasks with no indexed filter (no ids, identifier, reference or
  group) could read every finished task of the topic past the cursor and sort them, when the task
  table's statistics predated its history. It now always walks the history index and stops at the
  page's limit.
- `InMemoryTaskStore` let a node it had forgotten (silent for three days, as after a test moved a
  `ManualClock` that far) claim tasks before registering again. The completion was then thrown away
  as stale and the tasks stayed active under a node no one would requeue. Such a claim now fails, as
  Postgres's foreign key already made it fail, and the node claims again once it has registered.
  `InMemoryTaskStore.claim` now declares `SQLException`, as `TaskStore.claim` does.
- **Breaking (SPI):** `ClaimedTask.builder(...)` takes the claim number after the attempt, and
  `ClaimedTask.claim()` returns it. `Completion` carries it: `Completion.of(ClaimedTask, Resolution)`,
  `Completion.of(ActiveClaim, Resolution)` or `Completion.of(taskId, attempt, claim, Resolution)`
  replace `Completion.of(taskId, attempt, Resolution)`. `ActiveClaim` gains a `claim` component
  after `attempt`. A store fences completions and `noteError` by it.
- `pgtasks-http`: an error the handler didn't expect, such as the database being down while the
  dashboard read the overview, dropped the connection instead of answering 500: the answer was
  sent after the exchange had been closed. It is now answered with 500 and the error, unless part
  of the response had gone out already.
- `PostgresNotifier`: a listener that threw was taken for a lost connection, so the notifier
  reconnected, and the notifications after it, and those sent while it reconnected, were lost. It
  now logs the failure and goes on listening. An `Error` no longer ends the listening thread while
  `connected()` still says true; it reconnects as on any other failure.
- Feeds: a source that failed to open left the sources of the feeds before it open, since the
  engine runs no stop action for an extension whose start failed. They are now closed again.
- `HttpByteLog` left a response body open, holding its connection, when a `206` answer's
  `Content-Range` couldn't be read. Every answer's body is now closed however the read ends.
> **Upgrading:** schema version 3 records `compatible_from = 3`: nodes of a schema 2 build would
> claim without raising the claim number and restart extension data versions at 1, so stop them
> before the first node of this release applies the migration.
>
> Schema version 4 records `compatible_from = 4`: a schema 3 node's claim doesn't see grouped
> ready tasks (they left `queue_ready_idx`'s rows), and its pushes and completions would drop the
> group. Stop every node of an earlier build before the first node of this release applies it.

## [0.3.0] - 2026-12-05

> **Pre-1.0 schema & API reset:** `0.3.0` consolidates and redesigns the database schema into a
> fresh `V001__tasks_schema.sql` (splitting unfinished `pgtasks.queue` from append-only
> `pgtasks.task` and `pgtasks.task_archive`), so upgrading from `0.1.0`/`0.2.0` requires a fresh
> schema rather than an in-place migration. From `0.3.0` onward, versioned migrations are frozen
> and forward-only again. See **Changed** and **Removed** below for pre-1.0 API/SPI breaks.

### Added

- Bounded `pgtasks.identifier_state` cleanup: added `identifier_state_updated_idx (topic_id, updated_at)`
  and `topic.last_output_retention` to `V001__tasks_schema.sql`, `TopicOptions.lastOutputRetention(Retention)`
  (property override `last-output-retention`), automatic leader housekeeping pruning, and
  `TaskAdmin.purgeIdentifierState(String, Instant)` / `TaskStore.purgeIdentifierState(...)`.
- Operator HTTP hardening in `TaskHttpHandler`, `TaskHttpServer`, and Spring `TaskDashboardApi`:
  capped API `POST` request bodies (1 MiB default, configurable via `maxBodyBytes(int)`, returning
  `413`), required `Content-Type: application/json` on API `POST` requests (returning `415`), and
  added `X-Frame-Options: DENY` and `Referrer-Policy: no-referrer` to API responses.
- Versioned payload decoding (`PayloadCodec.decode(String data, @Nullable String payloadType)`):
  added a default 2-arg `decode` method on `PayloadCodec`, threaded `payload_type` through
  `BatchRun`, `DefaultTasks` coalescing/merging, and `PayloadCodec.gzip(...)` so codecs can
  dispatch across schema versions.
- Pre-1.0 value-type & enum polish: added typed `TaskView.queueState()` (`@Nullable QueueState`)
  and `TaskView.outcome()` (`@Nullable Outcome`), changed `TaskView.previousOutcome()` to return
  `@Nullable Outcome`, and converted remaining extensible `public record` types (`Pushed`,
  `TopicSnapshot`, `EngineHealth.StuckClaim`, `OperatorView.TopicState`, `OperatorView.Column`,
  `OperatorView.Row`) to `final class`es.
- Finished-task search across a topic's history: `FinishedQuery` (with `Order.NEWEST_FIRST`
  default, `Order.OLDEST_FIRST`, and keyset `FinishedQuery.Cursor` on `(completedAt, id)`),
  `Outcome.of(String)`, `TaskStore.finished(tx, topicId, query, limit)`, `TaskAdmin.finished(topic, query, limit)`,
  `GET .../topics/{topic}/finished` (`cursor`, `order`, `limit`, `identifier`, `reference`,
  `outcome`, `header`, `error`, `createdFrom`/`createdUntil`, `completedFrom`/`completedUntil`),
  and a **Finished tasks** panel in the dashboard. Covers every completed outcome (`succeeded`,
  `filtered`, `failed`, `redundant`, `cancelled`), merges `pgtasks.task` and `pgtasks.task_archive`
  in partitioned history mode, uses dynamic SQL with partition-pruning keyset predicates, and is
  backed by `task_topic_completed_idx (topic_id, completed_at DESC, id DESC)`, upgraded
  `task_completed_idx (topic_id, outcome, completed_at DESC, id DESC)`, and topic-scoped
  `task_reference_idx (topic_id, reference, id)` (plus matching indexes on `pgtasks.task_archive`).
- Unified `Retention` value type (`Retention.none()`, `Retention.of(Duration)`, `Retention.ofDays(long)`,
  `Retention.forever()`, `Retention.parse(String)`) supporting sub-day retention durations (e.g.
  `1h`, `30m`, `PT2H`) and zero-history retention (`Retention.none()`).
- Ephemeral topics (`TopicOptions.ephemeral()`, `GlobalOptions.HousekeepingOptions.ephemeral()`,
  override `pgtasks.topics.<name>.ephemeral: true`): sets `Retention.none()` on `SUCCEEDED`,
  `FILTERED`, and `REDUNDANT` so normal completions, filters, and supersedes delete from `queue`
  without writing to `task`, while `FAILED` and `CANCELLED` keep their configured history. Combines
  cleanly with `keepLastOutput(true)` via `pgtasks.identifier_state`.
- First-class opt-in `RANGE (completed_at)` partitioned history in `pgtasks-postgres`:
  `PostgresHistory.partitioned()` (or Spring `pgtasks.history.mode=partitioned` with
  `partition-duration`, `partitions-ahead`, `evacuate-to-archive`, `archive-topics`) provisions
  `pgtasks.task` as `PARTITION BY RANGE (completed_at)` with automated partition pre-creation,
  archive evacuation of `Retention.forever()` outcomes and configured archive topics into
  `pgtasks.task_archive`, and O(1) non-blocking drops via `DETACH PARTITION CONCURRENTLY`. Because
  unfinished rows live solely in `pgtasks.queue` with no FK to `task`, stuck or dead-lettered tasks
  never pin expired history partitions.
- `Insertion.COALESCE` and `Work.coalesce(...)` so handlers can stage coalesced downstream work
  atomically with batch completion, and `PushHook` / push observers receive `Insertion.COALESCE`
  accurately instead of `Insertion.SUPERSEDE`.
- `TaskEngineBuilder.storeOption(String, String)` for forwarding store-provider-specific options
  such as Postgres history layout settings.
- Strict rolling-window mode, live runtime overrides, and an operator view in `pgtasks-rate-limit`:
  `ClusterRateLimit.MODE` (`cluster.mode`, defaulting to `SLIDING`) adds an opt-in `STRICT` mode
  that tracks exact rolling-window admissions in `extension_data` so admitted claims across all
  nodes in any rolling window never exceed `PER_WINDOW`, with conservative compaction above 512
  entries and clean switching between `SLIDING` and `STRICT`. `override`, `overrides`,
  `setOverride` and `clearOverride` persist per-topic runtime overrides (`LimitOverride`) with
  optimistic concurrency (`expectedVersion`), cached locally per engine and propagated immediately
  across nodes through `onDataChange` and `wake`. The `rate-limit` `OperatorView` exposes
  configured limits, modes, active overrides, current shared usage, per-topic status summaries and
  the `clear-override` action in the endpoint and dashboard.
- `pgtasks-rollup`: daily outcome rollups and year-over-year comparisons (`OutcomeRollup`,
  `Counts`, `DailyCounts`, `PeriodComparison`), built on `CompletionHook`, `ExtensionData`,
  `HousekeepingJob.leader` and `OperatorView` with no schema migration of its own. Each node writes
  to its own per-day shard inside each batch's completion transaction (zero cross-node row lock
  contention, rolling back with failed completions, surviving retention purges and ephemeral
  topics), and the leader compaction job folds closed days into one canonical entry per day and
  topic. Engine-wide settings `rollup.zone` (UTC) and `rollup.compact-interval` (15 m); its
  `outcome-history` view shows today, last-30-days, and year-over-year totals in the endpoint and
  dashboard.
- Workflow lineage lookup: `TaskStore.flow(tx, rootId, limit)`, `TaskAdmin.flow(taskId, limit)`,
  and `GET /actuator/tasks/tasks/{id}/flow` return all queued, finished, and archived tasks in a
  flow across topics, backed by composite `(root_id, task_id)` / `(root_id, id)` partial indexes
  and displayed as a Flow table on the dashboard's task detail page.
- Filtered dead-letter browsing and richer operator dashboard controls: `GET /actuator/tasks/topics/{topic}/dead-letters`
  now accepts unified `TaskQuery` filters (`identifier`, `reference`, `header`, `createdFrom`,
  `createdUntil`, `error`, `failedFrom`, `failedUntil`), and the dashboard adds dead-letter
  filtering with "Revive matching…" / "Discard matching…", single-task Revive/Discard/Release
  buttons on the task detail view, and read-only mode honoring `canMutate`.
- Cluster-wide circuit breaker mode (`CircuitBreaker.SCOPE` / `breaker.scope=cluster`): shares open
  and close transitions across all nodes via `ExtensionData` and `onDataChange`, coordinates a
  single probe per interval via compare-and-set, and loads open breakers on node startup.
- Payload guardrails and compression: `PayloadCodec.gzip(delegate)` (transparent GZIP + Base64
  compression with seamless uncompressed rollout decoding) and `GlobalOptions.maxPayloadLength` /
  `TaskEngineBuilder.maxPayloadLength` / `pgtasks.max-payload-length`.
- Additional Micrometer observability and refreshed monitoring templates: `TaskObservations.WAIT`
  (`pgtasks.queue.wait` timer by topic and `attempt=first|retry`), `TaskMetrics.FAILING_JOBS`
  (`pgtasks.jobs.failing` gauge), new Prometheus alert rules (`PgtasksDeadLetterBurst`,
  `PgtasksClaimsHeld`, `PgtasksFailingJobs`), and new Grafana panels for held claims and queue wait
  latency.
- Enriched `BatchListener.Completed`, workflow lineage in `FanIn`, and admin outcome hooks & retention:
  - Added `headers()`, `reference()`, `parentId()`, `rootId()`, and `output()` (with corresponding
    `with*` builders) to `BatchListener.Completed`, populated directly from in-memory claim/resolution
    data in `BatchRun`.
  - Added `ExtensionContext.tasks(StoreTransaction, Long parentId, Long rootId)` so extensions
    pushing follow-up tasks inside `CompletionHook` preserve workflow lineage; upgraded `FanIn`
    with header-based barrier extraction (`FanIn.Builder#join(ruleName, childTopic, joinTopic, joinPayload)`
    reading `BARRIER_HEADER` stamped on every child by `FanIn.batch`) and automatic `rootId`
    propagation so `admin().flow(...)` spans across fan-in joins.
  - Added `TaskObserver.Result.DISCARDED` and `TaskObserver.Result.CANCELLED`, `TaskStore.discardTasks`
    / `cancelTasks`, and transactional `CompletionHook` + post-commit `BatchListener` invocation on
    `TaskAdmin.discard(...)` and `TaskAdmin.cancel(...)` (tracked by `OutcomeRollup` in
    `Counts.discarded()` and `Counts.cancelled()`).
  - Honored `pgtasks.topic.retention` (`Retention.none()`) directly in `PostgresTaskStore` and
    `InMemoryTaskStore` for `discard`, `cancel`, and `push` redundant/superseded rows so ephemeral
    topics skip history even on producer-only nodes.
- `ExtensionData` row locking and TTL (`V001` + SPI):
  - Added nullable `expires_at timestamptz` and partial index `extension_data_expires_idx` to
    `pgtasks.extension_data` in `V001__tasks_schema.sql`, converted `ExtensionEntry` to an
    extensible `final class` with `expiresAt()`, and added `extensionEntryForUpdate`, TTL
    `putExtensionEntry` overloads, and `purgeExpiredExtensionData` on `TaskStore` (swept
    automatically by the housekeeping leader).
  - Exposed `getForUpdate(...)` and TTL overloads for `put`, `putIf`, and `update` on
    `ExtensionData`, switched `ExtensionData.update` and `ClusterRateLimit`'s `SharedWindows` to
    pessimistic row locking (`SELECT ... FOR UPDATE`) to eliminate CAS retry storms on hot keys,
    added automatic TTL expiry to idle `ClusterRateLimit` window counters, and added optional
    `FanIn.Builder#barrierTtl(Duration)` with deterministic multi-barrier lock ordering.
- Schema-owned `pgtasks.task_archive`: moved `pgtasks.task_archive` and its indexes into
  `V001__tasks_schema.sql` and included it in `R__task_view.sql` (revision 2). `PostgresTaskStore.find`,
  `flow`, `finished`, `purgeAll`, and `deleteTopic` now always cover `pgtasks.task_archive` regardless
  of the local node's `PostgresHistory` configuration, so admin, dashboard, and producer-only nodes
  never miss archived rows or hit FK violations on `deleteTopic`.
- Parameterized `OperatorView` actions and live `ClusterRateLimit` override UI: added
  `OperatorView.Parameter`, `OperatorView.Action.withParameters(...)`, parameter validation and
  forwarding in `TaskEndpoint` / `TaskDashboardApi` / `TaskHttpHandler`, dynamic form dialogs in
  the dashboard, and a parameterized `set-override` action on `ClusterRateLimit`'s `rate-limit` view.
- `pgtasks-fanin`: event-driven fan-in barrier extension (`FanIn`, `BarrierStatus`) built on
  `PushHook`, `CompletionHook`, and `ExtensionData` that tracks child completions and pushes a join
  task atomically inside the final child's completion transaction, with a `fan-in` operator view
  (`trigger-now`, `discard`).
- `pgtasks-http`: standalone operator REST API and web dashboard (`TaskHttpServer`,
  `TaskHttpHandler`) built on `jdk.httpserver` for non-Spring applications, sharing the single set
  of dashboard static assets with `pgtasks-spring-boot-starter`.
- Spring AOT / GraalVM Native Image `RuntimeHintsRegistrar` (`TaskRuntimeHints`, registered via
  `@ImportRuntimeHints` on `TaskAutoConfiguration`).
- Expanded `SoakBenchmark` with a combined v0.3 feature soak scenario
  (`-Dbenchmark.soak.v03=<duration>`) exercising partitioned history, archive evacuation, ephemeral
  topics, coalesced/merged entity sync with `keepLastOutput(true)`, `OutcomeRollup`, and
  cluster-scoped `CircuitBreaker` under node kills and rolling deploys.

### Changed

- **Breaking (pre-1.0) — Shared transport-agnostic `OperatorApi` in `pgtasks-http`:** Extracted the
  shared operator REST core (`OperatorApi`, `OperatorCaller`, `OperatorAuthorizer`,
  `OperatorResponse`) and moved `TaskOperation`, `TaskOperationRequest`, `TaskAuditEvent`, and
  `TaskAuditListener` from `io.github.khopland.pgtasks.spring` into `io.github.khopland.pgtasks.http`.
  `TaskHttpHandler`, `TaskDashboardApi`, and `TaskEndpoint` now delegate to `OperatorApi` as thin
  transport adapters; standalone `TaskHttpServer` / `TaskHttpHandler` gain role-based authorization
  and audit hooks, and redundant multi-argument positional overloads on `TaskEndpoint.readPart` and
  `TaskEndpoint.act` were replaced with map-based programmatic overloads alongside the Actuator
  `@ReadOperation` / `@WriteOperation` entry points.
- **Breaking (pre-1.0) — Schema reset to `V001__tasks_schema.sql`:** Split `pgtasks.queue` and
  `pgtasks.task` cleanly into a hot, self-contained unfinished `queue` table (carrying `payload`,
  `payload_type`, `reference`, `parent_id`, `root_id`, `headers`, `error`, `created_at`, with no FK
  to `task` and a partial `queue_reference_idx`) and an append-only finished-history `task` table
  (`outcome NOT NULL`, `completed_at NOT NULL`, written once on completion/cancel/discard/supersede).
  `R__task_view.sql` is now a `UNION ALL` over `queue` and `task`, and `R__notify_ready.sql` also
  supports `WakeUp.BY_CALLER` on `UPDATE` (used by coalescing). Consolidated prior migrations into
  `V001__tasks_schema.sql` (`TaskSchema.VERSION = 1`).
- **Breaking (pre-1.0) — `TaskStore` SPI redesign:** Introduced extensible request/report value
  types (`PushRequest`, `CompleteRequest`, `WaitingUpdate`, `MaintenanceReport`), replaced
  per-identifier `lockWaiting`/`updateWaiting` calls with batched `Map<String, WaitingTask>` /
  `Set<Long>` operations (reducing N-identifier coalescing from `1 + 2N` to 2–3 DB round trips),
  moved history maintenance behind `TaskStore.maintainHistory(now, budget, stillLeading)`, added
  `Resolution.Finished.keepHistory()` / `.withoutHistory()`, switched `setRetention`/`retention`
  from `Period` to `Retention`, dropped redundant SPI overloads, and converted `QueueCounts`,
  `TaskStore.TopicInfo`, `TaskStore.WaitingTask`, and `TaskStore.Completion` from records to
  `public final class`.
- **Breaking (pre-1.0) — `Retention` replaces `Period`:** `TopicOptions.retain(Outcome, Retention)`
  and `GlobalOptions.HousekeepingOptions.retain(Outcome, Retention)` now take `Retention`. Made
  `TaskWriter.coalesce`, `TaskWriter.merge`, and `TopicOptions.keepLastOutput` abstract instead of
  throwing `UnsupportedOperationException` by default.
- **Breaking (pre-1.0):** Replaced extensible public `record` types with `public final class` value
  types (`Creation`, `Task`, `TaskView`, `TopicStatus`, `NodeView`, `TaskQuery`, `Retry`,
  `OperatorView.Action`, `TaskStore.NewTask`, `TaskStore.ClaimRequest`, `TaskStore.ClaimedTask`,
  `TaskStore.Resolution.Finished`, `TaskStore.Resolution.Waiting`,
  `TaskProperties`, `TaskDashboardProperties`, `TaskEndpointProperties`, `TaskAuditEvent`,
  `TaskOperationRequest`, `Counts`, `ClusterRateLimit.LimitOverride`, `Schedule`,
  `Recurring.Status`) so fields can be added in 1.x minor releases without breaking canonical
  constructors or accumulating telescoping overloads. All accessor names are unchanged; construct
  via static factories (`of`, `defaults`, `builder`).
- **Breaking (pre-1.0):** Unified `DeadLetterQuery` into `TaskQuery`: added `withError` and
  `failedBetween` to `TaskQuery`, updated `TaskAdmin` and `TaskStore` (`deadLetters`, `revive`,
  `discard`) to accept `TaskQuery`, and removed `DeadLetterQuery`. Dead-letter operations can now
  filter by identifier, reference, header, and creation time as well as error and failure time, and
  `TaskAdmin.tasks` / `TaskStore.tasks` can filter retrying tasks by error and failure time.
- Documented 1.0+ module compatibility tiers (`pgtasks-api` / core engine / starter vs.
  `engine.extension` vs. `pgtasks-spi`), made `Extension.name()`'s role as a permanent
  `pgtasks.extension_data` and lease namespace explicit in Javadoc and `docs/extensions.md`, and
  pinned explicit `name()` overrides on the shipped extensions.

### Removed

- **Breaking (pre-1.0):** Removed `LegacyImport` from `pgtasks-postgres`.
- **Breaking (pre-1.0):** Removed `Outcome.RECREATED`.
- **Breaking (pre-1.0):** Removed `DeadLetterQuery` (replaced by `TaskQuery`).
- **Breaking (pre-1.0):** Removed `ExtensionContext.store()`; extensions access storage through
  `data()`, `transact()`, `tasks(transaction)`, `channel()`, `admin()`, or a `StoreCapability`
  (whose `StoreCapability.create(type, store)` still receives `TaskStore`).

## [0.2.0] - 2026-12-04

### Added

- Operator authorization and audit hooks in `pgtasks-spring-boot-starter`: `management.endpoint.tasks.write-roles`
  restricts mutating operator actions (`revive`, `discard`, `release`, `run-now`, `cancel`, `pause`,
  `resume`, `purge`, `delete` and extension actions) separately from read-only inspection, and a
  custom `TaskOperationAuthorizer` bean (`TaskOperation`, `TaskOperationRequest`) can control any
  operation (including per-topic reads, writes and value visibility). Every mutating action (allowed
  or denied) and every denied read logs a structured `INFO` line without payloads or sensitive
  headers and notifies registered `TaskAuditListener` beans with a `TaskAuditEvent`, uniformly
  across both `/actuator/tasks` and `/pgtasks/api`.
- In-place coalescing and transactional payload merge: `TaskWriter.coalesce(...)` replaces the
  latest waiting (`ready`, `scheduled`, or `retrying`) task for an identifier in place (reporting
  `Pushed.Status.COALESCED` with that task's id) without creating `redundant` history rows, or
  queues a new task if none is waiting (leaving `active`, `suspended`, and `dead_letter` tasks
  untouched). `TaskWriter.merge(..., BinaryOperator)` locks the identifier inside the transaction,
  decodes the latest waiting payload, applies the merger, and updates the waiting task in place
  (rolling back cleanly if the merger throws). Updating a `scheduled` or `retrying` task to `ready`
  resets error backoff (`failures` and `first_failed_at`) while keeping its `attempt` monotonic for
  fencing, and wakes workers.
- Opt-in `previousOutput` carry-over: `TopicOptions.keepLastOutput(true)` (override
  `pgtasks.topics.<name>.keep-last-output`) records each identifier's latest non-null
  `Decision.success(output)` in `pgtasks.identifier_state` in the completion transaction and
  delivers it on the next claimed task via `Task.findPreviousOutput()` / `Work.findPreviousOutput()`,
  even after finished task history is purged. Topics with `keepLastOutput` disabled (the default)
  do no extra work or joins.
- Cancelling tasks: `admin().cancel(...)` by id or `TaskQuery`, the endpoint's `cancel` action and
  the dashboard take unfinished tasks out of the queue, so they never run. Ready, delayed,
  retrying, suspended and dead-lettered tasks finish with the new outcome `cancelled`
  (`Outcome.CANCELLED`), kept 30 days by default (`retain.cancelled`); an active task is left to
  finish. Tasks a cancelled one held back under an ordering run next.
- Running tasks now: `admin().runNow(...)` by id or `TaskQuery`, the endpoint's `run-now` action
  and the dashboard's Run now button make delayed and retrying tasks ready at once, as if their
  time had come. They keep their attempts and failures, so a further failure backs off from where
  it was.
- Pausing a topic: `admin().pause(topic)` and `resume(topic)`, the endpoint's `pause` and `resume`
  actions, and Pause and Resume on the dashboard's topic page. A paused topic takes pushes and no
  node claims from it, across restarts, until it is resumed; then every node claims at once.
  `TopicStatus.pausedAt` and the endpoint show it.
- Recurring tasks: `pgtasks-recurring` pushes tasks on cron schedules (`Recurring`, `Schedule`,
  `Cron`), keeping the schedules in its extension data, so it works on every store with no table or
  module of its own. Every node fires the schedules it declares, each run once across the cluster:
  the move to the next run is a write at the version it was read at, and the run's push commits
  with it. Missed runs are made up once, a run whose push fails is retried a minute later, and runs
  that wait supersede each other unless the schedule appends. How often a node looks for due runs
  is the engine-wide setting `recurring.interval` (1 s; `pgtasks.extensions.recurring.interval`).
  Its `schedules` view shows every stored schedule in the endpoint and dashboard, with Run now,
  which pushes the run at once. On the in-memory store, `TaskTester.advance` fires the runs that
  came due.
- `pgtasks-circuit-breaker`: a per-node circuit breaker, as an extension. A topic whose recent tasks
  mostly fail (80 % of the last 50, from at least 5 tasks) stops claiming on that node and sends
  one probe task every 30 s, whose failure doesn't use up an attempt; the probe's success closes
  it. Failures that are the task's own fault (`deadLetterAt`, an undecodable payload, no attempts
  left) don't count. Settings `breaker.enabled`, `breaker.opens-at`, `breaker.window`,
  `breaker.min-tasks` and `breaker.probe-every`. The endpoint and dashboard show the open breakers
  (view `breaker`) and close one on an operator's word.

- Extension data: `context.data()` keeps an extension's values in the engine's store, by key, the
  same on every store and shared by every node, with writes that roll back with their
  transaction, compare-and-set (`putIf`, `update`) and listing by prefix. An extension that keeps
  its state there needs no table, migration or code per store of its own. `context.onDataChange`
  reloads on every node when an entry changes.
- Push and completion hooks run inside the engine's transactions: a `PushHook` is asked before every
  push's tasks are written and can refuse the push or write with it (a quota, validation); a
  `CompletionHook` is told of every batch completion before it commits and writes with it (an
  audit row, a workflow's next step). Each gets a context object, which can grow without
  breaking the hook.
- Extensions can show operators what they know and let them act on it: an `OperatorView` (a
  table with actions on its rows, and a status and actions per topic) shows in the endpoint
  (`GET /actuator/tasks/extensions/{view}`, `POST .../{view}/{action}`, and on each topic) and the
  dashboard, without the starter knowing the extension.
- Engine-wide extension settings: `Extension.engineSettings()`, set with `TaskEngineBuilder.set(key, value)`,
  overridden as `extensions.<name>` (Spring: `pgtasks.extensions.<name>`), read with
  `context.setting(key)` and listed by `engine.engineSettings()`.
- More for extensions to work with: `context.transact(...)`, `tasks(transaction)` to push in the
  extension's own transaction, `admin()`, `topics()`, `wake(topic)`, probe permits
  (`Permit.probe`, whose counted failures don't use up an attempt), `Extension.of(name, install)`
  and `engine.extension(Type.class)`.
- `context.job(...)` returns the `Job`: `runsHere()` says whether this node runs it now, and
  `runSoon()` runs it now besides its schedule, on the node that holds a leader job's lease even
  when asked on another, told through the store's notifications. `context.channel(...)` returns
  the `Channel`, to `send` messages on.
- A claim gate's wait can say why, `Permit.waitFor(delay, "paused")`: the health, the endpoint and
  the dashboard show the reason with the held topic.
- `OperatorView.topics(names)`: what a view says about many topics, asked once per request, so a
  view that reads its state from the store reads it in one go.
- A batch listener's `Completed` says whose fault a failure was (`Failure.FAILED` or `TASK_FAULT`),
  and carries the error and the batch's duration; a gate's `claimed` names the tasks it let through.
- Seeing what extensions do: `EngineHealth.held()` (and the health indicator, the endpoint, the
  dashboard and the `pgtasks.claims.held` metric) shows topics an extension's claim gate holds
  back: at once for a wait with a reason, and once the topic has gone a poll interval without a
  claim for one without, so a rate limit spacing claims out doesn't show. `EngineHealth.jobs()`
  shows when each job last ran and failed. Observers are told of every wait with
  `TaskObserver.held`.
- `SettingKey.checking(...)`: a check every value of a setting passes, whether it comes from
  the default, code or an override; checks add up. The rate limits use it.
- `SettingKey.duration(name, default)`: a duration setting whose overrides take the engine's own
  syntax (`30s`, `5m`, `7d`, or ISO-8601). The shipped extensions use it, so
  `topics.x.cluster.window: 1m` works, which took ISO-8601 only, and `breaker.probe-every` and
  `recurring.interval` take days.
- For extension stores: `StoreTransaction.onRollback(undo)`, `TaskStore.shared(type, create)` for
  state kept in memory per store, and `ExtensionSchemaReleases` for an extension's schema upgrade
  test. The release snapshots every `*SchemaSnapshot` test class.
- `TaskTester.advance` runs the extensions' every-node jobs too, and `drain` moves the clock past
  a claim gate's wait.
- `@EveryStore` in `pgtasks-junit` runs a test once on the in-memory store and once on an
  embedded Postgres (with `pgtasks-postgres` and `pgtasks-test` on the test class path), giving it
  the run's `TaskStore`: an extension tested on every store it meets. `pgtasks-test` is in the BOM.
- `examples/tenant-quota`: an extension written outside pgtasks (a per-tenant daily quota, with a
  push hook, extension data, a setting, a job and an operator view), tested with `@EveryStore`.
- `LegacyImport` incremental migration support: `LegacyImport.preview(...)` dry-run returning
  per-topic unfinished/finished counts and skipped topics without writing, `Options.withTopics(...)`
  to migrate topic by topic, `Options.withLegacyZone(...)` to interpret naive 1.x timestamps in a
  configured time zone (while preserving existing `timestamptz` columns), and
  `Options.withHistoryBatchSize(...)` (50,000 by default) to copy finished history in
  `sequence`-ordered transactions.
- SPI and integration cookbook (`docs/integrations.md`) covering batch HTTP prefetchers, atomic
  feed ingestion, MDC/header propagation, incremental 1.x migration, and thin organization starters.
- The extension API (`io.github.khopland.pgtasks.engine.extension`) is marked incubating until 1.0.

### Changed

- Schema version 2 (`V002__cancelled_outcome.sql`) adds the `cancelled` outcome. The store applies
  it on start; with schema mode `validate`, apply it with your migration tool first. Nodes of 0.1.0
  keep running against it during a rolling deploy.
- Schema version 3 (`V003__extension_data.sql`) adds the `extension_data` table, for the values
  extensions keep, version 4 (`V004__topic_pause.sql`) adds the `topic.paused_at` column, and
  version 5 (`V005__identifier_state.sql`) adds `identifier_state` for `keepLastOutput`. Applied
  like version 2 (`compatible_from = 1`). Earlier nodes ignore all three, so pause topics and enable
  `keepLastOutput` once every node runs this version.
- `ClusterRateLimit` keeps its counters in its extension data, one entry per topic, on every
  store, and nodes take turns on a topic's counter with writes at the version they read. The
  `pgtasks-rate-limit-postgres` module is gone, with its `SlidingWindowStore` capability and
  `rate_limit_window` table; drop that table and `rate_limit_schema_history` once every node runs
  this version. `SlidingWindowStore` and `SlidingCounter` aren't public any more, and the
  constructor that took a store is gone: engines on one store share the counters.
- The store's own transactions that write extension data are bound like its other locking
  transactions: a node that goes silent in one is cut off after `STUCK_TRANSACTION_TIMEOUT`.
- `ClusterRateLimit` logs through SLF4J like the rest of pgtasks, so its warning about a counter
  that failed reaches the application's logging without a bridge for `java.util.logging`.
- An extension's `onStart` actions run before its engine's channel reloads, jobs and topics do, so
  nothing is claimed before it is ready, and one that fails the start leaves no node behind. A
  message on a channel that arrives meanwhile waits for them. They take a `Callback`, which may
  throw checked exceptions.
- An extension's `onStop` actions run last, once the topics, reloads and jobs have stopped, in the
  reverse order the extensions were installed, and only for extensions whose start actions all ran.
- A leader job of an extension runs under a lease of its own, named after its extension and
  itself (`<extension>/<job>`), among the nodes that have it, instead of only on the node running
  the engine's housekeeping, which might not have the extension. `context.leading()` is gone; ask
  the job's `runsHere()`.
- `context.capability(type)` makes each capability once per store, so engines on one store share
  it; it made a new one on every call.
- A value set in code for an extension's setting goes through the key's check, like an
  override: `options.set(RateLimit.PER_SECOND, Double.NaN)` fails the build instead of making
  the topic poll without pause.
- `ClaimGate.permit(topic, wanted)` is the method to implement, and `claimed` gets the claimed
  task ids instead of a count. `BatchListener.Completed` has more fields; its four-field
  constructor stays, for tests, with `withFailure` and `withDuration`.
- `ClaimGate.Permit`, `BatchListener.Completed`, `SettingKey` and `EngineHealth` are final classes
  instead of records, so they can grow without breaking again: the same accessors, and the
  factories and public constructors they had. Two `SettingKey`s are equal when their name, type
  and default are, and the declared key's check applies to a value set with another.
- The interfaces only the engine implements (`ExtensionContext`, its `Job` and `Channel`) get new
  methods in minor releases; the API check allows that for them.
- Hooks are taken only while an extension installs, and two extensions with the same `name()`
  can't be installed in one engine.
- Channel reloads are told the messages' payloads: `channel(name, payloads -> ...)`.
- `PayloadCodec.binary` takes a decoder that may throw, so a Protobuf codec is
  `binary(Invoice::toByteArray, Invoice::parseFrom)`, as the README always said, though
  `parseFrom` throws a checked exception. A parser that throws makes the task a dead letter.
- For stores, `TaskStore.notify` is `send`, which no longer reads as an overload of
  `Object.notify()`, and `release` is `completeMatching`, which says what it does and does not
  clash with `TaskAdmin.release`. `TaskStore.Outcome` is gone: `Resolution.Finished` takes the API's
  `Outcome`, `SUCCEEDED` or `FILTERED`.
- `TaskStore` has new methods: `cancel`, `runNow`, `pauseTopic` and `resumeTopic` (a `claim` on a
  paused topic gets nothing, and `TopicInfo` has `pausedAt`), and `extensionEntry`,
  `extensionEntries`, `putExtensionEntry` and `deleteExtensionEntry` for extension data. A store of
  your own must implement them, and pass the `OperatorTck`, `TopicTck` and `ExtensionDataTck` cases
  for them.
- `TaskStore` has a new method, `shared`, and `StoreTransaction` a new default one, `onRollback`.

### Removed

- `GlobalOptions.node`: the builder's `node(...)` (in Spring, `pgtasks.node`) names the node. A
  `TaskGlobals` that set it won over the builder, the other way round from the heartbeat's
  settings.
- `TaskStorageException(String, SQLException)`, which the `(String, Throwable)` constructor covers,
  and `Decisions.Builder.decided()` and `TaskQuery.filtered()`, which nothing used.
- `TaskStore.Outcome`, `TaskStore.notify` and `TaskStore.release`: use the public `Outcome`,
  `send` and `completeMatching` instead.

### Fixed

- A retry policy with a backoff or time budget longer than 292 years failed the build, and with
  `forever()` every counted failure: its backoffs overflowed. They go up to a thousand years, as
  the policy allows.
- `TaskEngineBuilder.schemaMode` and `schema` with an explicit `store(...)` fail the build. The
  explicit store ignored them without a word; give it its own, as `PostgresTaskStore`'s
  constructor takes them.
- One `Recurring` or `CircuitBreaker` instance installed in engine after engine, as in tests, kept
  every engine it had ever been in: `Recurring.status()` and `runNow` asked the first, even once it
  had stopped. They follow the engines that run.
- An extension's leader job runs as soon as its node takes the job's lease, at start or when it
  takes over from a node that stopped. Its first run could come a whole interval after its node
  started, so a job with a long interval, such as a daily one, might never run on nodes that
  restart more often than that.

## [0.1.0] - 2026-11-27

The first release: a rewrite of [Skatteetaten's task library](https://github.com/Skatteetaten/skatteprosessen-task)
(1.x) for Java 25 and PostgreSQL 17 to 19.

### Added

- Pushing tasks in the application's own transaction: `tasks.push(...)` joins the current
  transaction, `tasks.on(connection)` an explicit JDBC one, and `tasks.independently()` commits
  on its own. Workers are woken after the commit through `LISTEN`/`NOTIFY`.
- Typed topics (`TopicRef`), per-task and batch handlers, and decisions: success, filtered,
  suspended, later and failed. Downstream pushes from a handler commit with its completion.
- Claiming batches with `SKIP LOCKED` across any number of nodes, with fenced completions, so a
  node that lost its claim can't complete the task.
- Orderings (`FIFO` and three `SINGULAR_BY_IDENTIFIER` variants) and insertions (`APPEND`,
  `SUPERSEDE`, `REPLACE`). A `SUPERSEDE` or `REPLACE` push of more than 256 distinct
  identifiers takes one lock for the topic rather than one per identifier.
- Retries with backoff (10 s doubling to 30 minutes, for 7 days by default), dead letters, and
  operator actions to revive or discard them. A dead letter is in the queue state `dead_letter`
  (`QueueState.DEAD_LETTER`, `QueueCounts.deadLetters()`, the `deadLetters` count in the endpoint
  and `state="dead_letter"` in metrics); `failed` is only ever an outcome, of a finished task.
- Releasing suspended tasks: `admin().release(...)` by id or `TaskQuery`, the endpoint's
  `release` action and the dashboard make them ready again, keeping their attempts.
- Housekeeping on one leader at a time: requeueing the tasks of dead nodes, queue snapshots and
  retention per outcome. A retention the store can't read is skipped with a warning and the
  other topics are still purged.
- Limits checked up front: identifiers, references and dedup keys take at most 2,048 bytes in
  UTF-8 (`Creation.MAX_KEY_BYTES`) and a longer one is refused when it's pushed; retention is
  between zero and 1,000 years. The engine stores the first 65,536 characters of an output or
  filter reason and 8,000 of a failure message, with a note of how many more there were.
- Failures stay with the tasks that caused them. A completion the database refuses fails only
  the tasks whose downstream work can't be written; statement and lock timeouts, insufficient
  resources and read-only errors get three retries. A batch past its `batchDeadline` keeps the
  decisions made before it, fails the tasks still being decided, and hands back the tasks whose
  decider never started without counting an attempt.
- Silent nodes don't hold locks: claims, lease renewals and non-`APPEND` pushes set
  `idle_in_transaction_session_timeout` to 1 minute, and the store's own transactions a
  5-minute network timeout. Each node registers its own `node-expiry`, and the housekeeping
  leader requeues a dead node's tasks by it.
- `pgtasks.shutdown-timeout` defaults to 20 s, so a stop fits in Kubernetes' default grace
  period. Keep it about 10 s below the platform's.
- `pgtasks-postgres`: the schema as plain SQL with a built-in runner (or Flyway and Liquibase),
  a configurable schema name, a validate-only mode, and `LegacyImport` to move queued 1.x tasks.
- `pgtasks-memory`: an in-memory store that passes the same TCK as Postgres. Given a
  `DataSource`, it runs batch resources' JDBC effects on it, so handlers that write SQL in
  `beforeCommit` can be tested with the tasks in memory (`TaskEngineExtension.withDataSource`,
  and the starter's application `DataSource` under `pgtasks.store=memory`).
- `pgtasks-spring-boot-starter`: one engine from every `TaskConfigurer` bean, `pgtasks.*`
  overrides that fail startup on unknown topics or settings, Spring transactions, an Actuator
  endpoint, a health indicator and an optional web dashboard.
- `pgtasks-micrometer`: metrics, and tracing that follows a task from the push through every
  topic downstream.
- `pgtasks-jackson`: JSON payloads with Jackson 3.
- `pgtasks-junit` and `TaskTester`: an engine per test on the in-memory store with a manual clock.
- `pgtasks-test`: the store TCK, and a real Postgres per test run without Docker.
- Extensions: housekeeping jobs, notification channels, typed topic settings, claim gates, batch
  listeners, handler decorators, observers and store capabilities.
- Java modules: the core jars have a `module-info`, so only the public API, SPI and extension
  packages are exported. They also run on the classpath, as the Spring starter and
  `pgtasks-test` do.
- `pgtasks-rate-limit`: `RateLimit`, a token bucket per topic on each node, and
  `ClusterRateLimit`, a sliding window shared by every node. `pgtasks-rate-limit-postgres` keeps
  that window in its own table, applied with the store's schema mode through `ExtensionSchema`,
  which lets any extension ship its own SQL files.
- `pgtasks-bom` to import every module at one version.

[Unreleased]: https://github.com/khopland/pgtasks/compare/v0.4.0...HEAD
[0.4.0]: https://github.com/khopland/pgtasks/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/khopland/pgtasks/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/khopland/pgtasks/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/khopland/pgtasks/releases/tag/v0.1.0
