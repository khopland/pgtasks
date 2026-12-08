# Writing an extension

The engine's core is small: topics, pushing in the caller's transaction, claiming, retries, dead
letters and housekeeping. Features beyond that, such as a rate limit, a quota, a circuit breaker
or recurring tasks, belong in extensions; [some ship](#shipped-extensions). An extension uses the same hooks the engine's own
housekeeping uses, so it needs no change to the engine. Everything an extension implements or
receives is in the package `io.github.khopland.pgtasks.engine.extension`.

```java
public final class NightlyReport implements Extension {

    @Override
    public void install(ExtensionContext context) {
        context.job(HousekeepingJob.leader("nightly report", Duration.ofMinutes(1), () -> {
            // runs on one node at a time, among the nodes that have this extension
        }));
    }
}
```

> **Incubating until 1.0.** The extension API changes in minor releases while extensions show what
> they need; each release's changelog says what changed. The interfaces the engine implements
> (`ExtensionContext`, `Job`, `Channel`, `ExtensionData`, and the hooks' context objects) get new
> methods in any release, so call them and don't implement them.

Register it with `TaskEngine.builder().extension(new NightlyReport())`. With Spring, make it a
bean: the starter installs every `Extension` bean, in `@Order`. A one-hook extension can be a
lambda with a name: `Extension.of("audit", context -> context.batchListener(audit::record))`.

## Lifecycle

- **Stable `name()` as storage namespace.** `Extension.name()` defaults to the class's simple name,
  and is used as the permanent primary-key namespace in `pgtasks.extension_data` and as the prefix
  for leader job leases (`<name>/<job>`). Any extension that persists data or runs leader jobs
  should override `name()` with an explicit, stable identifier so renaming the class cannot orphan
  persisted state or collide with another extension.
- **Installed once per engine**, when the engine is built: `install` gets a context of that
  engine's own. One instance may be installed in several engines (one per test, or the nodes of a
  `TaskTester` on one store), so keep what belongs to one engine in what `install` creates, not in
  the instance's fields. Two extensions with the same `name()` can't be installed in one engine:
  a feature installed twice usually counts twice. `TaskEngine.extensions()` lists the installed
  ones, and `TaskEngine.extension(Recurring.class)` finds one.
- **Hooks are registered in `install`.** A hook registered after it returns throws. The rest of
  the context (`data`, `capability`, `transact`, `wake`, the settings) works for as long as the engine lives.
- **`onStart` runs before the channel reloads, jobs and topics**, each time the engine starts,
  restarts included. Ready what the gates and jobs use there (apply a schema, load state); one that
  throws, checked exceptions included, fails the start before anything is claimed. The engine
  already listens for notifications by then, so a message that arrives meanwhile isn't lost: the
  extension's reloads get it once its start actions have returned, never alongside them.
- **`onStop` runs last**, once the topics have finished their batches and the reloads and jobs have
  ended, so no gate, listener, reload or job of the extension runs after it. Extensions stop in the
  reverse order they were installed, each one's actions the last registered first, and only those
  whose start actions all ran: after a failed start, the extensions started before the one that
  failed are stopped, and that one isn't.

## The hooks

| Hook | What it does |
|---|---|
| `claimGate(ClaimGate)` | Asked before every claim on this node: claim at most `n` tasks (`Permit.atMost`), a probe of `n` (`Permit.probe`), or none for a while (`Permit.waitFor`). The strictest gate wins. `claimed(topic, taskIds)` tells it which tasks the claim got. Return `Permit.ANY` when nothing limits the claim. |
| `pushHook(PushHook)` | Asked in every push's transaction, before its tasks are written: refuses the push by throwing, or writes what must commit with it. |
| `completionHook(CompletionHook)` | Told of every batch completion in its transaction, before it commits: writes what must commit with it, such as an audit row or a workflow's next step. |
| `batchListener(BatchListener)` | Told what became of each task of a batch once its completion committed: its result, whether it failed and whose fault that was, the error, and how long the batch took. |
| `handlerDecorator(HandlerDecorator)` | Wraps the handler of every topic this node runs; the first registered is outermost. |
| `observer(TaskObserver)` | Sees this node's pushes and batches, for tracing, metrics, or headers that follow the work, next to the observers given to the builder. For a header name both give, the builder's value is stored. One that throws is logged and ignored. |
| `job(HousekeepingJob)` | Runs work on a fixed delay, on every node (`everyNode`) or on one node at a time (`leader`). Returns the `Job`, to ask `runsHere()` or to `runSoon()`. |
| `channel(name, reload)` | Reloads something that may have changed on another node, told what the messages said. Returns the `Channel`, to `send` messages on. |
| `onDataChange(reload)` | Reloads when the extension's data changes on any node, told the keys written. |
| `operatorView(OperatorView)` | Shows operators what the extension knows, and lets them act on it, in the starter's endpoint and dashboard. |
| `onStart` / `onStop` | Runs each time the engine starts (before its reloads, jobs and topics) and stops (after them). |

An extension can also bring topics it handles itself by overriding `Extension.topics(tasks, context)`,
such as a feed's poll topic. They are registered like a configurer's, as a module named after the
extension, so their settings take defaults and overrides like any topic's. It runs while the engine
is built, before `install`: the handlers get the engine's context from `context.get()` once they
run, not while `topics` does.

And what it can use:

- `capability(Type.class)`: the extension's own view of the store (below), when `data()` isn't enough.
- `transact(what, transaction -> ...)`: work in a transaction of its own, committed if it returns
  and rolled back if it throws, with failures unchecked.
- `tasks()`, and `tasks(transaction)` to push in the extension's own transaction, so a schedule
  that fires and the task it pushes commit together.
- `admin()`: the operator's side, such as every topic in the store; `topics()`: those this node registers.
- `clock()`: the store's clock, the database's on Postgres.
- `topicSetting(topic, key)` and `setting(key)`: the extension's per-topic and engine-wide settings.
- `data()`: the extension's own values in the store, by key (below).
- `codec(type)`: the engine's codec for values of a type it stores outside a topic's payload, such
  as a workflow's step results.
- `wake(topic)`: asks a topic's gates again now, for a gate whose answer changed.

The engine implements `ExtensionContext`, `Job` and `Channel`, and extensions only call them:
minor releases add methods to them, so don't implement them.

## Claim gates

A gate is asked on the topic's poll thread before every claim, so it must be quick. A gate that
holds a topic back says how long; the topic asks again then, once a poll interval at the latest,
or at once when it is woken. A wait can say why: `Permit.waitFor(delay, "breaker open")`. That makes it
a hold rather than a throttle: the engine's health (`EngineHealth.held()`), the endpoint, the
dashboard and the `pgtasks.claims.held` metric show the topic at once, under the name of the
extension that registered the gate and with the reason. A wait without a reason, as a rate limit
spaces claims out, shows there only once the topic has gone a poll interval without a claim, so
a busy rate-limited topic doesn't flicker in and out. Observers are told of every wait
(`TaskObserver.held`), however short. A topic held back counts as having found nothing, so
`TaskTester.awaitIdle` sees it as idle, and `TaskTester.drain` moves the clock past the wait.

A gate that throws is skipped and the claim goes ahead, so a gate that must hold claims back when
its storage fails catches the error and returns a wait itself.

A **probe** (`Permit.probe(1)`) is a claim to find out whether the topic works again, as a circuit
breaker sends while it is open: a counted failure of a probed task doesn't use up an attempt.
`claimed` names the tasks the probe got, so the gate can tell the probe's result from those of
batches that were already running when it opened.

The engine tells each gate how many tasks the claim wants (`permit(topic, wanted)`), so a gate
that reserves a shared allowance takes no more than the batch size, and every granted permit is
settled once with `claimed`, with no ids when another gate held the claim back or the claim failed.

## Batch listeners

A listener gets each task of a batch after its completion committed (or its failure was
recorded): `Completed(taskId, identifier, attempt, result, failure, error, duration)`. `failure`
says whether it failed and whose fault that was: `FAILED` for a failure that says something about
what the handler talks to, `TASK_FAULT` for the task's own (a failure the retry policy
dead-letters at once, an undecodable payload, a task out of attempts). A breaker counts the first
and leaves the second out. Tasks handed back without running, as on a stop, aren't reported.

An extension that marks tasks with headers names them `pgtasks-<extension>-…`, as feeds
(`pgtasks-feed-replay`), workflows (`pgtasks-flow-start`) and fan-in (`pgtasks-fanin-barrier`) do.
Names starting with `pgtasks-` are reserved for pgtasks and its extensions, so application headers don't clash with
them.

## Push and completion hooks

The other hooks run before a claim or after a commit. These two run inside the engine's own
transactions, for what must commit or roll back with the engine's writes.

A `PushHook` is asked in every push's transaction before its tasks are written: a producer's push,
a handler's downstream work, and an extension's own. `push.tasks()` are the tasks as given, and
`push.transaction()` the transaction to write in. Throwing refuses the push: nothing is written,
and the caller gets the exception. On the in-memory store, which can't join the application's
transaction, a push made in one is held back until it commits (`PENDING`) and written then, hooks
and all: a refusal can't fail the push any more, and is logged and thrown after the commit. A
per-tenant quota counts in the extension's data and refuses what goes over:

```java
context.pushHook(push -> {
    for (Creation<?> task : push.tasks()) {
        String tenant = task.headers().getOrDefault("tenant", "none");
        ExtensionEntry count = context.data().update(push.transaction(), "today/" + tenant,
            now -> String.valueOf(now == null ? 1 : Long.parseLong(now) + 1)).orElseThrow();
        if (Long.parseLong(count.value()) > limit) {
            throw new QuotaExceededException(tenant);
        }
    }
});
```

A `CompletionHook` is told of every batch completion in the transaction that records it, after its
results and downstream pushes are written and before it commits: `batch.tasks()` are the results,
as a batch listener gets them afterwards. Write an audit row there, or push a workflow's next step
with `context.tasks(batch.transaction())`, and it commits with the completion or not at all. One
that throws fails the completion, and the batch's tasks are retried, so keep it to what must be
in the same transaction and do the rest in a batch listener.

## Jobs

`HousekeepingJob.everyNode(name, interval, action)` runs on every node that has it, at start and
then after each interval; `HousekeepingJob.leader(...)` on one node at a time, the one holding the
job's own lease, as soon as that node takes the lease and then after each interval. That lease is
named after the extension and the job, `<extension>/<job>` such as `Audit/cleanup`, and only nodes
with the job ask for it: a leader job runs even when another application, without the extension,
shares the schema and runs the engine's housekeeping, and two extensions' jobs of one name don't
share a lease. Leases show with each node in the endpoint and the dashboard. Leader jobs must be
safe to run twice at once for up to a heartbeat, while a hung leader finds out it lost the lease.

`context.job(...)` returns the `Job`. `runsHere()` says whether this node runs it now (always for
an every-node job while the engine runs, for a leader job while this node holds the lease); a
leader job that loops over batches stops when it turns false, so keep the `Job` in a field.
`runSoon()` runs it once more now, besides its schedule, such as for an operator's "Run now": here
if it runs here, and for a leader job whose lease another node holds, on that node, told through
the store's notifications. With no node holding the lease, or a lost notification, it runs at its
next interval.

```java
private ExtensionContext.Job sweep;

public void install(ExtensionContext context) {
    sweep = context.job(HousekeepingJob.leader("sweep", Duration.ofMinutes(5), this::sweepAll));
}

private void sweepAll() {
    while (sweep.runsHere() && sweepBatch() > 0) {
    }
}
```

Job names are unique per engine and can't be the engine's own (`promotion`, `retention` and the
rest). Each extension job has a thread of its own. One that throws is logged and runs again after
its interval, and `EngineHealth.jobs()` shows when each job last ran and last failed, with what.
`TaskTester.advance` runs the leader jobs on the nodes that hold their leases and every node's
extension jobs, at the new time.

## Channels

`channel(name, payloads -> ...)` reloads something when it may have changed on another node, and
returns the `Channel`. Send a message with `channel.send(transaction, payload)` in the transaction
that made the change, so it arrives once that commits, on every node of every application on the
schema. The reload runs on a thread of its own, told the payloads of the messages since its last
run; an empty set means anything may have changed, and comes after a lost notification
connection, on every heartbeat (in case a message got lost), and when more messages came in than
are worth listing. Requests that arrive while a reload waits are served by that one run, and none
runs before the extensions' start actions have. `channel(name, () -> ...)` is the same without the
payloads. `ready`, `topic`, `job`, `data` and `result` are the engine's channels.

`Awaiters<K, V>` lets callers wait for something to finish on any node, as `Tasks.result` waits
for a task and `RunHandle.await` for a workflow run. Give it a finder that returns the keys that
have finished. `await(key)` returns a future, which is checked once straight away. A channel's
reload calls `look(keys)` for the keys its messages name, and `lookAll()` when the payload set is
empty, so a lost message only delays a wait until the next heartbeat.

## Settings

An extension declares settings with `SettingKey`: a dotted lowercase name, a type, a default, a
parser for overrides, and optionally checks that apply to every value, the default, values set
in code and overrides alike. The checks of the key the extension declares apply, whichever key a
value is set with: keys with the same name, type and default are one setting.

```java
static final SettingKey<Double> RATE = SettingKey.of("rate.per-second", Double.class, 0.0, Double::valueOf)
    .checking(rate -> {
        if (!Double.isFinite(rate) || rate < 0) {
            throw new IllegalArgumentException("must be finite and not negative, not " + rate);
        }
    });
```

A duration takes `SettingKey.duration(name, default)`, whose overrides are written as the engine's
own: `250ms`, `30s`, `5m`, `2h`, `7d`, or ISO-8601 such as `PT1M30S`.

**Per-topic** settings come from `settings()`. Topics set them like any option,
`options.set(RATE, 20.0)`, in defaults too; overrides and Spring YAML use the name:
`pgtasks.topics.assessment.rate.per-second: 50`. The value layers like the engine's own settings,
and `engine.effectiveSettings()` and the endpoint show it with its source.

**Engine-wide** settings, such as how often an extension looks for work, come from
`engineSettings()`. Code sets them on the builder, `TaskEngine.builder().set(INTERVAL, Duration.ofSeconds(5))`;
overrides use `extensions.<name>`, in Spring `pgtasks.extensions.recurring.interval: 5s`. The
extension reads them with `context.setting(INTERVAL)`, and `engine.engineSettings()` shows each
with its source. A setting or override no installed extension declares fails the build.

## Operator views

An `OperatorView` shows operators what the extension knows and lets them act on it, without the
starter knowing the extension. It has three parts, each optional:

- **a table**: `columns()` and `rows()`, each row with a key and the actions it offers, such as
  recurring tasks with "Run now";
- **a row in full**: `hasDetail()` and `detail(key)` open one row on a page of its own, with more
  fields than the table has room for and tables of its own, such as a workflow run with its journal.
  `detail` may take keys the table doesn't list, such as an older run's;
- **what it says about a topic**: `topic(name)` returns a short status and the actions it offers on
  that topic, such as "breaker open" with "Close". The endpoint asks `topics(names)` once per
  request for every topic it shows; it calls `topic` for each by default, so a view that reads its
  state from the store overrides it to read them all in one go.

```java
context.operatorView(new OperatorView() {
    public String name() { return "breaker"; }
    public String title() { return "Open circuit breakers"; }
    public List<Column> columns() {
        return List.of(Column.of("topic", "Topic", Column.Kind.TOPIC), Column.of("since", "Open since", Column.Kind.TIME));
    }
    public List<Row> rows() {
        return open().stream().map(b -> Row.of(b.topic(), Map.of("topic", b.topic(), "since", b.openedAt()), "close")).toList();
    }
    public TopicState topic(String topic) {
        return isOpen(topic) ? TopicState.of("breaker open", "close") : null;
    }
    public List<Action> actions() {
        return List.of(Action.of("close", "Close", "Claims start again before the next probe.", this::close));
    }
});
```

A column's kind says how the dashboard draws it: `TEXT`, `CODE`, `TIME`, `TOPIC` (a link to the
topic), `FLAG`, `STATUS` (a badge, toned by the state it names), `TASK` (a link to the task by id)
or `SERIES` (a list of numbers over time, oldest first, as a small bar chart). A column that shows
task data, a payload, an output or an error message, is marked `.payload()`: the endpoint sends it
as `******` unless the caller may read values (`management.endpoint.tasks.show-values`), like the
task data of the endpoint's own responses.

The overview, `GET /actuator/tasks`, lists the views without their rows and adds what each view
says to every topic, with the label of each action it offers there. `GET
/actuator/tasks/extensions/{name}` serves a view with its rows, `GET
/actuator/tasks/extensions/{name}/row?key=...` one row in full (404 when `detail` returns empty),
and `POST
/actuator/tasks/extensions/{view}/{action}` runs an action with `{"key": "..."}` for a row or
`{"topic": "orders"}` for a topic, only where the row or topic offers it. A view that throws shows
its `"error"` in its place, and the rest of the response as usual. The dashboard draws the table as
a panel on the overview, the status next to the topic, and the topic's actions on its page; an
action with `confirm` text asks the operator first, and one without runs at once. An action can also
declare input parameters with `Action.withParameters(name, label, confirm, parameters, perform)`
(`OperatorView.Parameter.required(...)` / `.optional(...)`, optional placeholders, defaults, and
allowed option lists); the endpoint validates parameters under `"params"` in the JSON request body
and the dashboard renders a dialog form automatically.

## Extension data

Most extensions have something to remember: schedules and when they last ran, a tenant's counts,
a setting an operator changed. `context.data()` keeps it in the engine's store, by key, under the
extension's name, the same on Postgres and in memory, shared by every node:

```java
ExtensionData data = context.data();
context.transact("Counting a push", transaction -> data.update(transaction, "tenant/" + tenant,
    count -> String.valueOf(count == null ? 1 : Long.parseLong(count) + 1)));
```

Each call takes a transaction the extension holds, so its writes commit or roll back with
everything else in it: an extension's own `transact`, or the transaction a push or completion
hook is given. `get`, `getForUpdate`, `put` and `delete` read, lock, write and remove one entry;
`list(transaction, prefix)` reads those whose keys start with the prefix, in key order. Every entry
has a version, new on each write and never one an earlier write had, even of a key deleted and
written again: `putIf(transaction, key, version, value)` writes only if nobody wrote in between, and `update` locks the row with `getForUpdate`, changes it,
and writes it back in one round trip (avoiding compare-and-set retry storms on hot keys). `put`,
`putIf` and `update` also accept an optional positive `Duration ttl`; expired entries become
invisible immediately and are swept automatically by housekeeping. Keys are up to 200 characters,
values up to 64 KiB of text in whatever encoding the extension likes, for a modest number of
entries: thousands, not millions.

`context.onDataChange(keys -> ...)` reloads on every node when an entry changes, told the keys
written since its last run, or nothing in particular when anything may have changed, like a
channel's reload. Writes announce themselves at commit only when the extension has such a
reload, so one that doesn't need them pays nothing for the notification.

On Postgres the entries are rows of `extension_data`; a store of your own implements the extension
data methods on `TaskStore` and passes `ExtensionDataTck`. An extension that keeps its state there
needs no table, migration, capability or second module.

## Store capabilities

An extension whose state needs real SQL, such as queries its data can't answer by key or prefix,
needs store-specific code: statements on Postgres, maps in memory, as `pgtasks-flow` has. It ships an interface, say `WindowStore`, and a `StoreCapability` per store it supports, registered in
`META-INF/services/io.github.khopland.pgtasks.spi.StoreCapability`:

```java
public final class PostgresWindows implements StoreCapability {
    @Override
    public <C> Optional<C> create(Class<C> type, TaskStore store) {
        return type == WindowStore.class && store instanceof PostgresTaskStore postgres
            ? Optional.of(type.cast(new PostgresWindowStore(postgres))) : Optional.empty();
    }
}
```

The extension asks for it with `context.capability(WindowStore.class)`. The engine makes it once
per store and type, so every engine on the store, as the nodes of a `TaskTester`, gets the same
one. Without a provider for the engine's store, that fails with a message naming the missing module.

**In memory**, state must be shared by every engine on the store and roll back with its
transaction, as the store's own does. A capability made once per store can keep it in its fields,
and other code can keep it with `store.shared(InMemoryWindows.class, InMemoryWindows::new)`, one
instance per store; `transaction.onRollback(undo)` undoes a change if the transaction, or a
savepoint taken before it, rolls back.

**On Postgres**, an extension that needs a table ships its SQL in its own jar; it does not add files to the engine's
schema. `ExtensionSchema` names that classpath directory and the tables it expects:

```java
private static final ExtensionSchema WINDOWS = ExtensionSchema.of("windows", PostgresWindowStore.class,
    "io/example/windows/db", List.of("V001__windows.sql"), List.of("window"));
```

`WINDOWS.apply(postgres)` applies the files with the built-in runner when the store's schema mode
is `migrate`, checks the tables in `validate`, and does nothing in `none`. The runner keeps history
in `<schema>.windows_schema_history` under its own advisory lock, so version numbers and checksums
can't clash with the engine's or with another extension's. The files use the same
`${pgtasks_schema}` placeholder and `V<version>__...` / `R__...` rules as the engine's, and
applications using Flyway, Liquibase or a DBA pipeline can apply them from the jar the same way.
Call `apply` from an `onStart` action, so a bad `validate` setup fails the engine's start, before
anything is claimed, with a message naming the file and table it needs.

A released schema file never changes. `ExtensionSchemaReleases` keeps a snapshot of each release's
files and rows for the extension's upgrade test, like the engine's own: name the snapshot test
`<Something>SchemaSnapshot` and the release workflow takes one for each release.

## Testing an extension

- Mark a test `@EveryStore` (in `pgtasks-junit`) to run it on every store an extension meets: once
  on the in-memory store, with a `ManualClock`, and once on Postgres, on a database of its own on
  an embedded server, when `pgtasks-postgres` and `pgtasks-test` are test dependencies. The test
  takes the run's `TaskStore`, and a `StoreKind` if it needs to know which, and builds its engines
  on it:

  ```java
  @EveryStore
  void a_tenant_pushes_its_quota_and_no_more(TaskStore store) {
      try (TaskEngine engine = TaskEngine.builder().store(store).extension(new TenantQuota())
              .configure("orders", tasks -> tasks.eachTask(ORDERS, order -> { },
                  options -> options.set(TenantQuota.PER_DAY, 2L)))
              .build().prepare()) {
          ...
      }
  }
  ```

  [examples/tenant-quota](../examples/tenant-quota/README.md) is a whole extension written outside
  pgtasks, with its tests run this way.
- Run it in an engine on the in-memory store with a `ManualClock`, through `TaskTester`:
  `advance` runs its jobs at the new time, `drain` moves the clock past its gates' waits, and
  several engines on one store share its capability, as nodes do.
- `new BatchListener.Completed(taskId, identifier, attempt, result)` makes a result for a
  listener's unit test; `withFailure(failure, error)` and `withDuration(duration)` make it fail
  in a particular way or take a while.
- `engine.health()` shows the topics its gates hold and how its jobs went; `engine.operatorViews()`
  its views.

## Shipped extensions

`pgtasks-rate-limit` is that pattern as a module. `RateLimit` declares `rate.per-second` and
`rate.burst`, keeps a token bucket per topic using the store's clock, and installs a claim gate:

```java
TaskEngine engine = TaskEngine.builder()
    .extension(new RateLimit())
    .configure("work", tasks -> tasks.eachTask(WORK, task -> handle(task),
        options -> options.set(RateLimit.PER_SECOND, 20.0)))
    .build();
```

With Spring, declare a `RateLimit` bean instead. A topic without a positive `rate.per-second` is
unlimited; `rate.burst` defaults to one second's worth. Both can be set in defaults and overridden
in YAML, like any other setting: `pgtasks.topics.work.rate.burst: 5`.

The limit is per node, not per cluster: each node keeps its own bucket, so three nodes can claim up
to three times the configured rate. It limits claims, not completions, and a topic still claims no
more often than its poll interval.

`ClusterRateLimit` shares a window counter across every node, on any store. The counters and
runtime overrides are entries of its [data](#extension-data): each claim reads its topic's counter,
counts and writes it back at the version it read, in a short transaction of its own, so nodes take
turns spending one allowance, and a node whose write finds another came first counts again from what
that one left. It counts by the store's clock, the database's on Postgres, so nodes agree on where
the window is. There is no table, migration or module of its own. If the counter fails, such as
when the database can't be reached, the topic waits and asks again rather than claiming without a
limit.

```java
TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)
    .extension(new ClusterRateLimit())
    .configure("work", tasks -> tasks.eachTask(WORK, task -> handle(task),
        options -> options
            .set(ClusterRateLimit.PER_WINDOW, 60L)
            .set(ClusterRateLimit.MODE, ClusterRateLimit.Mode.STRICT)))
    .build();
```

`cluster.window` defaults to one minute (and must be at least a millisecond), `cluster.per-window`,
a whole number, to zero (unlimited), and `cluster.mode` to `sliding` (taking `sliding` or `strict`,
case-insensitively). All three can also be set in YAML:
`pgtasks.topics.work.cluster.per-window: 60`, `pgtasks.topics.work.cluster.mode: strict`. For a
rate below one per window, use a longer window.

- **`sliding` (default):** an approximate sliding window made from the previous and current fixed
  windows. An idle topic can spend the whole window's allowance at once; once the counter is busy,
  the previous window's count fades as the next one advances, so roughly one claim is freed at a
  time instead of a fresh allowance appearing at the window boundary. Constant three-number storage.
- **`strict`:** an exact rolling window that keeps sorted timestamped admissions in the topic's
  counter entry, guaranteeing that admitted claims across all nodes in any rolling window of length
  `cluster.window` never exceed `cluster.per-window`. If distinct timestamps exceed 512, the oldest
  adjacent entries merge into the newer timestamp of the pair (a conservative ceiling, so the
  rolling cap still holds while keeping the entry compact). Switching a topic between `sliding` and
  `strict` detects the stored format cleanly.

The engine tells each claim gate how many tasks the claim wants, so a reservation takes no more
than the batch size (or what an earlier gate allowed). It is optimistic: the gate reserves, then
returns what its claim didn't use, so another node can spend it. The engine settles every permit,
with zero when another gate held the claim back or the claim failed, and the return comes off the
window or timestamp it was counted in even if time has moved on since. A node that dies in between
leaves its reservation in the counter until its window passes. Every node counts by the database's
clock, so nodes whose own clocks drift still agree on where the window is. A claim that uses
exactly what it reserved costs one short transaction on the topic's counter row; one that uses less
costs two.

**Live runtime overrides.** `ClusterRateLimit` supports live per-topic overrides stored in its
extension data under `override/<topic>`, with optimistic concurrency (`expectedVersion`):

```java
ClusterRateLimit limits = engine.extension(ClusterRateLimit.class).orElseThrow();
ClusterRateLimit.LimitOverride v1 = limits.setOverride("work", 10L, Duration.ofMinutes(1), ClusterRateLimit.Mode.STRICT, 0L);
limits.setOverride("work", 0L, null, null, v1.version());   // 0 disables the limit for this topic
limits.clearOverride("work", 2L);                           // reverts to the topic's configured settings
```

An active override wins over the topic's static `cluster.per-window`, `cluster.window` (when
non-null) and `cluster.mode` (when non-null). Setting `perWindow` to `0` disables the cluster rate
limit for that topic; a positive value throttles it immediately. Every node caches active overrides
locally, subscribes with `context.onDataChange(...)` to reload on change, and wakes affected topics
at once (`context.wake(topic)`), so overrides take effect across the cluster without waiting for
poll intervals or restarts.

Its `rate-limit` operator view shows every topic with a configured cluster rate limit or an active
override in the starter's endpoint and dashboard — its mode, effective limit, current shared usage,
and override version — with a per-topic status summary (such as `50 / 1m (strict)` or
`10 / 1m (override)`) and `set-override` (parameterized) and `clear-override` actions.

### Recurring tasks

`pgtasks-recurring` pushes tasks on cron schedules. Declare the schedules in a `Recurring`
extension, or with Spring, a `Recurring` bean:

```java
TaskEngine.builder()
    .extension(Recurring.of(
        Schedule.of(REPORTS, "nightly", Cron.parse("0 2 * * *", ZoneId.of("Europe/Oslo")), new ReportRequest("daily")),
        Schedule.of(CLEANUP, "every-15-minutes", Cron.parse("*/15 * * * *"), new Cleanup())))
```

`Cron` takes the usual five fields (minute, hour, day of month, month, day of week, with names,
ranges, steps and lists) and the `@hourly`, `@daily`, `@weekly`, `@monthly` and `@yearly`
shorthands, read in a time zone (UTC unless given). A time that daylight saving skips fires right
after the gap; one that happens twice fires once.

- **Each run fires once.** Every node fires the schedules it declares, in an every-node job. A due
  run is locked in the store, and its push and the move to the next run commit in one transaction
  (`tasks(transaction)`), so however many nodes declare a schedule, one of them pushes each run,
  and a node that dies halfway leaves it to another. No housekeeping leader is involved, so a
  schedule fires even when the leader is a node of another application that shares the schema.
- **Late, not lost.** A node looks for due runs every second: the engine-wide setting
  `recurring.interval`, set with `builder.set(Recurring.INTERVAL, ...)` or
  `pgtasks.extensions.recurring.interval: 5s`. Runs missed while no node that declares the
  schedule was up are made up once, and the next run counts from then.
- **Runs don't pile up.** Each push supersedes a run still waiting, unless the schedule says
  `withInsertion(Insertion.APPEND)`. The pushed task's identifier is the schedule's name unless
  `withIdentifier(...)` gives another.
- **A failing push holds back nothing.** A run whose push fails, say because its topic doesn't
  exist yet, is rolled back to its savepoint, logged and tried again a minute later (or at its next
  run, if that comes first), and the other schedules still fire.
- **Schedules follow the code.** A schedule is kept by its topic and name. A node that starts with a
  new cron or zone for it moves its next run to what the new one says; a restart with the same cron
  leaves it alone. While old and new nodes run side by side during a deploy, each moves the schedule
  on by its own cron. A schedule no running node declares stops firing, and its entry is deleted after
  30 days.

The schedules are entries of the extension's [data](#extension-data), shared by every node and
the same on every store: no table, migration or module of their own. A run fires once because
moving a schedule on is a write at the version it was read at, before its task is pushed: of two
nodes that find it due, the second waits for the first's commit and pushes nothing. On the
in-memory store, `TaskTester.advance(...)` fires the runs that came due. Its tests run on both
stores with `@EveryStore`.

Its `schedules` view shows every stored schedule in the endpoint and on the dashboard's overview,
with its cron, next and last run, and whether this node declares it, and a Run now action on the
ones it does, which pushes the run at once. In code, `recurring.status()` and
`recurring.runNow(topic, name)` do the same.

A `Recurring` bean is code, so a schedule that differs per environment reads its cron from a
property, and one that runs only in some environments is left out there:

```java
@Bean
Recurring recurring(@Value("${reports.nightly.cron:0 2 * * *}") String nightly, @Value("${reports.enabled:true}") boolean enabled) {
    return Recurring.of(enabled ? List.of(Schedule.of(REPORTS, "nightly", Cron.parse(nightly, OSLO), new ReportRequest("daily"))) : List.of());
}
```
### The circuit breaker

`pgtasks-circuit-breaker` stops a node claiming from a topic whose recent tasks mostly fail: a
downstream system is probably down, and claiming more only fails more. `CircuitBreaker` is a claim
gate and a batch listener. Registered, it guards every topic of the engine:

```java
TaskEngine engine = TaskEngine.builder()
    .extension(new CircuitBreaker())
    .configure("work", tasks -> tasks.eachTask(WORK, task -> handle(task)))
    .build();
```

With Spring, declare a `CircuitBreaker` bean. One instance keeps the breakers of each engine it
is installed in apart.

It opens when 80 % of the last 50 results on this node failed, from at least 5 different tasks.
While open, the node claims nothing from the topic but one probe every 30 s: a single task whose
failure doesn't use up an attempt. The probe's success closes it, and the topic claims as usual
at once; its failure puts the next probe 30 s after it. Only the probe's own result counts, so
results of batches that were already running when it opened don't. Each node has its own breaker
per topic, and a restart closes them.

A single task that keeps failing doesn't open it, however often it retries, so a poison task still
reaches the dead letters while the rest of the topic runs. Failures that are the task's own fault
don't count at all: those the retry policy dead-letters at once (`deadLetterAt`, `deadLetterWhen`), such as bad
input, an undecodable payload, and a task out of attempts. Failures the policy doesn't count
(`notCounting`, `notCountingWhen`) do: they are what an outage looks like.

| Setting | Default | |
|---|---|---|
| `breaker.enabled` | `true` | `false` (or `off`) leaves the topic unguarded. In the defaults, turns it off for every topic, so topics opt in. |
| `breaker.opens-at` | `0.8` | The share of the window that must be failures: above 0, at most 1. |
| `breaker.window` | `50` | How many recent results count. |
| `breaker.min-tasks` | `5` | How many different tasks must have failed among them. |
| `breaker.probe-every` | `30s` | The wait between probes while open, by the store's clock. |
| `breaker.scope` | `local` | `local` (per-node) or `cluster` (shared open/close state and single coordinated probe across all nodes via `extension_data`). |

They layer like any setting, `options.set(CircuitBreaker.WINDOW, 20)`, and YAML overrides them:
`pgtasks.topics.work.breaker.enabled: false`. A value out of range fails the build, whether set in
code or overridden.

Each node logs a warning when a topic's breaker opens and an info line when it closes. The
endpoint and dashboard show this node's open breakers in the `breaker` view, mark the topic
"breaker open", and close one on an operator's word; the health shows the topic as held back by
`CircuitBreaker`, with the reason "breaker open", and `pgtasks.claims.held` counts how long. In code, `breaker.openTopics()`,
`breaker.isOpen(topic)` and `breaker.close(topic)` do the same. `TaskTester.drain` jumps the clock
to the next probe like it jumps past backoffs.

### Daily outcome rollups

`pgtasks-rollup` keeps exact daily outcome counts per topic and compares periods or years across
retention purges, partition drops, and ephemeral topics, with no table or schema migration of its
own. Register an `OutcomeRollup` extension, or with Spring, declare an `OutcomeRollup` bean:

```java
OutcomeRollup rollup = new OutcomeRollup();
TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)
    .extension(rollup)
    .set(OutcomeRollup.ZONE, ZoneId.of("Europe/Oslo"))
    .configure("orders", tasks -> tasks.eachTask(ORDERS, task -> handle(task)))
    .build()
    .start();

List<DailyCounts> thisMonth = rollup.daily(LocalDate.of(2026, 12, 1), LocalDate.of(2026, 12, 31));
List<PeriodComparison> yoy = rollup.compareYears(2025, 2026);
```

- **Zero cross-node contention, transactionally exact.** Each installed engine generates a short
  shard id and tallies every batch's outcomes (`succeeded`, `filtered`, `deadLetters`,
  `failedAttempts`, `delayed`, `suspended`, plus operator-driven `discarded` and `cancelled`) into
  `shard/<day>/<topic>/<shardId>` inside the completion transaction via `CompletionHook`. Two nodes
  never lock the same row, a rolled-back completion leaves no phantom counts, and counts stay intact
  after `pgtasks.task` retention purges.
- **Leader compaction.** The `rollup compaction` leader job scans closed days (strictly before
  today in the configured time zone), folds all node shards for each `(day, topic)` into one
  canonical `day/<day>/<topic>` entry, and removes the folded shards atomically with optimistic
  version checks. Today's shards stay uncompacted until the day closes. Call `rollup.compactNow()`
  to run compaction on demand (on the in-memory store, `TaskTester.advance(...)` runs the leader job
  automatically).
- **Fast queries and year-over-year comparisons.** `daily(from, to)`, `daily(topic, from, to)`,
  `totals(from, to)`, `compareYears(yearA, yearB)`, and `comparePeriods(fromA, toA, fromB, toB)`
  transparently aggregate both compacted `day/` rows and live `shard/` entries, returning exact
  totals whether or not compaction has run yet.

| Setting | Default | |
|---|---|---|
| `rollup.zone` | `UTC` | Time zone for calendar day boundaries (`pgtasks.extensions.rollup.zone: Europe/Oslo`). |
| `rollup.compact-interval` | `15m` | How often the leader compacts closed days' shards (`pgtasks.extensions.rollup.compact-interval: 5m`). |

Its `outcome-history` operator view shows each topic's today, last-30-days, current-year,
previous-year, and year-over-year totals in the endpoint and dashboard, and summarizes today's
outcomes next to each topic (such as `"1,240 succeeded today"`).

### Fan-in barriers

`pgtasks-fanin` coordinates event-driven fan-out / fan-in workflows with zero polling and no extra
tables. Register a `FanIn` extension (or Spring bean) naming the child topic, the join topic, and
how to build the join task's payload from the barrier's `JoinSummary`:

```java
FanIn fanIn = FanIn.builder()
    .join("summarize-lines", LINE_ITEM, SUMMARIZE,
        summary -> new SummaryRequest(summary.barrierKey(), summary.succeeded(), summary.unsuccessful()))
    .barrierTtl(Duration.ofDays(7)) // optional: automatically expire abandoned barriers
    .build();

// Producer pushes N children tagged with the barrier key and expected count:
List<Creation<LineItem>> creations = FanIn.batch(batchId, items,
    (item, index) -> Creation.of(item.id(), item));
tasks.push(LINE_ITEM, Insertion.APPEND, creations);
```

The join task's identifier is the barrier key. A fifth argument sets the rule's options: where the
barrier key comes from (the `pgtasks-fanin-barrier` header `FanIn.batch` sets, by default, or the
child's identifier) and its failure policy:

```java
FanIn.builder()
    .join("ship-order", PARCEL, SHIP_ORDER, summary -> new Ship(summary.barrierKey()), join -> join
        .barrierKeyOf(FanIn.prefixBefore(":"))  // "order-42:parcel-3" -> "order-42"
        .failurePolicy(FailurePolicy.failFast(CANCEL_ORDER, summary -> new Cancel(summary.barrierKey()))))
    .build();
```

**Failure policies.** A child *succeeds* when it finishes as succeeded or filtered: a filtered child
was looked at and had nothing to do, which is a fine result for a barrier. It finishes
*unsuccessfully* when it leaves the queue any other way:

| Child result (`TaskObserver.Result`) | Outcome | Counts as |
|---|---|---|
| `SUCCEEDED`, `FILTERED` | `succeeded`, `filtered` | succeeded |
| `DISCARDED` (an operator discarded the dead letter) | `failed` | unsuccessful |
| `CANCELLED` | `cancelled` | unsuccessful |
| `EXPIRED` (past its deadline before it ran) | `expired` | unsuccessful |
| any finishing result added in a later release | | unsuccessful |
| `RETRYING`, `UNAVAILABLE`, `DELAYED`, `SUSPENDED`, `DEAD_LETTERED` | not finished | nothing yet |

A dead letter hasn't finished: it counts once it is revived and succeeds, or is discarded. A child
made `redundant` by a later push of its identifier isn't reported; the task that replaced it counts
when it finishes (and, for a header-based rule, only if it was pushed with the barrier header).

| Policy | Pushes |
|---|---|
| `FailurePolicy.countTerminal()` (default) | the join once every expected child has finished, succeeded or not; the `JoinSummary` says how many succeeded (`succeeded()`, `allSucceeded()`), how many didn't and how (`unsuccessfulResults()`, such as `{DISCARDED=1, CANCELLED=2}`), and the first that didn't (`firstUnsuccessful()`). |
| `FailurePolicy.failFast(topic, payload)` | a task to `topic` (identifier: the barrier key) as soon as one child finishes unsuccessfully, exactly once, and closes the barrier: later children are ignored. If every child succeeds, the join is pushed as usual. |
| `FailurePolicy.waitForSuccess()` | the join only once `expected` children have succeeded, as 0.3 did. An unsuccessful child is counted in the operator view but holds the barrier open until an operator triggers or discards it, or `barrierTtl` drops it. |

The default never leaves a barrier stuck on a child that has left the queue: every way a child can
finish moves its barrier on, and the join handler sees from the summary whether it got everything.
(A child still in the queue, such as one waiting in the dead letters, holds its barrier under every
policy.) Choose `waitForSuccess()` only where
a join must never run without every part and someone watches the operator view.

- **Transactional, zero-polling join:** `FanIn` tracks each barrier in `extension_data` via
  `PushHook` and `CompletionHook` (serializing concurrent child completions with row locks and
  supporting optional `.barrierTtl(Duration)` so abandoned barriers expire automatically), and
  pushes the join (or failure) task with `context.tasks(batch.transaction(), parentId, rootId)`
  inside the completion transaction that closes the barrier (preserving workflow lineage for
  `admin().flow(...)`). Children discarded or cancelled by an operator and children that expire are
  counted in that action's or sweep's transaction the same way. A completion that rolls back leaves
  the barrier as it was.
- **Operator visibility:** Its `fan-in` operator view shows open barriers with their policy,
  finished / expected, succeeded and failed counts (by result), and offers `trigger-now` (push the
  join now, with a `JoinSummary` whose `reason()` is `TRIGGERED`) and `discard` actions in the
  endpoint and dashboard.
- **Upgrading from 0.3:** barriers 0.3 stored are read as they are (every child they counted had
  succeeded) and rewritten in the new format when their next child finishes, so open barriers
  needn't drain first.

### Feeds

`pgtasks-feed` reads feeds across the cluster: each partition of a feed is read by one node at a
time, and its cursor moves in the transaction that pushes the tasks made from what was read. If
that commit fails, neither moved, and the page is read again.

```java
Feeds feeds = Feeds.of(Feed.builder("orders", new OrderEventSource(client))
    .into(ORDER_EVENTS, event -> Creation.of(event.orderId(), event).withDedupKey(event.id()))
    .pageSize(200)
    .pollInterval(Duration.ofSeconds(2))
    .build());
TaskEngine engine = TaskEngine.builder().extension(feeds).configure(new OrderTasks()).build();
```

With Spring, make the `Feeds` a bean. A source implements `CursorSource<E, C>`: `read(partition,
cursor, max)` returns a `Page` of entries, oldest first, with the cursor after them and whether
more can be read at once; `beginning(partition)` says where to start, `cursors()` how a cursor is
stored as text, and `partitions()` what to read (one, `"0"`, unless overridden). Anything whose
position you can hold fits: JSON Feed, Atom, Kafka offsets, a change log, a JSON Text Sequence,
Redis Streams read by id. A source that also implements `SeeksToLatest` lets operators skip to
the end. [Writing a feed source](feed-sources.md) says what a source must do, and how to test one.

`pgtasks-feed-web` has sources for the web, using only the JDK's HTTP client and XML parser, and
Jackson for JSON Feed:

- `WebFeedSource` reads an Atom, RSS (1.0 or 2.0) or JSON Feed document as `FeedItem`s (id, time,
  title, link, summary, content, and the entry as written in `raw()`), in order of their time
  (updated, else published) and then id. The cursor is the last item's time and id
  (`ItemCursor`), so the source is `Bounded`, `TimeSeekable` and `SeeksToLatest`. Each read
  fetches the newest document, with `If-None-Match`/`If-Modified-Since`, and walks back through
  the documents it links to (RFC 5005 `next` or `prev-archive`, JSON Feed `next_url`) until it
  reaches the cursor or `maxPages` (ten). If it can't reach it, the feed dropped items that were
  never read: a `FeedGap` goes to `onGap` (a warning unless set; `failOnGap()` stops the
  partition), and reading goes on from the oldest item there is. An updated item is read again;
  items with no date are left out.
- `SseSource` reads Server-Sent Events, resuming with `Last-Event-ID` after the last event id;
  each read stays connected for at most `waitTime` (a second). The server must resend the events
  after an id; event ids are opaque, so it can't be replayed or sought by time.
- `LogSource<E>` reads records appended to bytes, by byte offset: a `ByteLog` (a file with
  `ByteLog.file`, or HTTP range requests with `HttpByteLog`), a `Framing` (`jsonSeq()` for
  RFC 7464 JSON Text Sequences, `lines()` for NDJSON, `lengthPrefixed()`) and an `EntryDecoder`.
  Entries are `Framed<E>` (offset, end, value). It is `Bounded` and `SeeksToLatest`; a record is
  read once it is whole, and a log shorter than the cursor, as after it was replaced, stops the
  partition until an operator seeks.

```java
Feeds.of(
    Feed.builder("releases", WebFeedSource.builder(URI.create("https://example.com/releases.atom")).build())
        .into(RELEASES, item -> Creation.of(item.id(), item.title()).withDedupKey(item.cursor().toString()))
        .pollInterval(Duration.ofMinutes(1))
        .build(),
    Feed.builder("audit", LogSource.builder(ByteLog.file(Path.of("/var/log/audit.json-seq")),
            Framing.jsonSeq(), EntryDecoder.text()).build())
        .into(AUDIT, record -> Creation.of("audit", record.value()))
        .build());
```

`pgtasks-feed-kafka` has `KafkaSource` for a Kafka topic. Its partitions are the topic's, by
number, and partitions added to the topic are picked up by the keeper. A cursor is the offset of
the next record, kept by pgtasks: no consumer group, no committed offsets. Each node keeps a few
consumers, made as reads need them and closed when the engine stops. A read assigns one of them
the partition, seeks, and polls until records come or it knows the partition has nothing more.
It is `Bounded`, `TimeSeekable` (Kafka's offsets for a timestamp) and `SeeksToLatest`, so its
partitions can be moved to any offset, the end or a time, and replayed, and `Lag`, so the `feeds`
view and the lag gauge show how many records each partition is behind. An offset that retention
has deleted is read from the topic's earliest record, unless the consumer's
`auto.offset.reset` says otherwise:

```java
KafkaSource<String, String> orders = KafkaSource.builder("orders",
        Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka:9092"),
        new StringDeserializer(), new StringDeserializer())
    .build();
Feeds.of(Feed.builder("orders", orders)
    .into(ORDERS, record -> Creation.of(record.key(), record.value()))
    .build());
```

A feed whose broker keeps the position, such as an SQS queue, implements `AckSource<E, R>`
instead: `receive(lane, max)` returns `Delivery`s (a message and its receipt), `ack(lane, receipts)`
deletes what was handed over, and `nack(lane, receipts)` gives back what wasn't. Declare it with
`Feed.builder(name, ackSource)` like any feed. Its partitions are lanes: each is received from by
one node at a time, so the number of lanes is how many receivers read the queue at once. Messages
are acknowledged only once the tasks made from them have committed, and given back if that
commit rolls back, the routing throws, or the node stops; a node that dies in between leaves them
to come back after the broker's visibility timeout, which must be longer than a receive, push and
commit take. Such a feed can be paused, but not moved or replayed. `pgtasks-feed-sqs` has
`SqsSource` for Amazon SQS:

```java
SqsSource<Order> orders = SqsSource.builder(sqs, queueUrl)
    .decode(message -> json.readValue(message.body(), Order.class))
    .lanes(4)
    .build();
Feeds.of(Feed.builder("orders", orders)
    .into(ORDERS, order -> Creation.of(order.id(), order).withDedupKey(order.id()))
    .build());
```

A feed with no position at all, such as Redis Pub/Sub or core NATS, implements `LiveSource<E>`:
`subscribe(partition, sink)` hands each message to the sink until the returned handle is closed.
It is read through a `LiveBridge`, at most once: the node that reads a partition listens to it
and buffers what arrives between reads, and what arrives while no node listens, or is buffered on
a node that gives the partition up, is lost. Use one only where that is acceptable, or have the
publisher also write somewhere a `CursorSource` can read, as a Redis Stream.

```java
LiveBridge<Price> prices = LiveBridge.builder((partition, sink) -> pubSub.subscribe("prices", sink)).build();
Feeds.of(Feed.builder("prices", prices)
    .into(PRICES, price -> Creation.of(price.symbol(), price))
    .pollInterval(Duration.ofMillis(200))
    .build());
```

- **One reader per partition.** Each feed has a topic of its own, `feed.<name>`, with one poll task
  per partition (`SINGULAR_BY_IDENTIFIER`, batches of one). Claiming spreads the partitions over
  the nodes, at most four of a feed's partitions at once per node unless
  `topics.feed.<name>.concurrency` says otherwise. Only nodes that declare a feed register its
  topic, so only they read it.
- **The cursor moves with the pushes.** A poll that read entries pushes their tasks and the
  partition's next poll, and succeeds with the cursor after the page; a completion hook writes it
  in the completion's transaction, only from the version the poll read. A node that hangs while it
  reads loses the partition when its claim goes stale, and what it read is never committed.
- **Nothing new costs nothing.** A read that finds nothing waits for the poll interval
  (`Decision.later`), writing nothing. A read that fails is retried from a second up to five
  minutes, forever: a feed is never dead-lettered.
- **Operators.** `pause(feed)` and `resume(feed)` for a whole feed, `pause(feed, partition)` and
  `resume(feed, partition)` for one; once a pause returns, no page of it commits, and a page being
  read is thrown away. `seek(feed, partition, cursor)` moves the cursor backwards to read entries
  again or forwards to skip them, `resetToBeginning` and `resetToLatest` move it to either end, and
  `pollNow(feed)` reads at once. A page being read as the cursor moves is thrown away, and read
  again from the new cursor, without using up an attempt. The `feeds` operator view shows each
  partition's cursor, its lag, when it moved, its poll, whether its reads fail and whether it is
  paused, with the same actions and read now, offering only what the source can do.
- **Monitoring.** A source that is `Lag` says how many entries come after a cursor
  (`behind(partition, cursor)`), for `PartitionStatus.lag()`, the view and the
  `pgtasks.feed.lag` gauge. `FeedMetrics` in `pgtasks-micrometer` gauges each partition's lag,
  cursor age, failing reads and pause, and the starter adds a `feeds` health indicator; see
  [Operations](operations.md#feeds).
- **Replays.** `replay(feed, partition, from, to)` reads a part of a partition again, between two
  cursors (or two times with `replay(feed, partition, Instant, Instant)`), beside the live reading:
  its tasks are pushed again with the `pgtasks-feed-replay` header naming the replay, and the
  partition's own cursor stays where it is. A replay is a poll task of its own (`~replay/<id>`)
  with its own cursor, read by one node at a time and moved with its pushes like a partition's;
  it ends when it reaches its end, or with `cancelReplay(feed, id)`. It needs a source that is
  `Bounded`: one that says where each entry ends (`after(partition, entry)`) and orders cursors
  (`compare`), so a replay reads no entry past its end. `replays(feed)` and the `feed-replays`
  view show the replays still running.
- **Time.** A source that is `TimeSeekable` finds the cursor for a time (`at(partition, instant)`),
  for `seekToTime(feed, partition, time)` and replays between two times. `seekToTime(feed, time)`
  moves every partition of the feed to that time in one transaction, so the whole feed is read
  again from there: either every partition moves or none does.
- **History.** Every pause, resume, seek and replay, and every replay that finished, is kept for
  30 days: `history(feed)`, latest first, and the `feed-history` view.
- **Settings.** `feed.page-size` and `feed.poll-interval` are settings of each feed's topic:
  `pgtasks.topics.feed.orders.feed.page-size: 500`. `feeds.keeper-interval` (one minute) is how
  often each node makes sure every partition has a poll task, which also picks up partitions a
  source added: `pgtasks.extensions.feeds.keeper-interval: 30s`.

Feeds are read at least once from the source and handed to topics exactly once: a page whose
commit failed is read again, and a seek backwards reads entries again on purpose. Give the
creations a dedup key, such as the entry's id, where a duplicate still waiting must not be queued
twice, and make handlers idempotent where an entry can come again after it was handled.

`pgtasks-feed-test` has `CursorSourceTck`, which a source of your own extends to show it reads as
pgtasks needs (oldest first, repeatable from a cursor, cursors that survive their codec, where
entries end for a `Bounded` source, the past and the future for a `TimeSeekable` one, read whole
and once through `Feeds` when a commit is lost), and `MemoryFeed`, a feed in memory for an
application's tests. `AckSourceTck` does the same for an `AckSource` (received, hidden until
acknowledged, given back, back after the timeout with the same id, handed over once through
`Feeds` when a commit is lost), and `MemoryQueue` is a queue in memory. `MemoryPubSub` is publish
and subscribe in memory, for a feed read through a `LiveBridge`.
[examples/feed-json-seq](../examples/feed-json-seq/README.md) is a source written outside
pgtasks and tested with `CursorSourceTck`.

### Durable workflows (incubating)

`pgtasks-flow` runs workflows written as plain Java: each `Flow` call is journaled, so a run
survives crashes and deploys and resumes where it stopped, on any node. It is the first shipped
extension with tables of its own (`flow_run`, `flow_event`, `flow_signal`, applied through
`ExtensionSchema` as `flow`), and is built only on the hooks above: a driver topic per workflow
(`flow.<name>`), a push hook that writes a run, a signal or a cancel in the caller's transaction, a
channel that tells awaiters on every node, and `codec(type)` for step results.

```java
Flows flows = Flows.of(Flows.register(ORDER, (flow, order) -> {
    Reservation stock = flow.transact("reserve", tx -> inventory.reserve(tx, order)); // commits with its checkpoint
    Payment payment = flow.call("charge", key -> payments.charge(order, key));        // the same key on every attempt
    Optional<Approval> approval = flow.await(APPROVAL, Duration.ofDays(3));           // no thread waits
    return new Receipt(stock.id(), payment.id(), approval.isPresent());
}));
flows.start(ORDER, order.id(), order);                                                // in the caller's transaction
flows.signal(ORDER, order.id(), APPROVAL, new Approval("ana"));                       // from a controller or webhook
```

Each activation raises the run's fence first, and every checkpoint after it is written only while
the fence is still its own, so a node that lost its claim writes nothing more. Code that no longer
matches a run's journal gets the run `STUCK` and its driver task dead-lettered. `FlowTester` runs
workflows in memory, and `crashAfterEachStep` shows a workflow resumes the same after a crash
anywhere.

A run waits without holding a thread: `sleep`, `sleepUntil`, `await(signal[, timeout])`, and a step
whose next attempt is more than 5 s off end the activation with the run `WAITING`. A wait for a
time leaves the driver task scheduled for it (`Decision.later`); a wait for a signal alone ends it,
and `signal` pushes a new one with `Insertion.SUPERSEDE`. Under `SINGULAR_BY_IDENTIFIER` that one
waits behind an activation that is running, so a signal that activation missed is seen by the next,
and none is left over. Signals are kept in `flow_signal` and consumed oldest first, in the
transaction that journals them; a dedup key keeps a redelivered webhook from signalling twice.
`cancel` (or a workflow's `deadline`) makes the next call that would do new work throw
`CancelledException` and ends the run `CANCELLED`; a cancel that arrives during an activation is
reported by its next checkpoint.

Workflows compose: `child` runs another workflow as a child run (started in the checkpoint's
transaction; it signals its parent when it finishes), `all` and `any` run branches in parallel on
virtual threads with journal seqs of their own (`<seq>.<branch>.<n>`, so replay doesn't depend on
which finished first), `onFailure` registers compensations that run as steps, last first, when the
workflow fails or is cancelled, `continueAsNew` starts a long-lived run over with an empty journal,
`version` lets code change under runs in flight, and `publish` keeps a value for
`RunHandle.query`.

Operators get two views in the `tasks` endpoint and the dashboard: `flows` (each workflow's runs
by status, how runs finished over the last 24 hours, by hour, and "N stuck" on the topic of a
workflow with runs waiting for an operator) and `flow-runs` (stuck, failed and unfinished runs, with
Signal, Cancel, Terminate, Retry and Skip compensation). Any run opens in full by its id or as
`<workflow>/<key>`, with its journal and its driver tasks: on the dashboard's run page, or at
`extensions/flow-runs/row?key=order/o-1`. The same actions are
`Flows.terminate`, `retry` (a stuck run once its code is fixed, a failed run from the step that
failed) and `skipCompensation`. The leader's `flow-retention` job deletes finished runs after
`flow.retention` (30 days, per workflow topic). A `FlowListener` is told of activations, steps and
statuses; `pgtasks-micrometer`'s `FlowMetrics` turns them into metrics, and the starter makes a
`Flows` bean of every `WorkflowRegistration` bean. `FlowTester.replay` replays a journal exported
from production through changed code, to show it still matches the runs in flight.
