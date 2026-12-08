# Concepts

## Topics

A topic is a queue of tasks of one payload type, processed by one handler. Refer to it with a
typed `TopicRef`, defined once by the module that owns it:

```java
public static final TopicRef<AssessmentRequest> ASSESSMENT = TopicRef.of("assessment", AssessmentRequest.class);
```

Names use lower-case letters, digits, `.`, `_` and `-`. A topic is a row in `pgtasks.topic`, so
creating one needs no DDL. A topic is created when an engine that registers it starts, or that
declares it with `pushesTo` (see [producers in another service](patterns.md#producers-and-consumers-in-separate-services)).
A push never creates one, so a misspelt topic fails at once. A topic that is no longer needed,
with no unfinished tasks, can be deleted with its history: `engine.admin().deleteTopic(name)`.

Configurers register topics, one per module:

```java
TaskConfigurer notifyTasks = tasks -> tasks
    .defaults(options -> options.concurrency(4))           // this configurer's topics only
    .eachTask(NOTIFY, task -> mailer.send(task.payload()))
    .topic(REMINDERS, new ReminderHandler(), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER))
    .pushesTo(ARCHIVE);                                    // another module's topic: created at start, codec checked
```

All configurers are merged and validated before anything starts, so bean order doesn't matter.
Two configurers registering one topic, an override for a topic nobody defines,
or a payload type without a codec all fail the build with a message that names the module.

## Tasks and identifiers

A task has an identifier: the application's key, such as a person or a tax return. Ordering and
insertion policies work per identifier within a topic. A push can also give a delay or a run
time, a suspension, a priority, a reference for correlation, a dedup key, and headers:

```java
tasks.push(ASSESSMENT, Insertion.SUPERSEDE, Creation.of(returnId, request)
    .withDelay(Duration.ofMinutes(5))
    .withPriority(10)
    .withDedupKey("assess:" + returnId + ":" + version)
    .withHeader("source", "self-service"));
```

Headers are names and values stored with the task and given back on `task.headers()` and
`task.header(name)`. Observers add their own when the task is pushed: the tracer's propagation
headers, and the MDC keys named in `pgtasks.mdc-headers`, such as a correlation id (see
[operations](operations.md#tracing-and-correlation)). A creation's own headers win over theirs. The
reference is one indexed value to look a task up by; headers are context that travels with it.

Header names starting with `pgtasks-` are reserved for pgtasks and its extensions.
These are in use today:

| Header | Set by |
|---|---|
| `pgtasks-awaited` | `Creation.awaited()`: the task's completion sends a message on the engine's `result` channel |
| `pgtasks-table`, `pgtasks-operation` | a `pgtasks.create_trigger` trigger: the table and the operation behind the task |
| `pgtasks-feed-replay` | feeds: the replay that pushed the task again |
| `pgtasks-flow-*` | workflows: a driver task's start, signal and cancel |
| `pgtasks-fanin-barrier`, `pgtasks-fanin-expected`, `pgtasks-fanin-rule` | fan-in: the barrier a child belongs to, how many children it expects, and the rule it is for |

Setting one of these by hand may change how the task is handled, and later releases may add more
with the same prefix, so keep your own headers outside it. Up to 0.4.0, fan-in's headers were named
`pgtasks.fanin.barrier`, `pgtasks.fanin.expected` and `pgtasks.fanin.rule`. Fan-in still reads and
writes those names for now, to get through an upgrade.

The store indexes identifiers, references and dedup keys, so each is at most 2,048 bytes of UTF-8
(`Creation.MAX_KEY_BYTES`); a creation with a longer one fails where it is made. Key a task by a
hash of anything longer.

`withDelay(duration)` waits that long from the push itself, even late in a long transaction (on
Postgres, from the push statement's time, not the transaction's start); `withRunAt(instant)` waits until a moment,
such as the start of the next business day. The run time is compared with the store's clock (the
database's, on Postgres), so nodes with skewed clocks agree on it, and a time that has already
come, the past included, makes the task ready at once. Delay, run time and suspension exclude each
other: each of the three builders replaces the others. Downstream work pushed from a handler
(`work.push`) takes the same creation.

`withTtl(duration)` and `withExpiresAt(instant)` give a task a deadline, for work that is worthless
once it is late, such as a notification about something that has already happened. If no node has
claimed the task by then, by the store's clock, it never runs: the housekeeping leader takes it out
of the queue and it finishes as `expired`, with no attempt taken, through completion hooks and batch
listeners like any other finished task. A ttl counts from the push, like a delay, so a task pushed
with both a delay and a ttl has the ttl minus the delay to start. The deadline only applies until
the task starts: once claimed, it no longer has one, so a task that fails and retries, or ends up a
dead letter, is never expired. Until the sweep reaches it, an expired task is never claimed, and
it doesn't hold back later tasks with its identifier under an ordering. A coalescing push that
updates a waiting task sets its deadline from the new creation. The two builders replace each
other, and combine with a delay, a run time or a suspension; the handler sees the deadline the
task had on `task.expiresAt()`.

`push` returns one `Pushed` per creation: `QUEUED`, `COALESCED` (an existing waiting task for the
same identifier was updated in place by `coalesce` or `merge`), `REDUNDANT` (a later creation in the
same push has the same identifier), `DUPLICATE` (an unfinished task has the dedup key), or `PENDING`
(the in-memory store applies it once the transaction commits).

### Insertion

What a push does to earlier tasks with the same identifier in the topic. A task a worker has
already claimed is never touched.

| Insertion | Earlier tasks waiting to run | Suspended and dead letters | Finished history |
|---|---|---|---|
| `APPEND` (default) | kept | kept | kept |
| `SUPERSEDE` | become redundant | kept | kept |
| `REPLACE` | become redundant | become redundant | marked redundant, outcome kept in `previous_outcome` |

Insertion is a queue-management tool, not a uniqueness guarantee. Use a dedup key for that. A
push also leaves alone an earlier task another transaction holds at that moment, as one being
claimed, promoted, revived or released, rather than wait for it: a claimed task runs, and the
others, held for a few milliseconds, are only missed if they are held right then.

Earlier and later mean task-id order. A push draws its ids before it commits, so two pushes for one
identifier could commit out of id order, and the one that commits first couldn't see the other's
task. So every push but `APPEND` waits per identifier for another uncommitted non-`APPEND` push of
the same identifier to finish, and its ids follow commit order (in read committed transactions,
the Postgres default). `APPEND` waits for nothing, since it is the common, cheapest push, so
concurrent `APPEND` pushes for one identifier may commit out of id order.

A push of more than 256 identifiers waits for its whole topic instead, so that it holds one lock
rather than one per identifier (Postgres has room for only so many locks, shared by every
session): it waits for the topic's other non-`APPEND` pushes in flight, and they for it.

A transaction holds these waits until it commits, and only the identifiers of one call are taken
in a fixed order. If one transaction pushes `a` and then `b` in separate calls while another
pushes `b` and then `a`, each waits for the other, and Postgres aborts one with a deadlock
(SQLState `40P01`). The engine retries its own completions on that, and pushes a completion's
downstream work in topic-name order to make it rare. An application transaction gets the
exception: push several identifiers in one call, or in the same order in every producer, and
retry the transaction on a deadlock.

### Coalescing and merging in place

`SUPERSEDE` leaves a `redundant` row in `pgtasks.task` for every replaced update. For high-churn
entity reconciliation — where an entity may change many times while one task is waiting — use
`tasks.coalesce(...)` or `tasks.merge(...)`:

```java
tasks.coalesce(SYNC, entityId, latestState);

tasks.merge(COUNTERS, Creation.of(entityId, delta), CounterDelta::combine);
```

- Both lock the identifier (in the same sorted order as `SUPERSEDE` / `REPLACE`), then lock the
  latest waiting (`ready`, `scheduled`, or `retrying`) row for `(topic, identifier)` and update it
  in place, returning `Pushed.Status.COALESCED` with that task's id and creating zero `redundant`
  rows.
- `active`, `suspended`, and `dead_letter` rows are never modified. If a worker is already claiming
  or running a task for the identifier, a fresh waiting follow-up row is inserted instead; paired
  with `Ordering.SINGULAR_BY_IDENTIFIER`, it runs right after the active task finishes.
- Updating a `retrying` or `scheduled` task to `ready` resets its error backoff (`failures` and
  `first_failed_at`) while keeping its `attempt`, and wakes workers.
- `merge` decodes the waiting task's payload with the topic's codec inside the caller's transaction,
  applies the `BinaryOperator`, and re-encodes. If the merger throws, nothing is written and the
  transaction rolls back. Repeated identifiers in a single batch call are folded in input order.

### Carrying over the last output

A topic that reconciles state incrementally can opt in to `keepLastOutput(true)` (or
`pgtasks.topics.<topic>.keep-last-output: true`):

```java
tasks.topic(SYNC, batch -> batch.decide(task -> {
    Optional<String> last = task.findPreviousOutput();
    String next = reconcile(task.payload(), last.orElse(null));
    return Decision.success(next);
}), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER).keepLastOutput(true));
```

Each `Decision.success(output)` with a non-null output upserts `(topic_id, identifier, last_output)`
in `pgtasks.identifier_state` in the same completion transaction, so the next task for that
identifier receives it on `task.findPreviousOutput()` even after finished history is purged. To
bound table growth for churned identifiers, configure `lastOutputRetention(Retention)` (or
`pgtasks.topics.<topic>.last-output-retention: 90d`) so housekeeping prunes idle rows automatically,
or prune on demand with `engine.admin().purgeIdentifierState(topic, olderThan)`. Topics with
`keepLastOutput` off (the default) pay no extra write or join.

### Ordering

`FIFO` (default) runs by priority, then by push order, with no per-identifier constraint.
The `SINGULAR_BY_IDENTIFIER*` orderings never run two tasks for one identifier at once, and make
a later task wait for an earlier one:

| The earlier task is… | `SINGULAR_BY_IDENTIFIER` | `…_ON_FAILURE` | `…_UNTIL_SUCCESS` |
|---|---|---|---|
| ready, active, retrying | waits | waits | waits |
| suspended or delayed | runs | runs | waits |
| dead-lettered | runs | waits | waits |
| finished | runs | runs | runs |

"Earlier" is task-id order. When concurrent `APPEND` pushes for one identifier commit out of id
order, the later task may start first; the earlier one then waits until it is done rather than run
beside it. Claims under a `SINGULAR_…` ordering take turns per topic until they commit, so a claim
always sees what the previous one took; `FIFO` claims don't wait for each other.

"Never at once" holds as long as each node's heartbeat gets through. A node silent for the expiry
(10 minutes by default) counts as dead, and other nodes take its tasks over. A node whose heartbeat
is late while it otherwise runs (no free connection in the pool, a long GC or VM pause, the
database out of its reach) fences itself shortly before that: it stops claiming and cancels its
running handlers, whose tasks go back without counting an attempt. A handler that ignores
cancellation can still run beside the task's next run elsewhere. Only the current claim's
completion commits, though: the other one's rolls back, with everything in its transaction (see
[what runs once](patterns.md#what-runs-once-and-what-may-run-twice)). A
[TLA+ model](../model/README.md) of claims, fencing and completion checks both with TLC.

### Groups: fair claiming and per-group caps

Give a task a group, such as its tenant, and a topic shares its workers between the groups that
have work instead of serving one tenant's burst first:

```java
tasks.push(REPORTS, Creation.of(reportId, request).withGroup(tenantId));
```

While no ready task of a topic has a group, claims work exactly as above: priority, then push
order. Once some do, each claim takes its tasks round-robin:

- Tasks without a group form one shared group, which takes part in every claim.
- The groups with ready tasks are visited in order of their names (by code point), starting after
  the one this node's previous claim ended with and wrapping around, so successive claims rotate
  through every tenant. Each group gets an equal share of the batch, and the batch comes in rounds:
  every group's first task, then every group's second, and so on.
- Priority orders tasks within a group, and within a round; it doesn't let one group take
  another's share. A tenant that pushes 100,000 tasks and a tenant that pushes one each get a turn
  in the next claim.
- One claim visits at most four times its batch size of groups. With more groups than that, the
  node claims again at once and goes on from where the last claim stopped, until every group had a
  turn or the batch is full.

`maxActivePerGroup(n)` caps how many tasks of one group run at once, across every node:

```java
.topic(REPORTS, handler, topic -> topic.maxActivePerGroup(4))    // or pgtasks.topics.reports.max-active-per-group=4
```

A claim passes over a group at its cap and takes from the others; the group's next task runs once
one of its active tasks finishes, and that node claims again at once to fill the slot. The cap is
exact, whichever nodes claim at the same time (a capped claim takes a short lock per group on
Postgres). Tasks without a group are never capped. It generalises
`SINGULAR_BY_IDENTIFIER`'s "one at a time" from an identifier to any number for a group, and the
two combine: under a `SINGULAR_*` ordering with a cap, a tenant runs at most `n` tasks at once and
never two for one identifier.

A task keeps its group through retries, a coalescing push (which takes the new creation's group),
a replay and into its history; tasks a handler pushes don't inherit it, so pass it on with
`withGroup(task.findGroup()...)` where a downstream topic should be fair too. A group is at most
2,048 bytes of UTF-8, like an identifier, and never empty. Search a topic's tasks by group with
`TaskQuery.withGroup` and `FinishedQuery.withGroup` or the endpoint's `group=`, and cancel, release
or run one group's tasks now with `{"group": "tenant-a"}`.

## Handlers and decisions

The common case is a `TaskHandler`: it succeeds when it returns and fails when it throws.

```java
tasks.eachTask(NOTIFY, task -> mailer.send(task.payload()));
```

A `BatchHandler` sees the whole batch, for one lookup per batch or for decisions other than
success and failure:

```java
tasks.topic(ASSESSMENT, batch -> {
    Parties parties = register.lookup(batch.payloads());             // once per batch
    return batch.decide(task -> {
        if (!parties.has(task.payload().person())) {
            return Decision.later(Duration.ofHours(1));
        }
        task.push(NOTIFY, task.identifier(), notice(task.payload(), parties));
        return Decision.success();
    });
});
```

`batch.decideConcurrently(n, decider)` decides up to `n` tasks at once on virtual threads, for
deciders that wait on a remote call per task.

| Decision | What happens | Counts an attempt |
|---|---|---|
| `success()`, `success(output)` | Done. Staged downstream work is committed. | — |
| `filtered(reason)` | Done, not needed. Nothing downstream. | — |
| `later(delay)` | Runs again after the delay. | no |
| `suspended()` | Waits, out of the way of later tasks under most orderings, until it is released: by an operator (`admin().release(...)`, the endpoint or the dashboard), or by pushing it again with `REPLACE`. | no |
| `failed(cause)` | Retried with backoff, or dead-lettered when the policy gives up. A cause the policy lists in `notCounting` doesn't count. | yes |
| `failed(cause, atLeast)` | As `failed(cause)`, retried no sooner than `atLeast`: for an upstream's `Retry-After`. | as `failed(cause)` |
| `cancelled(reason)` | Done, as an operator's cancel: not retried, nothing downstream. For a handler that stops on [`cancelRequested()`](#long-running-tasks), or drops a task no one needs any more. | — |

A task keeps the first 65,536 characters of an output or filter reason, and the first 8,000 of a
failure's message (and 4,000 of its stack trace). A task's payload is stored and read whole, a
batch of them at a time, so keep payloads small: put a large document elsewhere and push a
reference to it.

An exception from a decider fails only that task. One from the handler fails the batch. A task
the handler leaves without a decision fails too. A batch that runs past its deadline is cancelled:
with `decide` or `decideConcurrently`, a task decided by then keeps its decision, one whose
decider still runs fails, and one whose decider never started goes back without an attempt. A
handler that runs out of time before any decider starts fails every task.

Downstream work goes through `task.push(...)` on the task, not through `Tasks`. It is committed
together with the task's completion, and only if the task succeeds. A handler that calls
`tasks.push(...)` gets an error saying so, or a warning if it runs in a transaction of its own.

### Long-running tasks

A claim has no lease to renew. A node holds its claims for as long as it heartbeats, so a task can
run for hours without the engine reclaiming it. The only limit is the topic's `batchDeadline`
(5 minutes by default). It cancels a handler that runs past it, as above.

If every batch of a topic needs longer, **raise `batchDeadline`** on the topic. That is the right
fix when runs are long but predictable: a nightly export that takes 40 minutes gets a deadline of
an hour. `task.extendDeadline(atLeast)` is for a run whose length only the handler knows as it
goes, such as an import that finds out how many pages it has, while the deadline still stops a
handler that hangs:

```java
tasks.eachTask(IMPORT, task -> {
    List<Page> pages = source.pages(task.payload());
    for (int i = 0; i < pages.size(); i++) {
        task.extendDeadline(Duration.ofMinutes(2));     // at least 2 more minutes from now
        task.progress((double) i / pages.size(), "page " + (i + 1) + "/" + pages.size());
        if (task.cancelRequested()) {
            return;                                     // recorded as cancelled, not succeeded
        }
        store(pages.get(i));
    }
});
```

- **Deadline.** `extendDeadline` moves the batch's deadline to at least `atLeast` from now, by up
  to 365 days. It never moves the deadline earlier and does nothing once the deadline has passed.
  It returns the new deadline; `task.deadline()` reads it. The deadline belongs to the batch, so
  one task's extension holds the whole batch, which is fine for a long run in a batch of one.
  `batch.extendDeadline(...)` does the same from a handler that works on the whole batch. The
  health indicator counts a claim as stuck only once it is past its extended deadline.
- **Progress.** `task.progress(fraction, message)`, or `task.progress(message)` when there is no
  fraction, reports how far the task has got. The fraction runs from 0 to 1, and the message keeps
  its first 1,000 characters. Reports are cheap: the engine keeps only the latest one for each
  task and writes the reports of every task the node runs at most once a second, in one
  statement. Operators see the progress in `admin().find(id)`, task searches, the endpoint and the
  dashboard while the task is active. A new claim starts without it, and a finished task doesn't
  keep it.
- **Cancellation.** `admin().cancelRunning(topic, ids)` or `cancelRunning(topic, query)` (the
  endpoint's and dashboard's cancel) asks running tasks to stop. The node running a task hears
  this over NOTIFY, or on its next heartbeat if a message is lost. It interrupts the thread that
  decides the task with `decide` or `decideConcurrently`, and `task.cancelRequested()` returns
  true. A task asked to stop finishes as `cancelled` whatever its handler returns, unless it was
  decided before the request reached it; its downstream work is dropped. A handler that ignores
  the request runs on to its end and is still recorded as cancelled. The other tasks of the batch
  keep their own decisions. A handler that works on the whole batch is not interrupted and checks
  `batch.cancelRequested(task)` itself. If the node dies first, the request stays with the task,
  and the next claim cancels it before its handler runs. Completions are fenced as always: a
  cancelled completion from a node that lost its claim is refused like any other.

Workers in other languages ([docs/sql.md](sql.md#workers-in-any-language)) don't report progress
or see requests to stop yet.

## Waiting for a result

`tasks.pushAndAwait(topic, identifier, payload, timeout)` pushes a task in a transaction of its own
and blocks until it finishes on whichever node runs it. It returns the handler's output
(`Decision.success(output)`), or null for no output or a filtered task. A retry, a delay or a
suspension keeps it waiting. A dead letter, a cancel, a discard or an expiry throws
`TaskFailedException`, which carries the task as it ended. A timeout throws `TimeoutException`,
and the task still runs.

```java
String receipt = tasks.pushAndAwait(INVOICES, invoice.id(), invoice, Duration.ofSeconds(30));
```

To push in your own transaction, mark the creation `awaited()` and wait once it has committed.
`tasks.result(id)` returns a future of the task's `TaskView` (outcome, output, error):

```java
Pushed pushed = tasks.push(INVOICES, Insertion.APPEND, Creation.of(invoice.id(), invoice).awaited());
// after the commit:
TaskView done = tasks.result(pushed.id()).get(30, TimeUnit.SECONDS);
```

The completion of an `awaited()` task sends its id on the engine's `result` channel, a `NOTIFY` at
its commit, so a waiter on any node hears at once. Only awaited tasks send it, so other completions
cost nothing extra. Every node also looks at its waiters' tasks on each heartbeat, which catches a
lost message and a task that ends another way: cancelled by an operator, expired, or
dead-lettered after its completion failed. `result(id)` works for a task pushed without
`awaited()` too, and hears of it at the next heartbeat.

Waiting needs the engine running on the node that waits, since that node must listen for results.
A node that only pushes (`prepare()` without `start()`, or the starter's `pgtasks.enabled=false`)
gets an `IllegalStateException`. Don't call it from a handler for a task on its own topic: the wait
holds one of the topic's slots, and the task it waits for may need that slot.

## Retries and dead letters

The topic's `Retry` decides what a counted failure means:

```java
Retry.standard()                                                       // 10 s doubling to 30 min, for 7 days after the first failure
Retry.exponential(Duration.ofSeconds(5), Duration.ofMinutes(10)).giveUpAfter(Duration.ofDays(1))
Retry.standard().attempts(5)                                           // a number of attempts instead of a time budget
Retry.standard().forever()                                             // never gives up
Retry.none()                                                           // dead letter at the first failure
Retry.standard()
    .notCounting(ConnectException.class, SocketTimeoutException.class) // the system's fault: retried, attempt not counted
    .deadLetterAt(ValidationException.class)                           // the task's fault: dead letter at once
```

When the type isn't enough, as with HTTP statuses or SQLStates on one exception class, classify
with a test instead. Types and tests are checked against every exception in the cause chain; the
dead-letter ones go first, and a test that throws counts as not matching:

```java
Retry.standard()
    .deadLetterWhen(e -> e instanceof HttpStatusCodeException http && http.getStatusCode().value() == 400)
    .notCountingWhen(e -> e instanceof HttpStatusCodeException http
        && (http.getStatusCode().value() == 429 || http.getStatusCode().is5xxServerError()))
```

A policy with a test is equal only to itself, or to one with the same test instance, since
lambdas have no value equality; one with types alone is equal to any with the same settings.

An upstream that says when to come back, such as a 429 with `Retry-After`, gets a failure with a
minimum delay. It is a failure like any other: the policy counts it, doesn't, or dead-letters it,
the error is kept on the task and the failures in a row go on, and the retry waits the longer of
the backoff and the delay. Under a time budget, a retry the delay would put past the budget
dead-letters the task.

```java
} catch (HttpClientErrorException.TooManyRequests e) {
    return Decision.failed(e, retryAfter(e));   // with .notCountingWhen(...) above, not counted
}
```

Use `later(delay)` instead to wait without failing: it keeps no error and starts the failures
afresh.

The time budget, and the growing backoff, count from the first of the task's failures in a row. A
run that ends in `later(...)` or `suspended()` didn't fail, so the next failure starts afresh.
Backoffs have 20 % jitter. A payload the codec can't decode is always dead-lettered at once, since
retrying won't change it.

Retries slow a failing topic down, but each task still retries on its own backoff. To stop
claiming from a topic while most of its tasks fail, and probe it with one task at a time, add the
[circuit breaker](extensions.md#the-circuit-breaker).

A dead letter stays in the queue, holding back later tasks under `…_ON_FAILURE` and
`…_UNTIL_SUCCESS`, until an operator revives it (another round of attempts) or discards it
(finished as failed).

A task whose node dies under it is requeued with backoff once the node counts as dead (10
minutes without a heartbeat by default). The third time, it is dead-lettered whatever the
policy says, so a task that crashes the JVM can't take down node after node.

## Searching unfinished tasks

Operators can search a topic's unfinished tasks by identifier, reference, group, state, one header's
value and when they were pushed, a page at a time, lowest id first (`engine.admin().tasks(...)`,
the endpoint and the dashboard; see [operations](operations.md#unfinished-tasks)). A delayed or
retrying task can be run now, with the attempts it took ([operations](operations.md#running-tasks-now)).
A task that should never run can be cancelled: it finishes as `cancelled`. One a node is running is
asked to stop instead ([long-running tasks](#long-running-tasks), [operations](operations.md#cancelling-tasks)).

## Searching finished tasks

A topic's finished history — `succeeded`, `filtered`, `failed`, `redundant`, `cancelled` and `expired` — is
searched separately from the queue, newest completed first by default (or oldest first), paged by
keyset cursor (`(completedAt, id)`), and narrowed by identifier, reference, group, outcome, one header's
value, error, and when tasks were pushed or completed (`engine.admin().finished(...)`, the endpoint
and the dashboard; see [operations](operations.md#finished-tasks)). Retention decides how long each
outcome stays searchable.

## Where settings come from

Each layer overrides the one before it:

1. Built-in defaults: 100 tasks per batch, 2 batches per topic per node, FIFO, the standard
   retry, a 30 minute batch deadline, a 30 s poll as a fallback for notifications. Succeeded
   and cancelled tasks are kept for 30 days; filtered, redundant and expired for 7; failed forever.
2. `TaskGlobals.defaults(...)`, for every topic.
3. A configurer's `defaults(...)`, for its own topics.
4. The topic's own options.
5. Overrides: `pgtasks.topics.<topic>.<setting>` in Spring, or `builder.overrides(map)`. The keys
   are `concurrency`, `batch-size`, `ordering`, `max-active-per-group` (a number, or `unlimited`), `poll-interval`, `batch-deadline`,
   `keep-last-output`, `last-output-retention`, `ephemeral`, `retry.max-attempts`, `retry.give-up-after`,
   `retry.first-backoff`, `retry.max-backoff` and `retain.<outcome>`. Each `retry.*` key changes
   one part of the topic's policy. Keys that contradict each other fail the build:
   `retry.max-attempts` with `retry.give-up-after`, or a first backoff above the max backoff.

`engine.effectiveSettings()`, and the endpoint, show each topic's values and the layer each one
came from.
