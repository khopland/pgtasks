# Patterns

## What runs once, and what may run twice

Pushing is transactional: a task exists if and only if the transaction that pushed it
committed. Processing is at least once. A handler runs, then the engine records the task's
decision in a transaction of its own. If the node dies in between, or the completion fails, the
task runs again. Completions are fenced, so a stale worker can never finish a task that another
node has claimed since. It can still have done the work, though.

So decide, for every effect a handler has, which of these it is:

- **Downstream tasks.** Push them with `task.push(...)`. They are written in the completion's
  transaction, so they exist exactly when the task succeeded.
- **Writes to the same database.** Put them in a `BatchResource`'s `beforeCommit`, which runs
  on the completion's connection, so they commit or roll back with it:

  ```java
  final class Ledger implements BatchResource<List<Entry>> {
      public List<Entry> open(TopicRef<?> topic, List<Task<?>> tasks) {
          return new CopyOnWriteArrayList<>();            // the handler stages entries here
      }

      public void beforeCommit(List<Entry> staged, Decisions decisions, Connection connection) throws SQLException {
          // insert the entries whose task's final decision continues, on this connection
      }
  }

  tasks.topic(ASSESSMENT, batch -> {
      List<Entry> ledger = batch.resource(LEDGER);
      return batch.decide(task -> { ledger.add(entryFor(task)); return Decision.success(); });
  }, options -> options.resources(LEDGER));
  ```

  Every resource first reviews the decisions and may make them stricter (`review`). Only then
  does anything get written, and every resource sees the same final decisions, so nothing is
  written for a task another resource stopped.
- **Calls to other systems.** These can't be rolled back. Make them idempotent with
  `task.idempotencyKey()` (topic and task id), which stays the same across automatic retries.
  `afterCommit` is for wake-ups and other effects after the commit. It is not guaranteed to run:
  if the commit succeeded but its reply was lost, the engine can't tell, so it doesn't run it.

## Fan-out and fan-in

Fan-out is pushing several downstream tasks. For fan-in, push the task that waits for the parts
as an ordinary task, and let its handler check whether every part is done, in the application's
own tables, deciding `later(delay)` until they are:

```java
// The aggregate, pushed with the parts.
task.push(MERGE, invoiceId, request);

// Its handler: done once every line is.
if (!lines.allDone(invoiceId)) {
    return Decision.later(Duration.ofSeconds(5));
}
```

`later()` doesn't use up an attempt. The order-service example ships an order this way once it is
both paid and reserved.

When you want zero polling and know the batch size up front, use the
[`pgtasks-fanin`](extensions.md#fan-in-barriers) extension: tag a fan-out batch with
`FanIn.batch(barrierKey, items, mapper)` (or configure a barrier key extractor in the options of
`FanIn.builder().join(...)`), and `FanIn` counts child completions in `extension_data` and pushes
the join task atomically inside the final child's completion transaction. Its failure policy decides
what a child that is discarded, cancelled or expires does to the barrier.

## Entity reconciliation and debouncing

When many updates can arrive for the same entity (an account, a search index document, an external
sync target) while one sync is already waiting or running, combine `Ordering.SINGULAR_BY_IDENTIFIER`
with `tasks.coalesce(...)` or `tasks.merge(...)` — and `keepLastOutput(true)` if the handler needs
a small checkpoint or ETag from the previous succeeded run:

```java
// Producer (in its own business transaction):
tasks.merge(INDEX_SYNC, Creation.of(entityId, changedFields).withDelay(Duration.ofSeconds(2)),
    FieldSet::union);

// Handler:
tasks.topic(INDEX_SYNC, batch -> batch.decide(task -> {
    String etag = syncExternal(task.identifier(), task.payload(), task.findPreviousOutput().orElse(null));
    return Decision.success(etag);
}), options -> options
    .ordering(Ordering.SINGULAR_BY_IDENTIFIER)
    .keepLastOutput(true));
```

- While a sync is waiting, each new update merges into that single waiting row in place (zero
  `redundant` rows) and resets the debounce delay.
- While a sync is actively running, the first arriving update queues a single follow-up row, and
  every subsequent update during the run merges into that follow-up; it runs as soon as the active
  sync finishes, with the active run's output carried over in `task.findPreviousOutput()`.
- Active claims remain strictly fenced per task, node and claim number, which every claim raises and
  nothing lowers: a stale worker can never
  overwrite or corrupt the follow-up.

## Producers and consumers in separate services

A service that only pushes declares the topics it pushes to, so they exist whichever service is
deployed first, and so its codecs are checked at startup:

```java
TaskConfigurer orderEvents = tasks -> tasks.pushesTo(BillingTopics.INVOICES, ShippingTopics.SHIPMENTS);
```

With Spring, `pgtasks.enabled=false` makes a node only push. It applies the schema and registers its
topics, but claims nothing, runs no housekeeping and doesn't listen for notifications.

## One application, several deployments

Often it is one JAR, deployed several times: an `api` deployment that serves requests and only
pushes, a `worker-fast` deployment for the quick topics, and a `worker-heavy` one, with fewer and
larger pods, for the slow ones. Every deployment registers every topic, so each can push to any
of them and the dashboard shows them all; `pgtasks.processing.*` chooses which topics each one
works on:

```yaml
# api: pushes only
pgtasks.enabled: false

# worker-fast
pgtasks.processing.exclude: [reports.*, video-transcode]

# worker-heavy
pgtasks.processing.include: [reports.*, video-transcode]
pgtasks.topics.video-transcode.concurrency: 2
```

Each entry is a topic's name, or a pattern in which `*` stands for any characters. `include`
processes only the topics it matches; `exclude` leaves out those it matches, and wins over
`include`; with neither, the node processes every topic. An entry that matches no registered
topic fails startup, so a typo doesn't quietly leave a topic unprocessed. Without Spring, the
builder takes the same as `includeTopics(...)` and `excludeTopics(...)`.

A topic a node leaves out stays registered there: it exists in the store, takes pushes, and shows
on the endpoint and the dashboard, as not processed on this node. The node starts no worker for
it, so it claims none of its tasks and isn't woken for it. Everything else runs as on any node:
housekeeping (any node may lead it), extensions' jobs such as recurring schedules, which push to
whatever topic they name, and completion hooks such as fan-in's and the outcome rollup's, which
run in the completion of the node that processed the task. Claim gates (rate limits, circuit
breakers) only act where a topic is claimed. The `tasks` health indicator lists the topics a node
leaves out under `notProcessing`; their backlog doesn't make it unhealthy. Make sure every topic
is processed by some deployment: a topic every deployment excludes collects tasks, which the
queue counts and `pgtasks.queue.oldest.ready` (see [Metrics and alerts](operations.md#metrics-and-alerts)) show.

`pgtasks.enabled=false` and `exclude: ['*']` differ: the first node never starts, so it runs no
housekeeping and listens for nothing; the second starts, runs housekeeping and extensions' jobs,
and processes no topic.
