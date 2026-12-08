# Durable workflows

`pgtasks-flow` runs workflows written as plain Java. A workflow is a method that calls steps,
waits, sends and receives signals, and starts other workflows. Each of these calls is journaled
in Postgres, so a run survives crashes, deploys and restarts. It goes on where it stopped, on
any node, without running again what it already did.

It is **incubating**: the API may still change between minor versions.

```java
static final WorkflowRef<OrderRequest, Receipt> ORDER = WorkflowRef.of("order", OrderRequest.class, Receipt.class);
static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);

class OrderFlow implements Workflow<OrderRequest, Receipt> {
    public Receipt run(Flow flow, OrderRequest order) throws Exception {
        Reservation stock = flow.transact("reserve", tx -> inventory.reserve(tx, order));   // commits with its checkpoint
        flow.onFailure("reserve", () -> inventory.release(order));                           // undone if the run fails later
        Payment payment = flow.call("charge", key -> payments.charge(order, key));           // the same key on every attempt
        flow.onFailure("charge", () -> payments.refund(payment, order.id()));
        if (order.total() > 10_000) {
            Approval approval = flow.await(APPROVAL, Duration.ofDays(3))                       // no thread waits
                .orElseThrow(() -> new IllegalStateException("Nobody approved order " + order.id()));
            flow.step("record approval", () -> orders.approved(order.id(), approval.by()));
        }
        Shipment shipment = flow.child(SHIP, order.id(), new ShipRequest(order));            // another workflow, as a child run
        return new Receipt(stock.id(), payment.id(), shipment.trackingId());
    }
}
```

```java
// In the transaction that saves the order: the run exists if and only if the order commits.
flows.start(ORDER, order.id(), new OrderRequest(order));
// From a controller or a webhook, also in the caller's transaction.
flows.signal(ORDER, order.id(), APPROVAL, new Approval("ana"));
```

## When to use it, and when a task is enough

Use a plain task when the work is one step, or a short chain where each handler pushes the next
task. Use a workflow when the logic has several steps with state between them, waits of minutes
or days, waits for something from outside, compensation when a later step fails, or child
processes whose results it combines. Code like that, written as tasks, turns into state machines
spread over handlers and status columns. As a workflow it stays one method.

A workflow costs more than a task: a row per run, an event per call, and a replay of the journal
on each activation. Thousands of runs a minute are fine (see [the benchmark](benchmarks/2026-12-07-flows.md)).
Hundreds of thousands of short tasks a minute are a job for tasks.

## Setting it up

Add `pgtasks-flow`, and a codec for the inputs, outputs, step results and signals, usually
`pgtasks-jackson`. Encrypting codecs ([`pgtasks-crypto`](encryption.md)) encrypt every one of
them in the journal. With the Spring Boot starter, declare each workflow as a bean. The starter
makes a `Flows` bean of them, and the engine runs it:

```java
@Bean
WorkflowRegistration<OrderRequest, Receipt> orderFlow(Inventory inventory, Payments payments) {
    return Flows.register(ORDER, new OrderFlow(inventory, payments), options -> options.concurrency(16));
}
```

Without Spring, pass the extension to the builder:

```java
Flows flows = Flows.of(Flows.register(ORDER, new OrderFlow(inventory, payments)));
TaskEngine engine = TaskEngine.builder().dataSource(dataSource).codecs(new JacksonPayloadCodecs()).extension(flows).build().start();
```

On Postgres the flow tables (`flow_run`, `flow_event`, `flow_signal`, `flow_state`) are applied
next to the engine's, in its schema, with the store's schema mode. Their history is in
`flow_schema_history`.

## How it works

Each workflow has a topic, `flow.<name>`, with one driver task per run. The run's key is the
task's identifier, and the topic is ordered `SINGULAR_BY_IDENTIFIER`, so one node at a time works
on a run, while the engine spreads runs over the nodes. The topic shows on the dashboard and in
the metrics like any other. Its concurrency, rate limits and pause work the same way.

A driver task runs one **activation** of its run:

1. The activation raises the run's activation number, its fence, and loads its journal.
2. It calls the workflow method from the top. Every `Flow` call the journal already has returns
   what it returned the first time, without doing anything: the code is **replayed**.
3. At the first call the journal doesn't have, the work is done and its result journaled: a
   **checkpoint**. Each checkpoint is written only while the fence is still this activation's,
   so a node that lost its claim writes nothing more.
4. The activation ends when the method returns (the run is `COMPLETED`), throws (`FAILED`, after
   compensations), or reaches a wait (`WAITING`). A wait for a time leaves the driver task
   scheduled for it. A wait for a signal ends the task, and the signal pushes a new one.

If a node dies mid-activation, the driver task is claimed again, the journal replays, and the run
continues from its last checkpoint.

## What each call does

| Call | Runs | Journaled |
|---|---|---|
| `step(name, () -> ...)` | At least once: again if the node dies before the checkpoint commits | Its result, once |
| `call(name, key -> ...)` | As `step`, with an idempotency key that is the same on every attempt (`<workflow>/<key>/<seq>`) | Its result, once |
| `transact(name, tx -> ...)` | On the checkpoint's connection, in its transaction: what it writes commits exactly once, with the checkpoint | Its result, once |
| `sleep(duration)`, `sleepUntil(instant)` | Ends the activation until then | When it wakes |
| `await(signal)`, `await(signal, timeout)` | Takes the oldest signal of that name, or waits for one; empty on timeout | The signal or the timeout |
| `now()`, `uuid()`, `random()` | Read the clock or a random source the first time | The value, so replay sees the same one |
| `startChild(ref, key, input)`, `child(...)` | Starts another workflow's run in the checkpoint's transaction; `child` waits for its output | The start, and its outcome |
| `all(branches)`, `any(branches)` | Runs branches in parallel on virtual threads; `any` stops the others when one returns | Each branch's calls under its own seqs; `any`'s winner |
| `onFailure(name, step)` | Registers a compensation, run as the step `undo <name>` if the workflow fails or is cancelled | The registration |
| `version(changeId, min, current)` | Which branch of changed code this run takes | The version |
| `publish(key, value)` | Keeps a value that `RunHandle.query(key, type)` reads | The publication |
| `continueAsNew(input)` | Starts the run over with an empty journal and this input | — |

A step that throws is tried again by its `StepOptions`: 3 attempts, 1 s backoff doubling to 5 s,
unless set (`StepOptions.once()`, `.attempts(n)`, `.backoff(first, max)`, `.retryOn(test)`). A
backoff of more than 5 s ends the activation and the run waits for the next attempt, holding no
thread. After the last attempt the failure is journaled, and the step throws
`StepFailedException` into the workflow, which may catch it.

## Guarantees

| | Guarantee |
|---|---|
| Starting | A run is stored if and only if the transaction that starts it commits. Starting a key that has a run returns that run. |
| Progress | A run goes on until it completes, fails, is cancelled or terminated, or gets stuck. Activations that fail on the store are retried forever; the journal makes each resume. |
| Steps | `step` and `call` run at least once and are journaled once: after a crash between the work and its checkpoint, the work runs again. Use `call`'s key at the other end to deduplicate. |
| `transact` | Exactly once: its writes commit in the checkpoint's transaction, fenced, or not at all. |
| Fencing | Only the newest activation of a run writes: an activation on a node that was paused past its claim writes nothing more, and its step results are thrown away. |
| Signals | Stored in the sender's transaction, consumed once, oldest first, in the transaction that journals them. A dedup key makes a redelivered signal count once. Signals sent before the run waits are kept. |
| Waits | No thread or claim is held. A timer wakes the run once it is due, never before. |
| Cancellation | The next call that would do new work throws `CancelledException`; compensations run; the run ends `CANCELLED`. A step running when the cancel comes finishes. |
| Children | A child starts if and only if its parent's checkpoint commits. A finished child tells its parent; a parent that fails or is cancelled cancels its unfinished children. |

What it doesn't guarantee: that a `step` or `call` runs once, that a run takes any particular
node, or the order in which different runs progress.

## Determinism: the rules for workflow code

Replay works when the code makes the same calls, in the same order, with the same names, every
time it runs for a run. So:

- **Do** your I/O, reads of the database, partner calls and anything else that can change in
  steps. Pass what you need between steps as their results.
- **Do** branch and loop on step results, signal payloads, the input and `version(...)`.
- **Do** use `flow.now()`, `flow.uuid()` and `flow.random()` for time, ids and chance.
- **Don't** read `Instant.now()`, `UUID.randomUUID()`, `Math.random()`, a static or a mutable
  field, environment variables or configuration in the workflow body, outside a step.
- **Don't** let threads you start yourself use the `Flow`: use `all` and `any`.
- **Don't** catch `Throwable` or `Error` around flow calls. The activation ends by throwing an
  `Error` at a wait; if you swallow it, the run notices at the next call and stops anyway.
- **Don't** rename a step, reorder calls, or add or remove a call before a point where runs are
  waiting, without `version(...)`.

Code that no longer matches a run's journal gets the run `STUCK`. The run's
`NonDeterminismException` names both sides, what the journal has and what the code did, and the
driver task is dead-lettered. Nothing is lost: deploy code that matches, then Retry the run.

## Changing workflows with runs in flight

Runs started by old code are replayed by new code. Edits are safe or need a version:

| Edit | Safe? |
|---|---|
| A change inside a step's body | Safe: replay doesn't run it. Runs past the step keep the old result. |
| A step, wait or child added after every point where runs are waiting | Safe |
| A new workflow, or a new signal | Safe |
| A step added, removed or reordered before a wait | Needs `version` |
| A step renamed | Needs `version` (the name is part of the journal) |
| A step's result type changed | Safe if the codec reads old results into the new type; otherwise needs `version` |

```java
int v = flow.version("fraud-check", Flow.DEFAULT_VERSION, 1);
if (v >= 1) {
    flow.step("fraud check", () -> fraud.check(order));
}
```

A run that reaches `version` for the first time journals `current`, and takes the new branch
every time after. A run that passed that point before the call existed gets `DEFAULT_VERSION`
(0). Once no run is older, raise `minSupported` and delete the old branch. With
`WorkflowRegistration.Options.version(n)` and `minRunVersion(n)`, a node leaves runs older than
it can replay waiting, and another node, one that still has their code, takes them.

Before deploying, replay runs in flight through the new code in a test. Export them with
`Flows.run(id)` and `Flows.journal(id)` (records, to keep as JSON), then:

```java
try (FlowTester flows = FlowTester.of(Flows.of(Flows.register(ORDER, new OrderFlow(...))), engine -> engine.codecs(codecs))) {
    for (Exported run : exportedRuns) {
        flows.replay(ORDER, run.view(), run.journal());   // throws AssertionError if the code no longer matches
    }
}
```

## Waiting, signals, cancellation and deadlines

`sleep`, `sleepUntil` and `await` end the activation; the run is `WAITING` and holds nothing.
`RunView.waitingFor()` says what for and `wakeAt()` until when. `signal(workflow, key, signal,
payload[, dedupKey])` joins the caller's transaction like `start`, and so do `on(connection)` and
`independently()`. A signal to a run that is busy is seen by the activation running it, or the
next.

`cancel(workflow, key, reason)` stops a run at its next call that would do new work: it throws
`CancelledException`, which the workflow may catch to clean up, but its next call throws it
again. Compensations then run, and the run ends `CANCELLED`. A workflow's `deadline` (in its
options) cancels a run that is still unfinished that long after it started. Waits wake at the
deadline at the latest.

## Composing workflows

- **Children.** `startChild` returns a `ChildHandle`, whose `result()` waits for the child's
  output and throws `ChildFailedException` if it failed. `child` is both in one. The child's key
  is yours to choose, so a retried parent finds the same child.
- **Parallel branches.** `all(List.of(() -> ..., () -> ...))` returns every branch's result, in
  order, and throws the first failure. `any` returns the first to finish and stops the others at
  their next call. Each branch journals under its own seq, so replay doesn't depend on which
  finished first.
- **Sagas.** `onFailure(name, step)` after a step registers how to undo it. When the workflow
  throws or is cancelled, the run is `COMPENSATING` and the compensations run, last registered
  first, as steps (`undo <name>`, with their own `StepOptions`, and no cancel can stop them).
  Then the run is `FAILED` or `CANCELLED`. A compensation that fails after its retries leaves the
  run `COMPENSATION_FAILED`, for an operator to Retry, Skip or Terminate.
- **Long-lived runs.** A journal holds at most `Flow.MAX_JOURNAL` (10,000) events, with a
  warning at 80 %. A run that loops forever, such as a subscription that renews monthly, calls
  `continueAsNew(nextInput)` to start over with an empty journal. It keeps its key, signals and
  published values, and `RunView.generation()` counts the restarts.
- **Queries.** `publish(key, value)` keeps the latest value under the key, and
  `RunHandle.query(key, type)` reads it from anywhere, such as a progress bar.

## Testing

`FlowTester` runs workflows in an engine on the in-memory store, with a manual clock:

```java
try (FlowTester flows = FlowTester.of(Flows.of(Flows.register(ORDER, new OrderFlow(fakes))), engine -> engine.codecs(new JacksonPayloadCodecs()))) {
    RunView run = flows.run(ORDER, "o-1", bigOrder);            // runs until it waits
    assertThat(run.status()).isEqualTo(RunStatus.WAITING);
    flows.signal(ORDER, "o-1", APPROVAL, new Approval("ana"));
    assertThat(flows.view(flows.flows().handle(ORDER, "o-1")).output()).isEqualTo(...);
    flows.advance(Duration.ofDays(3));                         // past timers and timeouts
    assertThat(flows.crashAfterEachStep(ORDER, smallOrder)).isPositive();
}
```

- `run` goes as far as the run can now, `runToEnd` jumps the clock past every timer, and
  `advance` moves the clock and runs what came due.
- `crashAfterEachStep` runs the workflow once, then once per checkpoint, crashing right after it,
  and checks every run ends the same. It catches code that isn't replay-safe.
- `replay` checks a journal from production against changed code, as above.
- `journal(run)` and `steps(run)` show what a run did.

The flow tests on Postgres in this repository run the same scenarios on both stores with
`@EveryStore`.

## Operating workflows

Runs are in two views in the endpoint and the dashboard: `flows` (runs by status, and how runs
finished over the last 24 hours) and `flow-runs` (with Signal, Cancel, Terminate, Retry and Skip
compensation). Each run has a page of its own on the dashboard, found by its id or as
`<workflow>/<key>`: its journal as a timeline, its input, output and error, and its driver tasks.
`FlowMetrics` adds metrics, and the alert rules cover runs that need
an operator. Finished runs are deleted after `flow.retention` (30 days). See
[Operations: Workflows](operations.md#workflows).

## Compared with other engines

- **Temporal** runs workflows on a server cluster of its own, with its own storage, and SDKs in
  many languages. It scales further and has more features (schedules, search attributes, update
  handlers, worker versioning). `pgtasks-flow` is a library on the Postgres you already run: a run
  starts in your transaction, `transact` steps commit with your data, and there is nothing else
  to deploy.
- **DBOS** is the closest in spirit: durable workflows as a library, checkpointed in Postgres.
  `pgtasks-flow` adds the queue underneath (per-key ordering, rate limits, the dashboard, dead
  letters) and fenced checkpoints against nodes that lost their claim.
- **Restate** is a server that sits in front of your services and journals their calls. It
  suits polyglot services; `pgtasks-flow` suits a Java application on Postgres.

The [choosing guide](choosing.md#compared-with-other-tools) compares pgtasks as a whole.
