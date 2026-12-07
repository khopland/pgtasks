# A model of claims, fencing and completion

[PgTasks.tla](PgTasks.tla) is a TLA+ spec of how pgtasks hands tasks to nodes and takes them
back: the claim, the handler's run, the fenced completion, the orphan sweep, a node's heartbeat
fence, expiry and requeue, and an operator's revive. TLC checks it exhaustively for two nodes and
two tasks, with up to three disruptions (late heartbeats, failed completion transactions,
handlers that don't count their attempt, revives) in any order and at any point.

```sh
model/check.sh                # every configuration
model/check.sh PgTasks.cfg    # one
```

It needs Java 11 or later, and downloads `tla2tools.jar` (1.7.4, checked against its SHA-256)
once into `~/.cache/pgtasks`. CI runs it in the build workflow's `model` job.

## What it promises

| Property | Meaning |
|---|---|
| `NoStaleCompletion` | The store applies a completion, release or sweep only to the claim it was made for. A handler that runs on after its node lost the task can't finish, fail or release the task's next claim, whoever made it; its completion's transaction rolls back, with the tasks it pushed and what it wrote in it. |
| `OneActivePerIdentifier` | Under a `SINGULAR_*` ordering, no two tasks of one identifier are active at once. |
| `RunningHoldsItsClaim` | A running handler's task is still active, on its node, under its claim. |
| `OneRunningPerTask`, `OneRunningPerIdentifier` | No task runs twice at once, and under `SINGULAR_*` no identifier has two tasks running. |
| `AttemptAtMostClaims`, `ClaimsNeverGoDown`, `OneRunPerClaim` | The claim number only goes up, so it never repeats, unlike the attempt. |
| `ActiveIffHeld`, `DoneIsFinal` | The schema's CHECK, and a finished task stays finished. |
| `EventuallySettled` | No task is lost or stuck: each one finishes or is dead-lettered. |

The store enforces most of these on its own. The running ones also need `HandlersStop`: a node
whose heartbeat is late fences itself before the store expires it (the engine checks
`HeartbeatFence` on its own monotonic clock, against a margin below the expiry), and its
handlers honour the cancellation and stop in that time. That is the condition in
[concepts.md](../docs/concepts.md#ordering): "a handler that ignores cancellation can still run
beside the task's next run elsewhere". TLC shows how (`LateHandlersOverlap.cfg`), and that even
then only the current claim's completion commits and every task settles (`LateHandlers.cfg`).

## Configurations

Each says on its `\* expect:` line what TLC must find.

| Configuration | Checks | Expects |
|---|---|---|
| `PgTasks.cfg` | The protocol as it is, `SINGULAR_BY_IDENTIFIER`: every property | pass |
| `Fifo.cfg` | `FIFO`, one identifier, so tasks run side by side; two disruptions | pass |
| `OnFailure.cfg` | `SINGULAR_BY_IDENTIFIER_ON_FAILURE`; safety only, since a dead letter holds the rest back | pass |
| `LateHandlers.cfg` | Nodes expired while their handlers run: what the store guarantees on its own | pass |
| `LateHandlersOverlap.cfg` | The same: two runs of one task at once | `OneRunningPerTask` violated |
| `AttemptFence.cfg` | Completions fenced by node and attempt, as before schema 3 | `NoStaleCompletion` violated |

`AttemptFence.cfg` keeps the bug fixed in 6f44d915 found. TLC's shortest counterexample:

1. `n1` claims task 1: attempt 1, claim 1.
2. `n1`'s heartbeat goes late. It fences itself and cancels the handler, whose release (which
   gives the attempt back) has yet to commit. The store expires `n1`, and the leader requeues
   the task.
3. `n2` claims it (attempt 2, claim 2) and fails it on its last attempt: a dead letter.
4. An operator revives it (attempt 0). `n1`'s heartbeat gets through, and it claims the task
   again: attempt 1, claim 3.
5. `n1`'s release from claim 1 commits now. By node and attempt it matches claim 3, so the task
   goes back to the queue while claim 3's handler runs, and another node can run it beside it.

With the claim number as the fence, step 5 matches nothing and rolls back.

## Where the tests check the same properties

TLC covers every interleaving of a tiny cluster, with each transaction taken as atomic. The tests
cover the real SQL, threads and clocks, on the same properties under the same names, through
`ModelInvariants` (in the engine's test jar):

| Test | What it checks |
|---|---|
| `ChaosTest` (engine, every build) | Samples the queue every 50 ms for `AttemptAtMostClaims` and `OneActivePerIdentifier`, and records every handler run for `OneRunningPerTask` and `OneRunningPerIdentifier`, while nodes are killed, frozen past their expiry or cut off. A SINGULAR freeze tests `HandlersStop` itself: the frozen node's handler must stop before its identifier runs elsewhere. |
| `SoakBenchmark` (the soak workflow) | The same, every second, for hours of kills, freezes, outages and deploys. |
| `CompletionTck` (both stores) | `AttemptFence.cfg`'s counterexample, step by step, must end with the stale release matching nothing. |

Make a frozen handler in `ChaosTest` ignore its cancellation and `ModelInvariants` reports the
overlap `LateHandlersOverlap.cfg` predicts.

## How the model maps to the code

| Action | Code |
|---|---|
| `Claim` | `PostgresTaskStore.claim`: `pollSql`/`blockedCondition`, `claimPicked` raising attempt and `claims` |
| `Finish`, `Defer` | The handler's decision in `BatchRun`; `Defer` is `later`, `suspended` or a not-counted failure |
| `Commit` | `TaskStore.complete` (`finishSql`, `wait`), which throws `StaleClaimException` on a miss |
| `CommitFails` | The completion transaction fails; the engine drops the task from `held` |
| `SweepRead`, `SweepRelease` | `TaskEngine.releaseOrphans`: `activeClaims`, then `completeMatching` with `RELEASE` |
| `GoLate`, `Fence`, `Heal` | `Housekeeper.beat` and `watch`, `HeartbeatFence`, `BatchRun.fence` |
| `Expire`, `Requeue` | A node silent for its expiry, and the leader's `requeueExpired` (`expire`) |
| `Promote`, `Revive` | `promoteDue`, and `revive` (attempt and expiries back to 0) |

Each store operation is one atomic step. On Postgres they are single transactions under READ
COMMITTED that lock the rows they change, and `SINGULAR_*` claims of a topic take turns on an
advisory lock, so each one acts on the rows as they are when it locks them.

## Left out

- Time. That the fence comes before the expiry (`HeartbeatFence.fenceAfter`'s margin, the JVM's
  clock against the database's) is taken as given, not modelled.
- Pushes beyond committing in any order: coalescing, `REPLACE`/`SUPERSEDE`, dedup keys,
  deadlines. They change only waiting rows, never an active one or its claim number.
- Batches: a claim takes one task. The SQL takes several, but holds each back the same way.
- `scheduled` and `suspended` (an uncounted decision goes back as `retrying`), groups and
  `maxActivePerGroup`, a paused topic.
- A forgotten node registering again under a new id. It holds no claims when forgotten.
- The housekeeping leader's lease: the requeue may run at any time, by any node.
- Extension data versions, which schema 3 also made a fencing token.
