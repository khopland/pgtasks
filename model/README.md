# Models of claims, fencing, completion and lanes

TLA+ specs of how pgtasks hands tasks to nodes and takes them back, and of what the core-rethink
plan would change. TLC checks each one exhaustively for a tiny cluster, with disruptions (late
heartbeats, failed transactions, rolled-back pushes, deferrals, revives, removals) bounded so
that every behaviour can settle.

| Spec | What it covers |
|---|---|
| [PgTasks.tla](PgTasks.tla) | The claim, the handler's run, the fenced completion, the orphan sweep, a node's heartbeat fence, expiry and requeue, and an operator's revive. Three of the plan's variants are switches on it: the requeue in the claim (B4), complete-and-claim (E1) and the rejected per-claim lease. Each transaction is one atomic step, which today's topic lock justifies. |
| [Lanes.tla](Lanes.tla) | Phase C: `blocked` tasks, `advance_lane`, a claim with no topic lock, and the lane row lock (C4). Its transactions run at READ COMMITTED granularity, statement by statement. Covers all three `SINGULAR_*` orderings, delayed, retrying, suspended and dead-lettered tasks, batches, and E1. |
| [Release.tla](Release.tla) | Phase D's suspend until a key is released: a suspension and a release that commit at the same time. |
| [Coalesce.tla](Coalesce.tla) | Phase D's COALESCE as an `ON CONFLICT DO UPDATE` on a partial unique index, with Postgres's speculative insertion. |
| [Groups.tla](Groups.tla) | A fairness group's `maxActivePerGroup` under concurrent claims, and under E1. |

```sh
model/check.sh                          # every configuration here (CI runs this)
model/check.sh Lanes.cfg                # one
model/check.sh deep/LanesTwoNodes.cfg   # a slower one, not in CI
```

It needs Java 11 or later, and downloads `tla2tools.jar` (1.7.4, checked against its SHA-256)
once into `~/.cache/pgtasks`. CI runs it in the build workflow's `model` job. No configuration
here takes more than about half a minute, and all of them together about two and a half minutes
on a laptop.
[deep/](deep) holds larger runs of the same specs, a minute or more each, for when the specs
change: two nodes with batches of two under lanes, and three disruptions instead of two for B4
and E1.

## What they promise

### PgTasks.tla

| Property | Meaning |
|---|---|
| `NoStaleCompletion` | The store applies a completion, release or sweep only to the claim it was made for. A handler that runs on after its node lost the task can't finish, fail or release the task's next claim, whoever made it; its completion's transaction rolls back, with the tasks it pushed and what it wrote in it. |
| `NoStaleRequeue` | A requeue applies only to the claim it found expired. So an expiry is counted once, for a node that died under that claim, and `DeadAt` counts deaths. |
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

### Lanes.tla

| Property | Meaning |
|---|---|
| `OneActivePerIdentifier`, `OneRunningPerIdentifier` | As in PgTasks.tla. |
| `OneHeadPerLane` | Lanes' own invariant: a lane has at most one task ready or active. |
| `I4` | An identifier's tasks start in id order, except where `Ordering`'s table lets a later task pass an earlier one (delayed, suspended, or dead-lettered under plain SINGULAR). Checked when a claim takes a task (no earlier task holds it back in what the claim reads) and when a push commits (no later task was taken before it). |
| `LaneAtRest` | While no transaction is changing a lane, the lane is as `advance_lane` would leave it: nothing waits that nobody will make ready. A violation is a lost wake-up. |
| `NoDeadlock` | No lane-changing transactions wait for each other in a cycle (Postgres would abort one with 40P01). Within one lane TLC's own deadlock check covers this too. |
| `EventuallySettled` | Every task pushed finishes or is dead-lettered, or under ON_FAILURE and UNTIL_SUCCESS waits behind a dead letter. |

A push's tasks exist only if it commits (the plan's I5): `PushRollback` drops the push's rows and
everything its `advance_lane` wrote, and the properties above hold across it.

### Release.tla, Coalesce.tla, Groups.tla

| Property | Meaning |
|---|---|
| `NoLostRelease` | Once every transaction is over, no task stays suspended if a release committed after its handler decided to suspend: nothing would ever wake it. |
| `NoLostUpdate` | Every committed push's payload runs, either itself or a newer payload that overwrote it. |
| `NoUniqueViolation` | No transaction fails on the coalescing index: no task's way back to waiting meets a newer task there. |
| `OneInIndex` | What the unique index enforces: at most one task of the identifier is in it. |
| `EventuallySettled` | (Coalesce) every task finishes. |
| `CapHeld` | A group never has more than `maxActivePerGroup` tasks active. |

## Configurations

Each says on its `\* expect:` line what TLC must find, and on a `\* module:` line which module
it checks (`MCPgTasks` if it has none).

### PgTasks.tla

| Configuration | Checks | Expects |
|---|---|---|
| `PgTasks.cfg` | The protocol as it is, `SINGULAR_BY_IDENTIFIER`: every property | pass |
| `Fifo.cfg` | `FIFO`, one identifier, so tasks run side by side; two disruptions | pass |
| `OnFailure.cfg` | `SINGULAR_BY_IDENTIFIER_ON_FAILURE`; safety only, since a dead letter holds the rest back | pass |
| `LateHandlers.cfg` | Nodes expired while their handlers run: what the store guarantees on its own | pass |
| `LateHandlersOverlap.cfg` | The same: two runs of one task at once | `OneRunningPerTask` violated |
| `AttemptFence.cfg` | Completions fenced by node and attempt, as before schema 3 | `NoStaleCompletion` violated |
| `ClaimRequeue.cfg` | B4: no leader; every claim requeues expired nodes' tasks, re-checking the claim number it read | pass |
| `ClaimRequeueUnfenced.cfg` | B4 re-checking only that the task is active on a node it found expired | `NoStaleRequeue` violated |
| `CompleteAndClaim.cfg` | E1: a completion claims the node's next task in its own transaction, unless the node has fenced itself | pass |
| `CompleteAndClaimUnfenced.cfg` | E1 without the fence check | `OneRunningPerTask` violated |
| `AbandonedHandler.cfg` | Today's design: handlers ignore cancellation, an abandoned handler keeps its claims, no heartbeat goes late | pass |
| `Lease.cfg` | The same with the rejected per-claim lease | `OneRunningPerTask` violated |
| `deep/ClaimRequeue3.cfg`, `deep/CompleteAndClaim3.cfg` | `ClaimRequeue.cfg` and `CompleteAndClaim.cfg` with three disruptions (about a minute each) | pass |

### Lanes.tla

Three producers push one task each to one identifier, the first with a delay. One node claims
one task at a time, and handlers may also defer (later), suspend, fail into a retry or a dead
letter. A housekeeper promotes, resumes, revives and removes tasks. Unless a row says otherwise,
every lane-changing transaction locks the lane row first, a push draws its id under that lock,
and `advance_lane` locks the lane's ready task before it reads.

| Configuration | Checks | Expects |
|---|---|---|
| `Lanes.cfg` | Lanes with the locks they need, `SINGULAR_BY_IDENTIFIER` | pass |
| `LanesOnFailure.cfg`, `LanesUntilSuccess.cfg` | The same under the other two `SINGULAR_*` orderings | pass |
| `LanesCompleteAndClaim.cfg` | E1 under lanes: a completion claims up to two tasks after its `advance_lane` | pass |
| `LanesNoDemote.cfg` | `advance_lane` never blocks a ready task again, and takes no head lock: everything but I4 | pass |
| `LanesNoDemoteOrder.cfg` | The same, checking I4 | `I4` violated |
| `LanesNoLaneLock.cfg` | No lane lock at all | `OneActivePerIdentifier` violated |
| `LanesPushLockOnly.cfg` | The lane lock at push only (C4 as written), two tasks | `LaneAtRest` violated |
| `LanesNoHeadLock.cfg` | The lane lock everywhere, but `advance_lane` reads without locking the ready task | `OneActivePerIdentifier` violated |
| `LanesIdsBeforeLock.cfg` | A push draws its id before the lane lock | `I4` violated |
| `LanesCrossedPushes.cfg` | Two application transactions push to two keys in opposite orders | `NoDeadlock` violated |
| `deep/LanesTwoNodes.cfg` | `LanesCompleteAndClaim.cfg` with two nodes and two disruptions (about a minute, 2.1 M states) | pass |

### Release.tla, Coalesce.tla, Groups.tla

| Configuration | Checks | Expects |
|---|---|---|
| `Release.cfg` | Both sides lock the key's row (an upsert), read after the lock, and a release leaves a latch on the key; two waiters, two releases | pass |
| `ReleaseUpdate.cfg` | The release only updates the suspended tasks | `NoLostRelease` violated |
| `ReleaseMarker.cfg` | A latch, without the key's lock | `NoLostRelease` violated |
| `ReleaseConsume.cfg` | The key's lock and a marker the first later suspension takes | `NoLostRelease` violated |
| `Coalesce.cfg` | The index over tasks that are ready and were never claimed; `SINGULAR`, the requeue in the claim, a node that dies | pass |
| `CoalesceFifo.cfg` | The same under `FIFO` | pass |
| `CoalesceWaitingIndex.cfg` | The index over waiting tasks (ready or retrying) | `NoUniqueViolation` violated |
| `CoalesceStuck.cfg` | The same with the requeue in the claim: liveness only | `EventuallySettled` violated |
| `Groups.cfg` | A group capped at two, two nodes, the count after the group's lock, E1 under the same lock | pass |
| `GroupsCountFirst.cfg` | The count before the lock | `CapHeld` violated |
| `GroupsE1Unlocked.cfg` | E1 counting without the group's lock | `CapHeld` violated |

## The counterexamples

TLC's shortest, in plain steps. `check.sh` prints their actions.

`AttemptFence.cfg` keeps the bug fixed in 6f44d915 found:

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

`ClaimRequeueUnfenced.cfg`, the requeue in the claim as an `UPDATE ... WHERE state = 'active'
AND node_id IN (expired nodes)` would do it:

1. `n1` claims task 1 (claim 1). Its heartbeat goes late; it fences itself, cancels the handler,
   and the store expires it.
2. `n2`'s claim starts its requeue. Its snapshot finds `n1` expired, holding task 1.
3. `n1`'s release commits, the task is promoted, `n1`'s heartbeat gets through, and `n1` claims
   task 1 again: claim 2.
4. `n2`'s requeue locks task 1. EvalPlanQual re-checks the row's own WHERE: active, on `n1`. The
   list of expired nodes is the snapshot's, not re-read. So it requeues claim 2 from under its
   running handler, counting an expiry nobody had. The task can then run twice at once.

Re-checking the claim number read in step 2 makes step 4 match nothing. So does today's `expire`,
which updates `WHERE ctid = ANY(ARRAY(... FOR UPDATE SKIP LOCKED))`: a row changed since the
snapshot has a new ctid. That is load-bearing, and nothing says so.

`CompleteAndClaimUnfenced.cfg`:

1. `n1` claims task 1; task 2 is pushed. `n1`'s heartbeat goes late, and it fences itself,
   cancelling task 1's handler.
2. The release of task 1 commits, and in the same transaction claims task 2. That handler starts
   after the fence, and nothing cancels it.
3. The store expires `n1`, the leader requeues task 2, and `n2` claims it: two runs of task 2.

`Lease.cfg`: `n1` claims task 1, its heartbeat fine. The lease passes while the handler, which
ignores cancellation, still runs; the store requeues the task, and `n2` claims it. Today's
`AbandonedHandler.cfg` keeps the claim with the abandoned handler and passes.

`LanesNoLaneLock.cfg`: two producers push tasks 2 and 3 to an empty lane at once. Each
`advance_lane` sees only its own uncommitted task, and makes it ready. Both commit, and both are
claimed: two active.

`LanesPushLockOnly.cfg`, the lost wake-up:

1. Task 1 is pushed, ready, and claimed.
2. A second push locks the lane, inserts task 2, and its `advance_lane` blocks it behind active
   task 1. It hasn't committed.
3. Task 1's handler succeeds. Its completion, which takes no lane lock, deletes task 1 and runs
   `advance_lane`, which can't see task 2. It makes nothing ready.
4. Both commit. Task 2 is blocked behind nothing, and nothing will make it ready.

`LanesNoHeadLock.cfg`:

1. Task 1 is pushed with a delay (scheduled). Task 2 is pushed and made ready: a delayed task
   doesn't hold it back.
2. `n1`'s claim locks task 2. It hasn't committed.
3. Task 1 comes due. Its promotion locks the lane, and its `advance_lane` reads task 2 as ready,
   so it plans task 1 ready and task 2 blocked (today's order: the earlier task first).
4. `n1`'s claim commits: task 2 is active.
5. The promotion's UPDATE re-checks task 2's row, now active, and leaves it; it makes task 1
   ready, and commits. `n1` claims task 1: two active.

Locking the lane's ready rows (`FOR UPDATE`, waiting) before step 3's read makes the promotion
wait for the claim, and then see task 2 active.

`LanesNoDemoteOrder.cfg`: task 1 is pushed with a delay, task 2 is pushed and made ready. Task 1
comes due; without demotion it queues behind ready task 2. The claim then starts task 2 while
earlier task 1 waits, where today's claim runs task 1 first.

`LanesIdsBeforeLock.cfg`: two pushes draw ids 1 and 2, and the one with id 2 takes the lane lock
first; its task is made ready and claimed. The push with id 1 then blocks its task behind it and
commits: a later id started before an earlier one. That is `Ordering`'s caveat about concurrent
APPEND pushes, which the lane lock removes only if the id is drawn under it.

`LanesCrossedPushes.cfg`: one application transaction pushes to keys a then b, another to b then
a. Each holds its first lane and waits for the other's.

`ReleaseUpdate.cfg`: a handler decides to suspend until key K, and its completion writes the task
suspended. Before it commits, a release of K updates K's suspended tasks: its snapshot doesn't
have this one, so it wakes nothing. Both commit, and the task waits for a release that has
passed. `ReleaseMarker.cfg` is the same race with a released flag on the key: the completion
reads the flag before the release sets it.

`ReleaseConsume.cfg`: two handlers decide to suspend until K. A release, finding nothing
suspended, leaves a marker on K. The first completion takes the marker and its task goes ready;
the second finds none and suspends for good.

`CoalesceWaitingIndex.cfg`: task 1 is pushed and claimed, so it leaves the index over waiting
tasks. A newer push finds the index empty and inserts task 2. Task 1's handler fails, and its
completion, moving it back to retrying, collides with task 2: unique violation (23505), and the
completion rolls back. `CoalesceStuck.cfg`: the node under task 1 dies instead, and the requeue
moving it back collides the same way. With the requeue in the claim, every claim of the topic
rolls back from then on, and nothing in it runs again.

`GroupsCountFirst.cfg`: two claims count the group's active tasks (none) before either holds the
group's lock. The first takes the lock and two tasks, and commits; the second then takes the lock
and a third task, by its old count.

`GroupsE1Unlocked.cfg`: `n1` runs one of the group's tasks. `n2` takes the group's lock, counts
one active, and takes a second (uncommitted). `n1`'s completion deletes its task and counts
without the lock: it sees no task active, so it takes two more. Three are active.

## READ COMMITTED, as Lanes, Release, Coalesce and Groups take it

- A statement reads what is committed when it starts, plus its own transaction's writes.
- Row locks are held to commit. `FOR UPDATE SKIP LOCKED` passes over locked rows; `UPDATE` and
  `FOR UPDATE` wait for them.
- An `UPDATE` (or `FOR UPDATE`) that waited re-checks the locked row's own WHERE against its
  newest version (EvalPlanQual). Subqueries and rows read without a lock keep the statement's
  snapshot. This is what breaks B4's requeue written by id; Postgres 17 does the same.
- A `FOR KEY SHARE` lock on a node row does not conflict with a heartbeat's update, so it can't
  stand in for a re-check. `FOR SHARE` does, but then every requeue waits for heartbeats.
- `ON CONFLICT` on a partial unique index waits for any transaction with an uncommitted
  conflicting entry, then inserts or updates the committed row. Any other insert or update into
  the index raises 23505 if a committed row is there. An update out of the predicate leaves the
  old entry until it commits. Also checked on Postgres 17.
- The claim's WHERE is all on the row itself, and `SKIP LOCKED` never waits, so its pick is one
  step against the newest committed rows. A real claim, with a slightly older snapshot, finds a
  subset of them, which only means it takes fewer.

## Where the tests check the same properties

TLC covers every interleaving of a tiny cluster, at the granularity each spec takes. The tests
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

PgTasks.tla:

| Action | Code |
|---|---|
| `Claim` | `PostgresTaskStore.claim`: `pollSql`/`blockedCondition`, `claimPicked` raising attempt and `claims` |
| `Finish`, `Defer` | The handler's decision in `BatchRun`; `Defer` is `later`, `suspended` or a not-counted failure |
| `Commit` | `TaskStore.complete` (`finishSql`, `wait`), which throws `StaleClaimException` on a miss |
| `CommitFails` | The completion transaction fails; the engine drops the task from `held` |
| `SweepRead`, `SweepRelease` | `TaskEngine.releaseOrphans`: `activeClaims`, then `completeMatching` with `RELEASE` |
| `GoLate`, `Fence`, `Heal` | `Housekeeper.beat` and `watch`, `HeartbeatFence`, `BatchRun.fence` |
| `Expire`, `Requeue` | A node silent for its expiry, and the leader's `requeueExpired` (`expire`, by ctid) |
| `Promote`, `Revive` | `promoteDue`, and `revive` (attempt and expiries back to 0) |
| `RequeueRead`, `RequeueApply` | Plan B4: the claim function's requeue, its snapshot of expired nodes and the locked rows' re-check; the SQL worker's claim in `R__worker.sql` today |
| `CompleteAndClaimStep` | Plan E1: `complete_and_claim` |
| `LeaseExpire` | The per-claim lease the plan rejects |

Each store operation is one atomic step. On Postgres they are single transactions under READ
COMMITTED that lock the rows they change, and `SINGULAR_*` claims of a topic take turns on an
advisory lock, so each one acts on the rows as they are when it locks them.

Lanes.tla, against plan phase C (none of it is built yet):

| Action | Plan |
|---|---|
| `PushLock`, `PushDraw`, `PushInsert`, `PushCommit`, `PushRollback` | A push: the lane row's lock (C4), `nextval`, the insert as `blocked` (or `scheduled`), commit or the application's rollback |
| `AdvanceHead`, `AdvanceRead`, `AdvanceWrite` | `advance_lane` (C2): lock the lane's ready task, read the lane in a fresh statement, update the rows whose target differs |
| `ClaimLock`, `ClaimCommit` | The claim with no topic lock or `NOT EXISTS` (C3): `state = 'ready' ... FOR UPDATE SKIP LOCKED` |
| `Finish`, `DoneBegin` ... `DoneCommit` | The completion (complete, fail, later, suspend), and with `DoneClaim` E1 |
| `HkBegin` ... `HkCommit` | Promotion of due tasks, a resume (an operator's or a release), revive, and a removal (cancel, discard, TTL expiry) |

Release.tla's `LockKey`, `Check` and `Mark` are the key row (`INSERT ... ON CONFLICT DO UPDATE`
to lock it), the completion's read of its released flag, and the release setting it.
Coalesce.tla's `Upsert` is the push's `ON CONFLICT DO UPDATE`; `ClaimRequeue` and
`LeaderRequeue` the requeue (B4's, or the leader's `expire`). Groups.tla's `TryLock` and `Count`
are `pg_try_advisory_xact_lock` on the group and the count of its active tasks in
`groupWalkSql`/`fairPollSql`.

## Left out

- Time. That the fence comes before the expiry (`HeartbeatFence.fenceAfter`'s margin, the JVM's
  clock against the database's) is taken as given, not modelled; so is a lease's length.
- `REPLACE`/`SUPERSEDE`, dedup keys and deadlines. They change only waiting rows, never an active
  one or its claim number. Under lanes they are lane-changing transactions like any other.
- PgTasks.tla's claim takes one task; batches are in Lanes.tla (and `deep/LanesTwoNodes.cfg`)
  only. PgTasks.tla still has no `scheduled` or `suspended` state (an uncounted decision goes
  back as `retrying`); Lanes.tla has both.
- Fencing and expiry under lanes. Lanes.tla takes every completion as its claim's (PgTasks.tla
  checks the fence), and a requeue changes a lane as a failure does.
- The requeue and promotion inside the claim (B4) taking lane locks. Lanes.tla's housekeeper
  promotes; it doesn't model a claim that also promotes.
- Groups with more than one group, and fairness itself: Groups.tla checks only the cap.
- Notifications, a paused topic, run now, unregistering a worker, and changing a topic's
  ordering with a backlog.
- A forgotten node registering again under a new id. It holds no claims when forgotten.
- The housekeeping leader's lease: the leader's requeue may run at any time, by any node.
- Extension data versions, which schema 3 also made a fencing token.
