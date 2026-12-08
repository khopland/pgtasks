-------------------------------- MODULE Lanes --------------------------------
(***************************************************************************)
(* Lanes, the core-rethink plan's phase C. Under a SINGULAR_* ordering     *)
(* only the head of an identifier's lane is ready; its other waiting tasks *)
(* are blocked, outside the ready index, and the claim takes ready tasks   *)
(* as a FIFO claim does: no topic lock, no NOT EXISTS. One function,       *)
(* advance_lane, makes the first task that may run ready and the others    *)
(* blocked, by Ordering's table, and every transaction that changes what   *)
(* holds an identifier back calls it.                                      *)
(*                                                                         *)
(* PgTasks.tla takes each transaction as one atomic step, which the topic  *)
(* lock justifies there. Without it, this spec runs transactions at        *)
(* Postgres's READ COMMITTED granularity:                                  *)
(*  - A transaction's writes are invisible to others until it commits.     *)
(*    queue is the committed version of each row; next is the version the *)
(*    transaction holding the row's lock has written, which its own later  *)
(*    statements see.                                                      *)
(*  - A statement reads a snapshot: what is committed when it starts, and  *)
(*    its own transaction's writes. AdvanceRead is one such read.          *)
(*  - A row lock is held until commit or rollback. FOR UPDATE SKIP LOCKED  *)
(*    passes over rows another transaction holds; UPDATE and FOR UPDATE    *)
(*    wait for them: the step is disabled until the holder ends.           *)
(*  - A row that an UPDATE locks has its own WHERE re-checked against its  *)
(*    newest version (EvalPlanQual), as AdvanceWrite and the Own steps do; *)
(*    what the statement decided from other rows is not re-checked.        *)
(*  - The claim's WHERE is all on the row itself (state = 'ready'), and    *)
(*    SKIP LOCKED never waits, so its pick-and-lock is one step against    *)
(*    the newest committed versions. A real claim, whose snapshot is a     *)
(*    little older, finds a subset of these rows; that only takes fewer.   *)
(*                                                                         *)
(* Transactions: producers (an application transaction pushing one or     *)
(* more tasks), each node's claim and its completion, which run apart, and *)
(* a housekeeper standing for the promotion of due tasks, an operator's    *)
(* or a release's resume of a suspended task, a revive, and a removal      *)
(* (cancel, discard, TTL expiry). Every one but the claim is a             *)
(* lane-changing transaction: [lane lock] own change [head lock] read,     *)
(* write, commit.                                                          *)
(*                                                                         *)
(* Fencing, node expiry and the orphan sweep are PgTasks.tla's and are     *)
(* left out: here every completion is its claim's. A requeue changes a     *)
(* lane as a failure does (active to retrying or dead letter), so Fail     *)
(* covers it.                                                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
    Tasks,            \* task names; the ids they get are drawn as their pushes run
    Identifier,       \* [Tasks -> identifiers]
    Producers,        \* application transactions that push
    Pushes,           \* [Producers -> Seq(Tasks)]: each producer's pushes, in order, in one transaction
    Delayed,          \* tasks pushed with a delay: scheduled
    Nodes,            \* node names (strings); each has a claim and a completion transaction
    Batch,            \* the most tasks one claim takes
    Ordering,         \* a SINGULAR_* ordering
    LaneLock,         \* which transactions lock the lane row first: "none", "push" or "all"
    LockHead,         \* advance_lane locks the lane's ready task before it reads
    Demote,           \* advance_lane may block a ready task for an earlier one that came back (today's order)
    IdsUnderLock,     \* a push draws its id after it holds the lane lock
    CompleteAndClaim, \* a completion claims the next tasks in its own transaction (plan E1)
    MaxAttempts,      \* the retry policy's attempts
    MaxDisruptions    \* later and suspended decisions, revives, removals and rolled-back pushes

ASSUME
    /\ Tasks \subseteq Nat \ {0}
    /\ Identifier \in [Tasks -> STRING]
    /\ Nodes \subseteq STRING
    /\ Producers \subseteq STRING
    /\ Pushes \in [Producers -> Seq(Tasks)]
    /\ Delayed \subseteq Tasks
    /\ Batch \in Nat \ {0}
    /\ Ordering \in {"SINGULAR_BY_IDENTIFIER", "SINGULAR_BY_IDENTIFIER_ON_FAILURE", "SINGULAR_BY_IDENTIFIER_UNTIL_SUCCESS"}
    /\ LaneLock \in {"none", "push", "all"}
    /\ LockHead \in BOOLEAN
    /\ Demote \in BOOLEAN
    /\ IdsUnderLock \in BOOLEAN
    /\ CompleteAndClaim \in BOOLEAN
    /\ MaxAttempts \in Nat \ {0}
    /\ MaxDisruptions \in Nat

NoTx == "-"

\* A node's completion transaction, apart from its claim.
Completer(n) == n \o "/done"
Completers == {Completer(n) : n \in Nodes}
Housekeeper == "hk"
Tx == Producers \cup Nodes \cup Completers \cup {Housekeeper}

Lanes == {Identifier[t] : t \in Tasks}

States == {"none", "ready", "blocked", "active", "retrying", "scheduled", "suspended", "dead_letter", "done"}

Row == [state : States, attempt : 0..MaxAttempts]

Run == [task : Tasks, node : Nodes, attempt : 0..MaxAttempts, phase : {"running", "decided"},
        outcome : {"none", "succeeded", "retrying", "dead_letter", "later", "suspended"}]
NoRun == [task |-> 0, node |-> "-", attempt |-> 0, phase |-> "running", outcome |-> "none"]

Chore == [kind : {"none", "promote", "resume", "revive", "remove"}, task : Tasks \cup {0}, from : States]
NoChore == [kind |-> "none", task |-> 0, from |-> "none"]

VARIABLES
    queue,        \* [Tasks -> Row]: the committed version; "none" until its push commits
    lock,         \* [Tasks -> Tx \cup {NoTx}]: who holds the row's lock
    next,         \* [Tasks -> Row]: what the lock's holder wrote; the committed version when nobody holds it
    lane,         \* [Lanes -> Tx \cup {NoTx}]: who holds the lane row's lock
    id,           \* [Tasks -> Nat]: the id the task's push drew; 0 before
    nextId,       \* pgtasks.task_id_seq
    pc,           \* [Tx -> step]
    pos,          \* [Producers -> Nat]: which push a producer is at
    doing,        \* [Nodes -> Run \cup {NoRun}]: the run a node's completion transaction completes
    chore,        \* the housekeeper's current transition
    plan,         \* [Tx -> [Tasks -> target]]: what advance_lane decided from its read
    claiming,     \* [Tx -> SUBSET Tasks]: what a claim, or a completion that claims (E1), has locked
    runs,         \* the handler runs
    started,      \* ghost: tasks claimed at least once
    disorder,     \* ghost: I4's violations, <<earlier, later>>
    disruptions

vars == <<queue, lock, next, lane, id, nextId, pc, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

-----------------------------------------------------------------------------
(* Ordering's table                                                        *)

Runnable == {"ready", "blocked"}

\* The states of an earlier task that hold a later one back. An active task holds back every
\* other task of its identifier, earlier or later.
Holding ==
    CASE Ordering = "SINGULAR_BY_IDENTIFIER" -> {"ready", "blocked", "retrying"}
      [] Ordering = "SINGULAR_BY_IDENTIFIER_ON_FAILURE" -> {"ready", "blocked", "retrying", "dead_letter"}
      [] OTHER -> {"ready", "blocked", "retrying", "dead_letter", "scheduled", "suspended"}

\* A transaction's view: its own writes, and otherwise what is committed.
View(x) == [u \in Tasks |-> IF lock[u] = x THEN next[u] ELSE queue[u]]

InLane(V, k) == {u \in Tasks : Identifier[u] = k /\ V[u].state \notin {"none", "done"}}

\* The task that may run, by a view of the lane, or 0: none while one is active, else the first
\* that holds back the ones after it, if it can run.
LaneHead(V, k) ==
    LET L == InLane(V, k)
        H == {u \in L : V[u].state \in Holding}
    IN IF (\E u \in L : V[u].state = "active") \/ H = {} THEN 0
       ELSE LET h == CHOOSE u \in H : \A v \in H : id[u] <= id[v]
            IN IF V[h].state \in Runnable THEN h ELSE 0

\* advance_lane: the head ready and the others blocked. Without Demote, a lane that has a task
\* ready or active is left as it is: a task that comes back from a delay, a suspension or a dead
\* letter queues behind the ready one, even if it is earlier.
Targets(V, k) ==
    LET keep == ~Demote /\ \E u \in InLane(V, k) : V[u].state \in {"ready", "active"}
        h == LaneHead(V, k)
    IN [u \in Tasks |->
          IF Identifier[u] # k \/ V[u].state \notin Runnable \/ keep THEN "keep"
          ELSE IF u = h THEN "ready" ELSE "blocked"]

NoPlan == [u \in Tasks |-> "keep"]

-----------------------------------------------------------------------------
(* Locks and commits                                                       *)

\* Whether a transaction of this kind locks the lane row before it changes the lane.
TakesLane(x) ==
    CASE LaneLock = "all" -> TRUE
      [] LaneLock = "push" -> x \in Producers
      [] OTHER -> FALSE

Free(x, u) == lock[u] \in {NoTx, x}

Cur(p) == Pushes[p][pos[p]]

\* The lane a lane-changing transaction works on now, and every lane it has touched.
LaneOf(x) ==
    IF x \in Producers THEN Identifier[Cur(x)]
    ELSE IF x = Housekeeper THEN Identifier[chore.task]
    ELSE Identifier[doing[CHOOSE n \in Nodes : Completer(n) = x].task]

Touches(x) ==
    IF x \in Producers THEN {Identifier[Pushes[x][i]] : i \in 1..pos[x]} ELSE {LaneOf(x)}

AdvanceStart == IF LockHead THEN "head" ELSE "read"

FirstPushStep == IF IdsUnderLock THEN "lock" ELSE "draw"

\* Commit: the rows x holds take the versions it wrote, and its locks go.
CommitRows(x) ==
    /\ queue' = [u \in Tasks |-> IF lock[u] = x THEN next[u] ELSE queue[u]]
    /\ lock' = [u \in Tasks |-> IF lock[u] = x THEN NoTx ELSE lock[u]]
    /\ lane' = [k \in Lanes |-> IF lane[k] = x THEN NoTx ELSE lane[k]]

\* I4's check when a claim takes tasks: an earlier task of the identifier that holds them back
\* in what the claim reads. That is where the claim decides; a task that comes to hold them back
\* in a transaction that commits before the claim does is concurrent with it, as today.
StartsOutOfOrder(ts, q) ==
    {<<b, t>> \in Tasks \X ts : Identifier[b] = Identifier[t] /\ b # t /\ id[b] < id[t] /\ q[b].state \in Holding}

\* ...and when a push commits: a later task of the identifier has already started.
PushedOutOfOrder(bs, q) ==
    {<<b, t>> \in bs \X started : Identifier[b] = Identifier[t] /\ id[t] > id[b] /\ q[b].state \in Holding}

NewRuns(x, n) == {[task |-> t, node |-> n, attempt |-> next[t].attempt, phase |-> "running", outcome |-> "none"] : t \in claiming[x]}

-----------------------------------------------------------------------------
(* advance_lane, in any lane-changing transaction x                        *)

ReadyIn(k) == {u \in Tasks : Identifier[u] = k /\ queue[u].state = "ready"}

\* SELECT ... WHERE state = 'ready' FOR UPDATE: waits for a claim that holds the head.
AdvanceHead(x) ==
    LET R == ReadyIn(LaneOf(x)) IN
    /\ pc[x] = "head"
    /\ \A u \in R : Free(x, u)
    /\ lock' = [u \in Tasks |-> IF u \in R THEN x ELSE lock[u]]
    /\ pc' = [pc EXCEPT ![x] = "read"]
    /\ UNCHANGED <<queue, next, lane, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* A fresh statement reads the lane and decides.
AdvanceRead(x) ==
    /\ pc[x] = "read"
    /\ plan' = [plan EXCEPT ![x] = Targets(View(x), LaneOf(x))]
    /\ pc' = [pc EXCEPT ![x] = "write"]
    /\ UNCHANGED <<queue, lock, next, lane, id, nextId, pos, doing, chore, claiming, runs, started, disorder, disruptions>>

\* UPDATE ... SET state = target WHERE state IN ('ready', 'blocked') AND state <> target: waits
\* for the rows it changes, and re-checks each against its newest version.
Writes(x) == {u \in Tasks : plan[x][u] \in Runnable /\ View(x)[u].state \in Runnable /\ View(x)[u].state # plan[x][u]}

AdvanceWrite(x) ==
    LET W == Writes(x) IN
    /\ pc[x] = "write"
    /\ \A u \in W : Free(x, u)
    /\ lock' = [u \in Tasks |-> IF u \in W THEN x ELSE lock[u]]
    /\ next' = [u \in Tasks |-> IF u \in W THEN [View(x)[u] EXCEPT !.state = plan[x][u]] ELSE next[u]]
    /\ plan' = [plan EXCEPT ![x] = NoPlan]
    /\ IF x \in Producers /\ pos[x] < Len(Pushes[x])
         THEN /\ pos' = [pos EXCEPT ![x] = @ + 1]
              /\ pc' = [pc EXCEPT ![x] = FirstPushStep]
         ELSE /\ pos' = pos
              /\ pc' = [pc EXCEPT ![x] = IF x \in Completers /\ CompleteAndClaim THEN "claim" ELSE "commit"]
    /\ UNCHANGED <<queue, lane, id, nextId, doing, chore, claiming, runs, started, disorder, disruptions>>

-----------------------------------------------------------------------------
(* Producers                                                               *)

\* The lane row's lock (C4), if this design takes one at push.
PushLock(p) ==
    LET k == Identifier[Cur(p)] IN
    /\ pc[p] = "lock"
    /\ TakesLane(p) => lane[k] \in {NoTx, p}
    /\ lane' = IF TakesLane(p) THEN [lane EXCEPT ![k] = p] ELSE lane
    /\ pc' = [pc EXCEPT ![p] = IF IdsUnderLock THEN "draw" ELSE "insert"]
    /\ UNCHANGED <<queue, lock, next, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* nextval('pgtasks.task_id_seq').
PushDraw(p) ==
    /\ pc[p] = "draw"
    /\ id' = [id EXCEPT ![Cur(p)] = nextId + 1]
    /\ nextId' = nextId + 1
    /\ pc' = [pc EXCEPT ![p] = IF IdsUnderLock THEN "insert" ELSE "lock"]
    /\ UNCHANGED <<queue, lock, next, lane, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* The insert, blocked (or scheduled, if delayed) until advance_lane says otherwise.
PushInsert(p) ==
    LET t == Cur(p) IN
    /\ pc[p] = "insert"
    /\ lock' = [lock EXCEPT ![t] = p]
    /\ next' = [next EXCEPT ![t] = [state |-> IF t \in Delayed THEN "scheduled" ELSE "blocked", attempt |-> 0]]
    /\ pc' = [pc EXCEPT ![p] = AdvanceStart]
    /\ UNCHANGED <<queue, lane, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

PushCommit(p) ==
    LET pushed == {u \in Tasks : lock[u] = p /\ queue[u].state = "none"} IN
    /\ pc[p] = "commit"
    /\ CommitRows(p)
    /\ disorder' = disorder \cup PushedOutOfOrder(pushed, queue')
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ UNCHANGED <<next, id, nextId, pos, doing, chore, plan, claiming, runs, started, disruptions>>

\* The application rolls its transaction back: its tasks never exist.
PushRollback(p) ==
    /\ disruptions < MaxDisruptions
    /\ pc[p] \notin {"done"}
    /\ lock' = [u \in Tasks |-> IF lock[u] = p THEN NoTx ELSE lock[u]]
    /\ next' = [u \in Tasks |-> IF lock[u] = p THEN queue[u] ELSE next[u]]
    /\ lane' = [k \in Lanes |-> IF lane[k] = p THEN NoTx ELSE lane[k]]
    /\ plan' = [plan EXCEPT ![p] = NoPlan]
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<queue, id, nextId, pos, doing, chore, claiming, runs, started, disorder>>

-----------------------------------------------------------------------------
(* Claims and handlers                                                     *)

\* SELECT ... WHERE state = 'ready' ... FOR UPDATE SKIP LOCKED, and the update to active.
ClaimLock(n, t) ==
    /\ pc[n] \in {"idle", "claiming"}
    /\ Cardinality(claiming[n]) < Batch
    /\ queue[t].state = "ready"
    /\ lock[t] = NoTx
    /\ lock' = [lock EXCEPT ![t] = n]
    /\ next' = [next EXCEPT ![t] = [state |-> "active", attempt |-> queue[t].attempt + 1]]
    /\ claiming' = [claiming EXCEPT ![n] = @ \cup {t}]
    /\ started' = started \cup {t}
    /\ disorder' = disorder \cup StartsOutOfOrder({t}, queue)
    /\ pc' = [pc EXCEPT ![n] = "claiming"]
    /\ UNCHANGED <<queue, lane, id, nextId, pos, doing, chore, plan, runs, disruptions>>

ClaimCommit(n) ==
    /\ pc[n] = "claiming"
    /\ CommitRows(n)
    /\ runs' = runs \cup NewRuns(n, n)
    /\ claiming' = [claiming EXCEPT ![n] = {}]
    /\ pc' = [pc EXCEPT ![n] = "idle"]
    /\ UNCHANGED <<next, id, nextId, pos, doing, chore, plan, started, disorder, disruptions>>

\* The handler returns. Later and suspended are disruptions: a handler could return them forever.
Finish ==
    \E r \in runs :
        /\ r.phase = "running"
        /\ \E o \in {"succeeded", IF r.attempt >= MaxAttempts THEN "dead_letter" ELSE "retrying"}
                    \cup (IF disruptions < MaxDisruptions THEN {"later", "suspended"} ELSE {}) :
             /\ runs' = (runs \ {r}) \cup {[r EXCEPT !.phase = "decided", !.outcome = o]}
             /\ disruptions' = IF o \in {"later", "suspended"} THEN disruptions + 1 ELSE disruptions
        /\ UNCHANGED <<queue, lock, next, lane, id, nextId, pc, pos, doing, chore, plan, claiming, started, disorder>>

-----------------------------------------------------------------------------
(* Completions                                                             *)

Resolved(row, outcome) ==
    CASE outcome = "succeeded" -> [row EXCEPT !.state = "done"]
      [] outcome = "later" -> [row EXCEPT !.state = "scheduled", !.attempt = @ - 1]
      [] outcome = "suspended" -> [row EXCEPT !.state = "suspended", !.attempt = @ - 1]
      [] OTHER -> [row EXCEPT !.state = outcome]

DoneBegin(n) ==
    LET x == Completer(n) IN
    /\ pc[x] = "idle"
    /\ \E r \in runs :
         /\ r.node = n /\ r.phase = "decided"
         /\ doing' = [doing EXCEPT ![n] = r]
    /\ pc' = [pc EXCEPT ![x] = IF TakesLane(x) THEN "lock" ELSE "own"]
    /\ UNCHANGED <<queue, lock, next, lane, id, nextId, pos, chore, plan, claiming, runs, started, disorder, disruptions>>

DoneLock(n) ==
    LET x == Completer(n) IN
    /\ pc[x] = "lock"
    /\ lane[LaneOf(x)] \in {NoTx, x}
    /\ lane' = [lane EXCEPT ![LaneOf(x)] = x]
    /\ pc' = [pc EXCEPT ![x] = "own"]
    /\ UNCHANGED <<queue, lock, next, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* The completion's own row: deleted, or back to waiting.
DoneOwn(n) ==
    LET x == Completer(n)
        t == doing[n].task IN
    /\ pc[x] = "own"
    /\ Free(x, t)
    /\ lock' = [lock EXCEPT ![t] = x]
    /\ next' = [next EXCEPT ![t] = Resolved(View(x)[t], doing[n].outcome)]
    /\ pc' = [pc EXCEPT ![x] = AdvanceStart]
    /\ UNCHANGED <<queue, lane, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* E1: the completion's transaction claims too, after advance_lane, and sees its own writes.
DoneClaim(n, t) ==
    LET x == Completer(n) IN
    /\ pc[x] = "claim"
    /\ Cardinality(claiming[x]) < Batch
    /\ View(x)[t].state = "ready"
    /\ Free(x, t)
    /\ lock' = [lock EXCEPT ![t] = x]
    /\ next' = [next EXCEPT ![t] = [View(x)[t] EXCEPT !.state = "active", !.attempt = @ + 1]]
    /\ claiming' = [claiming EXCEPT ![x] = @ \cup {t}]
    /\ started' = started \cup {t}
    /\ disorder' = disorder \cup StartsOutOfOrder({t}, View(x))
    /\ UNCHANGED <<queue, lane, id, nextId, pc, pos, doing, chore, plan, runs, disruptions>>

DoneCommit(n) ==
    LET x == Completer(n) IN
    /\ pc[x] \in {"claim", "commit"}
    /\ CommitRows(x)
    /\ runs' = (runs \ {doing[n]}) \cup NewRuns(x, n)
    /\ claiming' = [claiming EXCEPT ![x] = {}]
    /\ doing' = [doing EXCEPT ![n] = NoRun]
    /\ pc' = [pc EXCEPT ![x] = "idle"]
    /\ UNCHANGED <<next, id, nextId, pos, chore, plan, started, disorder, disruptions>>

-----------------------------------------------------------------------------
(* The housekeeper, an operator, a release                                  *)

\* What each transition starts from, and whether it is a disruption.
ChoreFrom(kind) ==
    CASE kind = "promote" -> {"scheduled", "retrying"}
      [] kind = "resume" -> {"suspended"}
      [] kind = "revive" -> {"dead_letter"}
      [] OTHER -> {"ready", "blocked", "scheduled", "retrying", "suspended", "dead_letter"}

Disrupts(kind) == kind \in {"revive", "remove"}

HkBegin(kind, t) ==
    /\ pc[Housekeeper] = "idle"
    /\ queue[t].state \in ChoreFrom(kind)
    /\ Disrupts(kind) => disruptions < MaxDisruptions
    /\ chore' = [kind |-> kind, task |-> t, from |-> queue[t].state]
    /\ disruptions' = IF Disrupts(kind) THEN disruptions + 1 ELSE disruptions
    /\ pc' = [pc EXCEPT ![Housekeeper] = IF TakesLane(Housekeeper) THEN "lock" ELSE "own"]
    /\ UNCHANGED <<queue, lock, next, lane, id, nextId, pos, doing, plan, claiming, runs, started, disorder>>

HkLock ==
    LET x == Housekeeper IN
    /\ pc[x] = "lock"
    /\ lane[LaneOf(x)] \in {NoTx, x}
    /\ lane' = [lane EXCEPT ![LaneOf(x)] = x]
    /\ pc' = [pc EXCEPT ![x] = "own"]
    /\ UNCHANGED <<queue, lock, next, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

\* UPDATE ... WHERE task_id = t AND state = <from>: re-checked against the newest version, and a
\* no-op if the task moved on meanwhile (a claim took the ready task this removal meant).
HkOwn ==
    LET x == Housekeeper
        t == chore.task
        row == View(x)[t] IN
    /\ pc[x] = "own"
    /\ Free(x, t)
    /\ IF row.state = chore.from
         THEN /\ lock' = [lock EXCEPT ![t] = x]
              /\ next' = [next EXCEPT ![t] =
                            IF chore.kind = "remove" THEN [row EXCEPT !.state = "done"]
                            ELSE IF chore.kind = "revive" THEN [state |-> "blocked", attempt |-> 0]
                            ELSE [row EXCEPT !.state = "blocked"]]
              /\ pc' = [pc EXCEPT ![x] = AdvanceStart]
         ELSE /\ UNCHANGED <<lock, next>>
              /\ pc' = [pc EXCEPT ![x] = "commit"]
    /\ UNCHANGED <<queue, lane, id, nextId, pos, doing, chore, plan, claiming, runs, started, disorder, disruptions>>

HkCommit ==
    LET x == Housekeeper IN
    /\ pc[x] = "commit"
    /\ CommitRows(x)
    /\ chore' = NoChore
    /\ pc' = [pc EXCEPT ![x] = "idle"]
    /\ UNCHANGED <<next, id, nextId, pos, doing, plan, claiming, runs, started, disorder, disruptions>>

-----------------------------------------------------------------------------

Init ==
    /\ queue = [t \in Tasks |-> [state |-> "none", attempt |-> 0]]
    /\ lock = [t \in Tasks |-> NoTx]
    /\ next = queue
    /\ lane = [k \in Lanes |-> NoTx]
    /\ id = [t \in Tasks |-> 0]
    /\ nextId = 0
    /\ pc = [x \in Tx |-> IF x \in Producers THEN FirstPushStep ELSE "idle"]
    /\ pos = [p \in Producers |-> 1]
    /\ doing = [n \in Nodes |-> NoRun]
    /\ chore = NoChore
    /\ plan = [x \in Tx |-> NoPlan]
    /\ claiming = [x \in Tx |-> {}]
    /\ runs = {}
    /\ started = {}
    /\ disorder = {}
    /\ disruptions = 0

\* Under ON_FAILURE and UNTIL_SUCCESS a dead letter holds later tasks back until it is revived.
HeldBack(t) ==
    /\ queue[t].state = "blocked"
    /\ "dead_letter" \in Holding
    /\ \E b \in Tasks : Identifier[b] = Identifier[t] /\ id[b] < id[t] /\ queue[b].state = "dead_letter"

Settled ==
    /\ \A p \in Producers : pc[p] = "done"
    /\ \A t \in Tasks : queue[t].state \in {"none", "done", "dead_letter"} \/ HeldBack(t)

\* Nothing left to do. Not a deadlock.
Idle ==
    /\ Settled
    /\ \A x \in Tx \ Producers : pc[x] = "idle"
    /\ UNCHANGED vars

Changers == Producers \cup Completers \cup {Housekeeper}

ProducerStep(p) ==
    \/ PushLock(p) \/ PushDraw(p) \/ PushInsert(p)
    \/ AdvanceHead(p) \/ AdvanceRead(p) \/ AdvanceWrite(p)
    \/ PushCommit(p)

CompleterStep(n) ==
    \/ DoneBegin(n) \/ DoneLock(n) \/ DoneOwn(n)
    \/ AdvanceHead(Completer(n)) \/ AdvanceRead(Completer(n)) \/ AdvanceWrite(Completer(n))
    \/ (\E t \in Tasks : DoneClaim(n, t))
    \/ DoneCommit(n)

HkStep ==
    \/ HkLock \/ HkOwn
    \/ AdvanceHead(Housekeeper) \/ AdvanceRead(Housekeeper) \/ AdvanceWrite(Housekeeper)
    \/ HkCommit

\* One action per line, so each step of a counterexample is named after its action.
Next ==
    \/ \E p \in Producers : PushLock(p)
    \/ \E p \in Producers : PushDraw(p)
    \/ \E p \in Producers : PushInsert(p)
    \/ \E p \in Producers : PushCommit(p)
    \/ \E p \in Producers : PushRollback(p)
    \/ \E x \in Changers : AdvanceHead(x)
    \/ \E x \in Changers : AdvanceRead(x)
    \/ \E x \in Changers : AdvanceWrite(x)
    \/ \E n \in Nodes, t \in Tasks : ClaimLock(n, t)
    \/ \E n \in Nodes : ClaimCommit(n)
    \/ Finish
    \/ \E n \in Nodes : DoneBegin(n)
    \/ \E n \in Nodes : DoneLock(n)
    \/ \E n \in Nodes : DoneOwn(n)
    \/ \E n \in Nodes, t \in Tasks : DoneClaim(n, t)
    \/ \E n \in Nodes : DoneCommit(n)
    \/ \E k \in {"promote", "resume", "revive", "remove"}, t \in Tasks : HkBegin(k, t)
    \/ HkLock
    \/ HkOwn
    \/ HkCommit
    \/ Idle

\* Disruptions aren't fair. Everything else eventually happens, a suspended task's release
\* included.
Fairness ==
    /\ \A p \in Producers : WF_vars(ProducerStep(p))
    /\ \A n \in Nodes : WF_vars(\E t \in Tasks : ClaimLock(n, t)) /\ WF_vars(ClaimCommit(n))
    /\ \A n \in Nodes : WF_vars(CompleterStep(n))
    /\ WF_vars(Finish)
    /\ WF_vars(\E k \in {"promote", "resume"}, t \in Tasks : HkBegin(k, t))
    /\ WF_vars(HkStep)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* What lanes must keep                                                    *)

TypeOK ==
    /\ queue \in [Tasks -> Row]
    /\ lock \in [Tasks -> Tx \cup {NoTx}]
    /\ next \in [Tasks -> Row]
    /\ lane \in [Lanes -> Tx \cup {NoTx}]
    /\ \A u \in Tasks : lock[u] = NoTx => next[u] = queue[u]
    /\ runs \subseteq Run
    /\ disruptions \in 0..MaxDisruptions

\* No two tasks of one identifier active at once.
OneActivePerIdentifier ==
    \A t1, t2 \in Tasks : t1 # t2 /\ Identifier[t1] = Identifier[t2] =>
        ~(queue[t1].state = "active" /\ queue[t2].state = "active")

\* No two handlers of one identifier running at once.
OneRunningPerIdentifier ==
    \A r1, r2 \in runs : r1.phase = "running" /\ r2.phase = "running" /\ Identifier[r1.task] = Identifier[r2.task] => r1 = r2

\* Lanes' own invariant: a lane has at most one task ready or active.
OneHeadPerLane ==
    \A t1, t2 \in Tasks : t1 # t2 /\ Identifier[t1] = Identifier[t2] =>
        ~(queue[t1].state \in {"ready", "active"} /\ queue[t2].state \in {"ready", "active"})

\* I4: an identifier's tasks start in id order, except where Ordering's table lets a later task
\* pass an earlier one (delayed, suspended or dead-lettered). Checked when a claim takes a task
\* (no earlier task holds it back in what the claim reads) and when a push commits (no later
\* task was taken before it).
I4 == disorder = {}

\* While no transaction is changing a lane, it is as advance_lane would leave it: nothing waits
\* to run that nobody will make ready. Its violation is a lost wake-up.
LaneAtRest ==
    \A k \in Lanes :
        (~\E x \in Changers : pc[x] \notin {"idle", "done"} /\ k \in Touches(x)) =>
            \A u \in InLane(queue, k) : Targets(queue, k)[u] \in {"keep", queue[u].state}

\* No transactions waiting for each other in a cycle (Postgres would abort one: 40P01).
WaitsOn(x) ==
    CASE pc[x] = "lock" /\ TakesLane(x) -> {lane[LaneOf(x)]} \ {NoTx, x}
      [] pc[x] = "own" /\ x \in Completers -> {lock[doing[CHOOSE n \in Nodes : Completer(n) = x].task]} \ {NoTx, x}
      [] pc[x] = "own" /\ x = Housekeeper -> {lock[chore.task]} \ {NoTx, x}
      [] pc[x] = "head" -> {lock[u] : u \in ReadyIn(LaneOf(x))} \ {NoTx, x}
      [] pc[x] = "write" -> {lock[u] : u \in Writes(x)} \ {NoTx, x}
      [] OTHER -> {}

NoDeadlock == ~\E S \in SUBSET Changers : S # {} /\ \A x \in S : WaitsOn(x) \cap S # {}

\* Every task pushed finishes or is dead-lettered (or waits behind a dead letter that holds it).
EventuallySettled == <>[]Settled

=============================================================================
