------------------------------- MODULE PgTasks -------------------------------
(***************************************************************************)
(* How pgtasks claims, fences and completes tasks across nodes.            *)
(*                                                                         *)
(* The store is pgtasks.queue: one row per unfinished task, with its       *)
(* state, the node that holds it while active, its attempt and its claim   *)
(* number (queue.claims). Each store operation is one transaction, and     *)
(* the model takes each as one atomic step: the claim, a completion, the   *)
(* orphan sweep's release, the leader's requeue of an expired node's       *)
(* tasks, a revive. On Postgres they run under READ COMMITTED with row     *)
(* locks, and SINGULAR claims of a topic take turns on an advisory lock,   *)
(* so each one acts on the rows as they are when it locks them.            *)
(*                                                                         *)
(* A node is the engine on one JVM. Its handlers run between the claim     *)
(* and the completion, outside any transaction: a run is the model's       *)
(* record of one handler running one claim. The orphan sweep reads the     *)
(* node's active claims in one transaction and releases the ones it isn't  *)
(* running in a later one, so it is two steps here, with anything allowed  *)
(* in between.                                                             *)
(*                                                                         *)
(* Time is left out. A node's heartbeat either gets through or is late.    *)
(* A late node fences itself (it stops claiming and cancels its handlers)  *)
(* before the store expires it, which lets the housekeeping leader         *)
(* requeue its tasks: the engine checks the fence on its own monotonic     *)
(* clock, against a margin below the expiry, so a node the store has       *)
(* expired never claims. HandlersStop says the cancelled handlers stop     *)
(* before the expiry too. With it off they run on, as a handler that       *)
(* ignores cancellation does.                                              *)
(*                                                                         *)
(* Disruptions (a late heartbeat, a completion transaction that fails, a   *)
(* handler that gives its task back without counting the attempt, an       *)
(* operator's revive) are bounded by MaxDisruptions, which keeps the       *)
(* state space finite and lets every behaviour settle. DisruptionKinds     *)
(* says which may happen at all.                                           *)
(*                                                                         *)
(* Three variants come from the core-rethink plan, off by default:         *)
(*  - RequeueBy = "claim" (B4): no leader requeues; every claim first      *)
(*    requeues the tasks of expired nodes. That is two steps here, since   *)
(*    under READ COMMITTED the statement reads which nodes are expired in  *)
(*    its snapshot, then locks each task and re-checks only the task's own *)
(*    row (EvalPlanQual). RequeueFence makes it re-check the claim number  *)
(*    it read, too.                                                        *)
(*  - CompleteAndClaim (E1): a completion claims the node's next task in   *)
(*    its own transaction, if the node hasn't fenced itself ("fenced"), or *)
(*    whether or not it has ("unfenced").                                  *)
(*  - Lease: the rejected per-claim lease; a task whose lease passed is    *)
(*    requeued whatever its node's heartbeat says.                         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Nodes,          \* the nodes running the topic
    NoNode,         \* queue.node_id of a task that isn't active
    Tasks,          \* task ids, which are push order: a lower id was pushed earlier
    Identifier,     \* [Tasks -> identifiers]
    Ordering,       \* the topic's ordering
    MaxAttempts,    \* the retry policy's attempts
    DeadAt,         \* expiries before a task is dead-lettered (pgtasks: 3)
    MaxDisruptions, \* how many disruptions a behaviour may have
    FenceByClaim,   \* completions match the claim number (schema 3), or else node and attempt (before)
    HandlersStop,   \* a fenced node's handlers honour the cancellation, and stop before it expires
    DisruptionKinds, \* which disruptions may happen: "late", "commit_fails", "defer", "revive", "lease"
    RequeueBy,      \* who requeues expired nodes' tasks: "leader" (today) or "claim" (plan B4)
    RequeueFence,   \* a claim's requeue re-checks the claim number it read
    CompleteAndClaim \* E1: "off", "fenced" (skipped while the node is fenced) or "unfenced"

ASSUME
    /\ NoNode \notin Nodes
    /\ Tasks \subseteq Nat
    /\ Identifier \in [Tasks -> STRING]
    /\ Ordering \in {"FIFO", "SINGULAR_BY_IDENTIFIER", "SINGULAR_BY_IDENTIFIER_ON_FAILURE"}
    /\ MaxAttempts \in Nat \ {0}
    /\ DeadAt \in Nat \ {0}
    /\ MaxDisruptions \in Nat
    /\ FenceByClaim \in BOOLEAN
    /\ HandlersStop \in BOOLEAN
    /\ DisruptionKinds \subseteq {"late", "commit_fails", "defer", "revive", "lease"}
    /\ RequeueBy \in {"leader", "claim"}
    /\ RequeueFence \in BOOLEAN
    /\ CompleteAndClaim \in {"off", "fenced", "unfenced"}

VARIABLES
    queue,       \* [Tasks -> Row]: pgtasks.queue, and "done" once a task left it finished
    runs,        \* the handler runs: claims that nodes are processing (the engine's held map)
    late,        \* [Nodes -> BOOLEAN]: the node's heartbeat isn't getting through
    fenced,      \* [Nodes -> BOOLEAN]: the node fenced itself: it doesn't claim
    expired,     \* [Nodes -> BOOLEAN]: the node has been silent for its expiry
    swept,       \* [Nodes -> set of claims]: what the orphan sweep read, to release next
    stale,       \* ghost: completions the store applied to a claim other than their own
    requeuing,   \* [Nodes -> [nodes, claims]]: what a claim's requeue read: the expired nodes, their tasks' claims
    staleRequeues, \* ghost: requeues applied to a claim other than the one they read as expired
    disruptions  \* how many disruptions so far

vars == <<queue, runs, late, fenced, expired, swept, stale, requeuing, staleRequeues, disruptions>>

States == {"unpushed", "ready", "retrying", "active", "dead_letter", "done"}

Row == [state : States, node : Nodes \cup {NoNode}, attempt : Nat, claims : Nat, expiries : Nat]

\* How a run ends: what its completion makes of the task.
Outcomes == {"succeeded", "retrying", "dead_letter", "released"}

Run == [task : Tasks, node : Nodes, attempt : Nat, claim : Nat,
        phase : {"running", "decided"}, outcome : Outcomes \cup {"none"}]

ActiveClaim == [task : Tasks, attempt : Nat, claim : Nat]

ExpiredClaim == [task : Tasks, claim : Nat]

NoRequeue == [nodes |-> {}, claims |-> {}]

-----------------------------------------------------------------------------
(* The store's rules                                                       *)

\* The states of an earlier task of the same identifier that hold a task back.
Blocking ==
    CASE Ordering = "SINGULAR_BY_IDENTIFIER" -> {"ready", "retrying"}
      [] Ordering = "SINGULAR_BY_IDENTIFIER_ON_FAILURE" -> {"ready", "retrying", "dead_letter"}
      [] OTHER -> {}

\* The claim's WHERE clause on rows q: ready, and under a SINGULAR ordering, no task of its
\* identifier active and none earlier waiting (PostgresTaskStore.blockedCondition).
ClaimableIn(q, t) ==
    /\ q[t].state = "ready"
    /\ Ordering # "FIFO" =>
         \A b \in Tasks \ {t} :
             Identifier[b] = Identifier[t] =>
                 /\ q[b].state # "active"
                 /\ b < t => q[b].state \notin Blocking

Claimable(t) == ClaimableIn(queue, t)

May(kind) == kind \in DisruptionKinds /\ disruptions < MaxDisruptions

\* Whether a completion, release or sweep of node n's claim matches task t's row: the fence.
Matches(n, t, attempt, claim) ==
    /\ queue[t].state = "active"
    /\ queue[t].node = n
    /\ IF FenceByClaim THEN queue[t].claims = claim ELSE queue[t].attempt = attempt

\* What a matching completion makes of the row. One that doesn't count the attempt (later,
\* suspended, a not-counted failure, a release) gives the attempt back and waits to be promoted.
Resolved(row, outcome) ==
    CASE outcome = "succeeded" -> [row EXCEPT !.state = "done", !.node = NoNode]
      [] outcome = "released" -> [row EXCEPT !.state = "retrying", !.node = NoNode, !.attempt = @ - 1]
      [] OTHER -> [row EXCEPT !.state = outcome, !.node = NoNode]

\* The ghost record of a completion applied to task t for claim, if it isn't t's current claim.
StaleIf(t, claim) ==
    IF queue[t].claims = claim THEN {} ELSE {[task |-> t, claim |-> claim, current |-> queue[t].claims]}

Held(n, t) == \E r \in runs : r.node = n /\ r.task = t

Running(n) == {r \in runs : r.node = n /\ r.phase = "running"}

-----------------------------------------------------------------------------
(* Tasks                                                                   *)

Init ==
    /\ queue = [t \in Tasks |-> [state |-> "unpushed", node |-> NoNode, attempt |-> 0, claims |-> 0, expiries |-> 0]]
    /\ runs = {}
    /\ late = [n \in Nodes |-> FALSE]
    /\ fenced = [n \in Nodes |-> FALSE]
    /\ expired = [n \in Nodes |-> FALSE]
    /\ swept = [n \in Nodes |-> {}]
    /\ stale = {}
    /\ requeuing = [n \in Nodes |-> NoRequeue]
    /\ staleRequeues = {}
    /\ disruptions = 0

\* Pushes commit in any order, whatever their ids.
Push(t) ==
    /\ queue[t].state = "unpushed"
    /\ queue' = [queue EXCEPT ![t].state = "ready"]
    /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* promoteDue: a retry whose time has come.
Promote(t) ==
    /\ queue[t].state = "retrying"
    /\ queue' = [queue EXCEPT ![t].state = "ready"]
    /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* An operator revives a dead letter: its attempts and expiries start over (revive).
Revive(t) ==
    /\ May("revive")
    /\ queue[t].state = "dead_letter"
    /\ queue' = [queue EXCEPT ![t].state = "ready", ![t].attempt = 0, ![t].expiries = 0]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, requeuing, staleRequeues>>

-----------------------------------------------------------------------------
(* Claims and completions                                                  *)

\* A node that hasn't fenced itself claims a task: attempt and claim number go up, and a
\* handler starts on it (claimPicked, then the node holds it).
Claim(n, t) ==
    /\ ~fenced[n]
    /\ Claimable(t)
    /\ queue' = [queue EXCEPT ![t].state = "active", ![t].node = n,
                              ![t].attempt = @ + 1, ![t].claims = @ + 1]
    /\ runs' = runs \cup {[task |-> t, node |-> n, attempt |-> queue[t].attempt + 1,
                           claim |-> queue[t].claims + 1, phase |-> "running", outcome |-> "none"]}
    /\ UNCHANGED <<late, fenced, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* The handler returns. A claim past the policy's attempts isn't run, only dead-lettered.
Finish ==
    \E r \in runs :
        /\ r.phase = "running"
        /\ \E outcome \in IF r.attempt > MaxAttempts THEN {"dead_letter"}
                          ELSE {"succeeded", IF r.attempt >= MaxAttempts THEN "dead_letter" ELSE "retrying"} :
             runs' = (runs \ {r}) \cup {[r EXCEPT !.phase = "decided", !.outcome = outcome]}
        /\ UNCHANGED <<queue, late, fenced, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* The handler returns a decision that doesn't count the attempt (later, suspended, a
\* not-counted failure). A disruption, since a handler could otherwise do it forever.
Defer ==
    \E r \in runs :
        /\ May("defer")
        /\ r.phase = "running"
        /\ runs' = (runs \ {r}) \cup {[r EXCEPT !.phase = "decided", !.outcome = "released"]}
        /\ disruptions' = disruptions + 1
        /\ UNCHANGED <<queue, late, fenced, expired, swept, stale, requeuing, staleRequeues>>

\* The completion transaction: applied if the claim still matches, or rolled back whole
\* (StaleClaimException). Either way the node no longer holds the task.
Commit ==
    \E r \in runs :
        /\ r.phase = "decided"
        /\ runs' = runs \ {r}
        /\ IF Matches(r.node, r.task, r.attempt, r.claim)
             THEN /\ queue' = [queue EXCEPT ![r.task] = Resolved(@, r.outcome)]
                  /\ stale' = stale \cup StaleIf(r.task, r.claim)
             ELSE UNCHANGED <<queue, stale>>
        /\ UNCHANGED <<late, fenced, expired, swept, disruptions, requeuing, staleRequeues>>

\* E1: the completion and the node's next claim in one transaction (complete_and_claim). A stale
\* completion rolls the whole transaction back, the claim with it. Under "fenced" a node that
\* has fenced itself completes without claiming, by Commit.
CompleteAndClaimStep(t) ==
    \E r \in runs :
        /\ CompleteAndClaim # "off"
        /\ r.phase = "decided"
        /\ CompleteAndClaim = "fenced" => ~fenced[r.node]
        /\ IF Matches(r.node, r.task, r.attempt, r.claim)
             THEN LET done == [queue EXCEPT ![r.task] = Resolved(@, r.outcome)] IN
                  /\ ClaimableIn(done, t)
                  /\ queue' = [done EXCEPT ![t].state = "active", ![t].node = r.node,
                                            ![t].attempt = @ + 1, ![t].claims = @ + 1]
                  /\ runs' = (runs \ {r}) \cup {[task |-> t, node |-> r.node, attempt |-> done[t].attempt + 1,
                                                  claim |-> done[t].claims + 1, phase |-> "running", outcome |-> "none"]}
                  /\ stale' = stale \cup StaleIf(r.task, r.claim)
             ELSE /\ runs' = runs \ {r}
                  /\ UNCHANGED <<queue, stale>>
        /\ UNCHANGED <<late, fenced, expired, swept, disruptions, requeuing, staleRequeues>>

\* The completion transaction fails (the connection drops, the database is out of reach).
\* The node lets the task go, but it stays active in the store under this node's claim.
CommitFails ==
    \E r \in runs :
        /\ May("commit_fails")
        /\ r.phase = "decided"
        /\ runs' = runs \ {r}
        /\ disruptions' = disruptions + 1
        /\ UNCHANGED <<queue, late, fenced, expired, swept, stale, requeuing, staleRequeues>>

\* The orphan sweep, first transaction: the node's active claims it isn't processing.
SweepRead(n) ==
    LET orphans == {[task |-> t, attempt |-> queue[t].attempt, claim |-> queue[t].claims] :
                    t \in {u \in Tasks : queue[u].state = "active" /\ queue[u].node = n /\ ~Held(n, u)}}
    IN /\ swept[n] = {}
       /\ orphans # {}
       /\ swept' = [swept EXCEPT ![n] = orphans]
       /\ UNCHANGED <<queue, runs, late, fenced, expired, stale, disruptions, requeuing, staleRequeues>>

\* The orphan sweep, second transaction: releases what it read, fenced like any completion
\* (completeMatching with RELEASE).
SweepRelease(n) ==
    /\ swept[n] # {}
    /\ LET hits == {o \in swept[n] : Matches(n, o.task, o.attempt, o.claim)}
           hit == {o.task : o \in hits}
       IN /\ queue' = [t \in Tasks |-> IF t \in hit THEN Resolved(queue[t], "released") ELSE queue[t]]
          /\ stale' = stale \cup UNION {StaleIf(o.task, o.claim) : o \in hits}
    /\ swept' = [swept EXCEPT ![n] = {}]
    /\ UNCHANGED <<runs, late, fenced, expired, disruptions, requeuing, staleRequeues>>

-----------------------------------------------------------------------------
(* Heartbeats, the fence and expiry                                        *)

\* The node's heartbeat stops getting through: a pause, no free connection, a partition.
GoLate(n) ==
    /\ May("late")
    /\ ~late[n]
    /\ late' = [late EXCEPT ![n] = TRUE]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<queue, runs, fenced, expired, swept, stale, requeuing, staleRequeues>>

\* HeartbeatFence: the node stops claiming and cancels its handlers, which give their tasks back
\* without counting the attempt. A handler that already returned keeps its decision. Without
\* HandlersStop, handlers ignore the cancellation and run on.
Fence(n) ==
    /\ late[n]
    /\ ~fenced[n]
    /\ fenced' = [fenced EXCEPT ![n] = TRUE]
    /\ runs' = IF HandlersStop
                 THEN {IF r \in Running(n) THEN [r EXCEPT !.phase = "decided", !.outcome = "released"] ELSE r : r \in runs}
                 ELSE runs
    /\ UNCHANGED <<queue, late, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* The node has been silent for its expiry: it fenced itself before, and with HandlersStop the
\* handlers it cancelled then have stopped (Fence ends them at once). The store doesn't wait for
\* a handler started after the fence: only E1 without its fence check can start one.
Expire(n) ==
    /\ fenced[n]
    /\ ~expired[n]
    /\ expired' = [expired EXCEPT ![n] = TRUE]
    /\ UNCHANGED <<queue, runs, late, fenced, swept, stale, disruptions, requeuing, staleRequeues>>

\* A heartbeat gets through: the node is alive again in the store, and lifts its fence.
Heal(n) ==
    /\ late[n]
    /\ late' = [late EXCEPT ![n] = FALSE]
    /\ fenced' = [fenced EXCEPT ![n] = FALSE]
    /\ expired' = [expired EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<queue, runs, swept, stale, disruptions, requeuing, staleRequeues>>

\* The housekeeping leader requeues the tasks of expired nodes (requeueExpired), without
\* touching the attempt; a task whose node died under it DeadAt times is dead-lettered. Atomic:
\* its statement updates by ctid, which skips a row changed since the statement's snapshot.
Requeued(row) ==
    [row EXCEPT !.state = IF row.expiries + 1 >= DeadAt THEN "dead_letter" ELSE "retrying",
                !.node = NoNode, !.expiries = @ + 1]

Requeue ==
    /\ RequeueBy = "leader"
    /\ \E t \in Tasks : queue[t].state = "active" /\ expired[queue[t].node]
    /\ queue' = [t \in Tasks |->
                   IF queue[t].state = "active" /\ expired[queue[t].node] THEN Requeued(queue[t]) ELSE queue[t]]
    /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, disruptions, requeuing, staleRequeues>>

\* B4: a claim first requeues the expired nodes' tasks. Its statement reads in its snapshot
\* which nodes are expired and which tasks they hold...
RequeueRead(n) ==
    LET dead == {m \in Nodes : expired[m]}
        held == {[task |-> t, claim |-> queue[t].claims] : t \in {u \in Tasks : queue[u].state = "active" /\ queue[u].node \in dead}}
    IN /\ RequeueBy = "claim"
       /\ ~fenced[n]
       /\ requeuing[n] = NoRequeue
       /\ held # {}
       /\ requeuing' = [requeuing EXCEPT ![n] = [nodes |-> dead, claims |-> held]]
       /\ UNCHANGED <<queue, runs, late, fenced, expired, swept, stale, disruptions, staleRequeues>>

\* ...then locks each, SKIP LOCKED, and re-checks only the row's own WHERE against its newest
\* version: still active, on a node the snapshot found expired, and with RequeueFence under the
\* claim it read. A node that came back meanwhile and claimed the task again is still in the
\* snapshot's list.
RequeueApply(n) ==
    LET r == requeuing[n]
        hits == {o \in r.claims : /\ queue[o.task].state = "active"
                                  /\ queue[o.task].node \in r.nodes
                                  /\ RequeueFence => queue[o.task].claims = o.claim}
        hit == {o.task : o \in hits}
    IN /\ r # NoRequeue
       /\ queue' = [t \in Tasks |-> IF t \in hit THEN Requeued(queue[t]) ELSE queue[t]]
       /\ staleRequeues' = staleRequeues \cup {[task |-> o.task, claim |-> o.claim, current |-> queue[o.task].claims] :
                                               o \in {h \in hits : queue[h.task].claims # h.claim}}
       /\ requeuing' = [requeuing EXCEPT ![n] = NoRequeue]
       /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, disruptions>>

\* The rejected per-claim lease: the store requeues a task whose lease passed, however alive
\* its node. With HandlersStop the engine cancels the handler before the lease passes and it
\* stops; without, it runs on.
LeaseExpire(t) ==
    /\ May("lease")
    /\ queue[t].state = "active"
    /\ HandlersStop => ~\E r \in runs : r.task = t /\ r.phase = "running" /\ r.claim = queue[t].claims
    /\ queue' = [queue EXCEPT ![t] = Requeued(@)]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<runs, late, fenced, expired, swept, stale, requeuing, staleRequeues>>

-----------------------------------------------------------------------------

Settled == \A t \in Tasks : queue[t].state \in {"done", "dead_letter"}

\* Under SINGULAR_BY_IDENTIFIER_ON_FAILURE, a dead letter holds later tasks back until revived.
HeldBack(t) == queue[t].state = "ready" /\ ~Claimable(t)

\* Nothing left to do: every task finished, dead-lettered or held back by one. Not a deadlock.
Idle ==
    /\ \A t \in Tasks : queue[t].state \in {"done", "dead_letter"} \/ HeldBack(t)
    /\ runs = {}
    /\ UNCHANGED vars

\* One action per line, so each step of a counterexample is named after its action.
Next ==
    \/ \E t \in Tasks : Push(t)
    \/ \E t \in Tasks : Promote(t)
    \/ \E t \in Tasks : Revive(t)
    \/ \E n \in Nodes, t \in Tasks : Claim(n, t)
    \/ Finish
    \/ Defer
    \/ Commit
    \/ \E t \in Tasks : CompleteAndClaimStep(t)
    \/ CommitFails
    \/ \E n \in Nodes : SweepRead(n)
    \/ \E n \in Nodes : SweepRelease(n)
    \/ \E n \in Nodes : GoLate(n)
    \/ \E n \in Nodes : Fence(n)
    \/ \E n \in Nodes : Expire(n)
    \/ \E n \in Nodes : Heal(n)
    \/ Requeue
    \/ \E n \in Nodes : RequeueRead(n)
    \/ \E n \in Nodes : RequeueApply(n)
    \/ \E t \in Tasks : LeaseExpire(t)
    \/ Idle

\* Disruptions aren't fair: they may or may not happen. Everything else the engine does on a
\* schedule, or a handler does in the end, eventually happens.
Fairness ==
    /\ \A t \in Tasks : WF_vars(Push(t)) /\ WF_vars(Promote(t))
    /\ WF_vars(\E n \in Nodes, t \in Tasks : Claim(n, t))
    /\ WF_vars(Finish) /\ WF_vars(Commit)
    /\ \A n \in Nodes : WF_vars(SweepRead(n)) /\ WF_vars(SweepRelease(n))
    /\ \A n \in Nodes : WF_vars(Fence(n)) /\ WF_vars(Expire(n)) /\ WF_vars(Heal(n))
    /\ WF_vars(Requeue)
    /\ \A n \in Nodes : WF_vars(RequeueRead(n)) /\ WF_vars(RequeueApply(n))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* What pgtasks promises                                                   *)

TypeOK ==
    /\ queue \in [Tasks -> Row]
    /\ runs \subseteq Run
    /\ late \in [Nodes -> BOOLEAN]
    /\ fenced \in [Nodes -> BOOLEAN]
    /\ expired \in [Nodes -> BOOLEAN]
    /\ swept \in [Nodes -> SUBSET ActiveClaim]
    /\ requeuing \in [Nodes -> [nodes : SUBSET Nodes, claims : SUBSET ExpiredClaim]]
    /\ disruptions \in 0..MaxDisruptions

\* The fence: the store applies a completion only to the claim it was made for. A handler
\* that runs on after its node lost the task can't finish, fail or release the task's next
\* claim, whoever made it. Its completion's transaction rolls back, with what the handler pushed
\* and wrote in it.
NoStaleCompletion == stale = {}

\* The schema's CHECK: a task is active exactly when a node holds it.
ActiveIffHeld == \A t \in Tasks : (queue[t].state = "active") <=> (queue[t].node # NoNode)

\* Every claim raises both, and only the attempt ever goes down.
AttemptAtMostClaims == \A t \in Tasks : queue[t].attempt <= queue[t].claims

\* No two runs of one claim: a claim number is never handed out twice.
OneRunPerClaim == \A r1, r2 \in runs : r1.task = r2.task /\ r1.claim = r2.claim => r1 = r2

\* SINGULAR orderings never have two tasks of one identifier active at once.
OneActivePerIdentifier ==
    Ordering # "FIFO" =>
        \A t1, t2 \in Tasks : t1 # t2 /\ Identifier[t1] = Identifier[t2] =>
            ~(queue[t1].state = "active" /\ queue[t2].state = "active")

\* A running handler's task is still active under its claim. Holds only with HandlersStop:
\* otherwise a node can be expired while its handlers run on.
RunningHoldsItsClaim ==
    \A r \in runs : r.phase = "running" =>
        /\ queue[r.task].state = "active"
        /\ queue[r.task].node = r.node
        /\ queue[r.task].claims = r.claim

\* No task runs twice at once. Holds only with HandlersStop.
OneRunningPerTask ==
    \A r1, r2 \in runs : r1.phase = "running" /\ r2.phase = "running" /\ r1.task = r2.task => r1 = r2

\* SINGULAR orderings never run two tasks of one identifier at once. Holds only with HandlersStop.
OneRunningPerIdentifier ==
    Ordering # "FIFO" =>
        \A r1, r2 \in runs : r1.phase = "running" /\ r2.phase = "running" /\ Identifier[r1.task] = Identifier[r2.task] => r1 = r2

\* Claim numbers never go down, and a finished task stays finished.
ClaimsNeverGoDown == [][\A t \in Tasks : queue'[t].claims >= queue[t].claims]_vars

DoneIsFinal == [][\A t \in Tasks : queue[t].state = "done" => queue'[t].state = "done"]_vars

\* A claim's requeue applies only to the claim it found expired, so an expiry counts a death
\* once, and DeadAt counts deaths.
NoStaleRequeue == staleRequeues = {}

\* No task is lost or stuck: each one pushed finishes or is dead-lettered, and stays so.
EventuallySettled == <>[]Settled

=============================================================================
