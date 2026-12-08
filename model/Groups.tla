------------------------------- MODULE Groups -------------------------------
(***************************************************************************)
(* A fairness group's maxActivePerGroup under concurrent claims.           *)
(*                                                                         *)
(* Today's fair claim (PostgresTaskStore.groupWalkSql, fairPollSql) takes  *)
(* a group only after pg_try_advisory_xact_lock on it, held to commit, and *)
(* counts the group's active tasks in a later statement, whose snapshot    *)
(* comes after the lock: so it sees every claim that held the group        *)
(* before. The plan moves this into a SQL function (B4) and lets a         *)
(* completion claim in its own transaction (E1); this checks what either   *)
(* must keep. One group, every task in it, READ COMMITTED as in Lanes.tla. *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Tasks,           \* the group's tasks
    Nodes,           \* nodes, numbered; each has a claim and a completion transaction
    Cap,             \* maxActivePerGroup
    CountAfterLock,  \* the claim counts the group's active tasks after it holds the group's lock
    E1               \* a completion claims too: "off", "locked" (as a claim does) or "unlocked"

ASSUME
    /\ Tasks \subseteq 1..9
    /\ Nodes \subseteq 1..9
    /\ Cap \in Nat \ {0}
    /\ CountAfterLock \in BOOLEAN
    /\ E1 \in {"off", "locked", "unlocked"}

NoTx == 0
ClaimTx(n) == 10 + n
DoneTx(n) == 20 + n
Txs == {ClaimTx(n) : n \in Nodes} \cup {DoneTx(n) : n \in Nodes}

VARIABLES
    state,      \* [Tasks -> {"ready", "active", "done"}]: committed
    pend,       \* what the row's lock holder wrote
    lock,       \* [Tasks -> tx]
    glock,      \* who holds the group's advisory lock
    pc,         \* [Txs -> step]
    room,       \* [Txs -> Nat]: what the transaction's count left room for
    runs,       \* [task, node, phase]
    completing  \* [Nodes -> task or 0]: what a completion completes

vars == <<state, pend, lock, glock, pc, room, runs, completing>>

View(x) == [t \in Tasks |-> IF lock[t] = x THEN pend[t] ELSE state[t]]

Active(V) == {t \in Tasks : V[t] = "active"}

Init ==
    /\ state = [t \in Tasks |-> "ready"]
    /\ pend = state
    /\ lock = [t \in Tasks |-> NoTx]
    /\ glock = NoTx
    /\ pc = [x \in Txs |-> "idle"]
    /\ room = [x \in Txs |-> 0]
    /\ runs = {}
    /\ completing = [n \in Nodes |-> 0]

\* pg_try_advisory_xact_lock: the group, or nothing this time.
TryLock(x, then) ==
    /\ glock' = IF glock = NoTx THEN x ELSE glock
    /\ pc' = [pc EXCEPT ![x] = IF glock \in {NoTx, x} THEN then ELSE "commit"]

\* A statement counts the group's active tasks: its own writes and what is committed.
Count(x, then) ==
    /\ room' = [room EXCEPT ![x] = IF Cap > Cardinality(Active(View(x))) THEN Cap - Cardinality(Active(View(x))) ELSE 0]
    /\ pc' = [pc EXCEPT ![x] = then]

ClaimStart(n) ==
    LET x == ClaimTx(n) IN
    /\ pc[x] = "idle"
    /\ IF CountAfterLock THEN TryLock(x, "count") ELSE Count(x, "lock")
    /\ UNCHANGED <<state, pend, lock, runs, completing>>
    /\ IF CountAfterLock THEN UNCHANGED room ELSE UNCHANGED glock

ClaimLockOrCount(n) ==
    LET x == ClaimTx(n) IN
    /\ \/ pc[x] = "count" /\ Count(x, "pick") /\ UNCHANGED glock
       \/ pc[x] = "lock" /\ TryLock(x, "pick") /\ UNCHANGED room
    /\ UNCHANGED <<state, pend, lock, runs, completing>>

\* FOR UPDATE SKIP LOCKED, up to the room counted.
Pick(x, t) ==
    /\ pc[x] = "pick"
    /\ room[x] > 0
    /\ state[t] = "ready"
    /\ lock[t] = NoTx
    /\ lock' = [lock EXCEPT ![t] = x]
    /\ pend' = [pend EXCEPT ![t] = "active"]
    /\ room' = [room EXCEPT ![x] = @ - 1]
    /\ UNCHANGED <<state, glock, pc, runs, completing>>

NodeOf(x) == IF x >= 20 THEN x - 20 ELSE x - 10

Commit(x) ==
    /\ pc[x] \in {"pick", "commit"}
    /\ state' = [t \in Tasks |-> IF lock[t] = x THEN pend[t] ELSE state[t]]
    /\ lock' = [t \in Tasks |-> IF lock[t] = x THEN NoTx ELSE lock[t]]
    /\ glock' = IF glock = x THEN NoTx ELSE glock
    /\ runs' = (runs \ {r \in runs : x = DoneTx(r.node) /\ r.task = completing[r.node]})
               \cup {[task |-> t, node |-> NodeOf(x), phase |-> "running"] : t \in {u \in Tasks : lock[u] = x /\ pend[u] = "active"}}
    /\ completing' = IF x \in {DoneTx(n) : n \in Nodes} THEN [completing EXCEPT ![NodeOf(x)] = 0] ELSE completing
    /\ pc' = [pc EXCEPT ![x] = "idle"]
    /\ room' = [room EXCEPT ![x] = 0]
    /\ UNCHANGED pend

Finish ==
    \E r \in runs : r.phase = "running" /\ runs' = (runs \ {r}) \cup {[r EXCEPT !.phase = "decided"]}
                    /\ UNCHANGED <<state, pend, lock, glock, pc, room, completing>>

\* The completion deletes its task; with E1 it then claims, as a claim does ("locked") or by
\* counting what its own delete freed without the group's lock ("unlocked").
DoneStart(n) ==
    LET x == DoneTx(n) IN
    /\ pc[x] = "idle"
    /\ \E r \in runs :
         /\ r.node = n /\ r.phase = "decided"
         /\ lock[r.task] = NoTx
         /\ lock' = [lock EXCEPT ![r.task] = x]
         /\ pend' = [pend EXCEPT ![r.task] = "done"]
         /\ completing' = [completing EXCEPT ![n] = r.task]
    /\ pc' = [pc EXCEPT ![x] = CASE E1 = "off" -> "commit" [] E1 = "locked" -> "lock" [] OTHER -> "count"]
    /\ UNCHANGED <<state, glock, room, runs>>

DoneLockOrCount(n) ==
    LET x == DoneTx(n) IN
    /\ \/ pc[x] = "lock" /\ TryLock(x, "count") /\ UNCHANGED room
       \/ pc[x] = "count" /\ Count(x, "pick") /\ UNCHANGED glock
    /\ UNCHANGED <<state, pend, lock, runs, completing>>

Next ==
    \/ \E n \in Nodes : ClaimStart(n)
    \/ \E n \in Nodes : ClaimLockOrCount(n)
    \/ \E x \in Txs, t \in Tasks : Pick(x, t)
    \/ \E x \in Txs : Commit(x)
    \/ Finish
    \/ \E n \in Nodes : DoneStart(n)
    \/ \E n \in Nodes : DoneLockOrCount(n)

Spec == Init /\ [][Next]_vars

\* The group never has more than Cap tasks active.
CapHeld == Cardinality(Active(state)) <= Cap

=============================================================================
