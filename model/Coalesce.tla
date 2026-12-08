------------------------------ MODULE Coalesce ------------------------------
(***************************************************************************)
(* COALESCE as an upsert, the core-rethink plan's phase D: INSERT ... ON   *)
(* CONFLICT DO UPDATE SET payload = excluded.payload, on a partial unique  *)
(* index over an identifier's waiting coalescing tasks, instead of the     *)
(* advisory-lock protocol. One identifier; each push carries a payload of  *)
(* its own, and the row it inserts, if it inserts one, has its number as   *)
(* its id.                                                                 *)
(*                                                                         *)
(* Postgres, as far as this needs it (checked on Postgres 17):             *)
(*  - A row version is in the partial index if it satisfies the index's    *)
(*    predicate. An update out of the predicate leaves the old version's   *)
(*    entry, whose deleter is in progress until it commits.                *)
(*  - The upsert waits while any other transaction has an uncommitted      *)
(*    change to a conflicting entry (an insert into the index, or an       *)
(*    update or delete of a row in it); then it either inserts, or locks   *)
(*    the conflicting committed row and updates it. If that row changed    *)
(*    meanwhile, it starts over. That is one step here (Upsert), enabled   *)
(*    once nothing it would wait for is in progress.                       *)
(*  - Any other insert or update into the index (a task going back to      *)
(*    waiting) waits the same way, and fails with a unique violation       *)
(*    (23505) if a committed row is there: its transaction rolls back.     *)
(*                                                                         *)
(* Claims, completions, the promotion of retries and the requeue of a dead *)
(* node's tasks are transactions too. The claim's WHERE is the row's own   *)
(* (ready, and under SINGULAR the topic-locked check of today), so its     *)
(* pick is one step, as in Lanes.tla.                                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Pushes,          \* the coalescing pushes, numbered: push i carries payload i and inserts row i
    Nodes,           \* nodes, numbered
    Mortal,          \* the nodes that may die while running a task
    Ordering,        \* "FIFO" or "SINGULAR"
    Predicate,       \* the index's: "waiting" (ready or retrying) or "unclaimed" (ready, never claimed)
    RequeueInClaim,  \* plan B4: a claim first requeues dead nodes' tasks; else a leader does
    MaxDisruptions   \* failed runs, deaths and rolled-back pushes

ASSUME
    /\ Pushes \subseteq 1..9
    /\ Nodes \subseteq 1..9
    /\ Mortal \subseteq Nodes
    /\ Ordering \in {"FIFO", "SINGULAR"}
    /\ Predicate \in {"waiting", "unclaimed"}
    /\ RequeueInClaim \in BOOLEAN
    /\ MaxDisruptions \in Nat

\* Transaction ids: a push is its number; a node's claim 10 + n, its completion 20 + n; the
\* leader's requeue and the promotion 30.
NoTx == 0
ClaimTx(n) == 10 + n
DoneTx(n) == 20 + n
Leader == 30

Row == [state : {"none", "ready", "active", "retrying", "done"}, payload : Pushes, claims : 0..3, node : Nodes \cup {0}]

VARIABLES
    row,          \* [Pushes -> Row]: committed versions ("none" until inserted)
    pend,         \* [Pushes -> Row]: what the lock holder wrote
    lock,         \* [Pushes -> tx id]
    pc,           \* [tx -> step]
    target,       \* [Pushes -> 0..]: the row a push's DO UPDATE changed, 0 if it inserted
    picked,       \* [Nodes -> row id]: what a claim locked
    runs,         \* handler runs: [row, node, claims, payload, phase, outcome]
    dead,         \* nodes that died
    ran,          \* ghost: payloads a handler ran
    replacedBy,   \* ghost: [Pushes -> push]: the committed push whose DO UPDATE overwrote this one's payload
    committed,    \* ghost: pushes that committed
    aborts,       \* ghost: kinds of transaction that failed with a unique violation
    disruptions

vars == <<row, pend, lock, pc, target, picked, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

Txs == Pushes \cup {ClaimTx(n) : n \in Nodes} \cup {DoneTx(n) : n \in Nodes} \cup {Leader}

InIndex(v) ==
    IF Predicate = "waiting" THEN v.state \in {"ready", "retrying"}
    ELSE v.state = "ready" /\ v.claims = 0

View(x) == [r \in Pushes |-> IF lock[r] = x THEN pend[r] ELSE row[r]]

\* An uncommitted change by someone else to an entry that x's write into the index would meet.
WaitsOnIndex(x, self) ==
    \E r \in Pushes \ {self} : lock[r] \notin {NoTx, x} /\ (InIndex(row[r]) \/ InIndex(pend[r]))

\* A committed entry x's write into the index would meet.
Occupant(x, self) == {r \in Pushes \ {self} : lock[r] \in {NoTx, x} /\ InIndex(View(x)[r])}

Init ==
    /\ row = [r \in Pushes |-> [state |-> "none", payload |-> r, claims |-> 0, node |-> 0]]
    /\ pend = row
    /\ lock = [r \in Pushes |-> NoTx]
    /\ pc = [x \in Txs |-> IF x \in Pushes THEN "upsert" ELSE "idle"]
    /\ target = [p \in Pushes |-> 0]
    /\ picked = [n \in Nodes |-> 0]
    /\ runs = {}
    /\ dead = {}
    /\ ran = {}
    /\ replacedBy = [p \in Pushes |-> 0]
    /\ committed = {}
    /\ aborts = {}
    /\ disruptions = 0

CommitRows(x) ==
    /\ row' = [r \in Pushes |-> IF lock[r] = x THEN pend[r] ELSE row[r]]
    /\ lock' = [r \in Pushes |-> IF lock[r] = x THEN NoTx ELSE lock[r]]

Abort(x) ==
    /\ lock' = [r \in Pushes |-> IF lock[r] = x THEN NoTx ELSE lock[r]]
    /\ pend' = [r \in Pushes |-> IF lock[r] = x THEN row[r] ELSE pend[r]]

-----------------------------------------------------------------------------
(* Pushes                                                                  *)

Upsert(p) ==
    LET occ == Occupant(p, p) IN
    /\ pc[p] = "upsert"
    /\ ~WaitsOnIndex(p, p)
    /\ IF occ # {}
         THEN LET r == CHOOSE o \in occ : TRUE IN
              /\ lock' = [lock EXCEPT ![r] = p]
              /\ pend' = [pend EXCEPT ![r] = [row[r] EXCEPT !.payload = p]]
              /\ target' = [target EXCEPT ![p] = r]
         ELSE /\ lock' = [lock EXCEPT ![p] = p]
              /\ pend' = [pend EXCEPT ![p] = [state |-> "ready", payload |-> p, claims |-> 0, node |-> 0]]
              /\ UNCHANGED target
    /\ pc' = [pc EXCEPT ![p] = "commit"]
    /\ UNCHANGED <<row, picked, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

PushCommit(p) ==
    /\ pc[p] = "commit"
    /\ CommitRows(p)
    /\ replacedBy' = IF target[p] # 0 THEN [replacedBy EXCEPT ![row[target[p]].payload] = p] ELSE replacedBy
    /\ committed' = committed \cup {p}
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ UNCHANGED <<pend, target, picked, runs, dead, ran, aborts, disruptions>>

PushRollback(p) ==
    /\ disruptions < MaxDisruptions
    /\ pc[p] \in {"upsert", "commit"}
    /\ Abort(p)
    /\ pc' = [pc EXCEPT ![p] = "done"]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<row, target, picked, runs, dead, ran, replacedBy, committed, aborts>>

-----------------------------------------------------------------------------
(* Requeues: a dead node's active task goes back to retrying               *)

\* The active rows of dead nodes, SKIP LOCKED; their move back into the index waits for an
\* uncommitted conflicting change, and fails if a committed waiting row is there.
DeadRows == {r \in Pushes : row[r].state = "active" /\ row[r].node \in dead /\ lock[r] = NoTx}

Requeue(x, next) ==
    LET D == DeadRows
        back(r) == [row[r] EXCEPT !.state = "retrying", !.node = 0]
        clash == \/ \E r \in D : InIndex(back(r)) /\ Occupant(x, r) \ D # {}
                 \/ \E r1, r2 \in D : r1 # r2 /\ InIndex(back(r1)) /\ InIndex(back(r2))
    IN /\ \A r \in D : InIndex(back(r)) => ~WaitsOnIndex(x, r)
       /\ IF clash
            THEN /\ aborts' = aborts \cup {x}
                 /\ UNCHANGED <<lock, pend, pc>>
            ELSE /\ lock' = [r \in Pushes |-> IF r \in D THEN x ELSE lock[r]]
                 /\ pend' = [r \in Pushes |-> IF r \in D THEN back(r) ELSE pend[r]]
                 /\ pc' = [pc EXCEPT ![x] = next]
                 /\ UNCHANGED aborts

-----------------------------------------------------------------------------
(* Claims                                                                  *)

OrderOK(r) ==
    Ordering = "SINGULAR" =>
        \A o \in Pushes \ {r} : row[o].state # "active" /\ (o < r => row[o].state \notin {"ready", "retrying"})

\* B4: the claim's first statement requeues dead nodes' tasks; a unique violation rolls the
\* whole claim back.
ClaimRequeue(n) ==
    LET x == ClaimTx(n) IN
    /\ RequeueInClaim
    /\ n \notin dead
    /\ pc[x] = "idle"
    /\ DeadRows # {}
    /\ Requeue(x, "pick")
    /\ UNCHANGED <<row, target, picked, runs, dead, ran, replacedBy, committed, disruptions>>

ClaimPick(n, r) ==
    LET x == ClaimTx(n) IN
    /\ n \notin dead
    /\ pc[x] = "pick" \/ (pc[x] = "idle" /\ (RequeueInClaim => DeadRows = {}))
    /\ row[r].state = "ready"
    /\ lock[r] = NoTx
    /\ OrderOK(r)
    /\ lock' = [lock EXCEPT ![r] = x]
    /\ pend' = [pend EXCEPT ![r] = [row[r] EXCEPT !.state = "active", !.node = n, !.claims = @ + 1]]
    /\ picked' = [picked EXCEPT ![n] = r]
    /\ pc' = [pc EXCEPT ![x] = "commit"]
    /\ UNCHANGED <<row, target, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

ClaimCommit(n) ==
    LET x == ClaimTx(n)
        r == picked[n] IN
    /\ pc[x] \in {"pick", "commit"}
    /\ CommitRows(x)
    /\ runs' = IF r = 0 THEN runs
               ELSE runs \cup {[row |-> r, node |-> n, claims |-> pend[r].claims, payload |-> pend[r].payload,
                                phase |-> "running", outcome |-> "none"]}
    /\ ran' = IF r = 0 THEN ran ELSE ran \cup {pend[r].payload}
    /\ picked' = [picked EXCEPT ![n] = 0]
    /\ pc' = [pc EXCEPT ![x] = "idle"]
    /\ UNCHANGED <<pend, target, dead, replacedBy, committed, aborts, disruptions>>

-----------------------------------------------------------------------------
(* Handlers and completions                                                *)

Finish ==
    \E h \in runs :
        /\ h.phase = "running"
        /\ \E o \in {"succeeded"} \cup (IF disruptions < MaxDisruptions THEN {"failed"} ELSE {}) :
             /\ runs' = (runs \ {h}) \cup {[h EXCEPT !.phase = "decided", !.outcome = o]}
             /\ disruptions' = IF o = "failed" THEN disruptions + 1 ELSE disruptions
        /\ UNCHANGED <<row, pend, lock, pc, target, picked, dead, ran, replacedBy, committed, aborts>>

\* A node dies: its handlers and its transactions with them. Its active rows stay active.
Die(n) ==
    /\ disruptions < MaxDisruptions
    /\ n \in Mortal \ dead
    /\ dead' = dead \cup {n}
    /\ runs' = {h \in runs : h.node # n}
    /\ lock' = [r \in Pushes |-> IF lock[r] \in {ClaimTx(n), DoneTx(n)} THEN NoTx ELSE lock[r]]
    /\ pend' = [r \in Pushes |-> IF lock[r] \in {ClaimTx(n), DoneTx(n)} THEN row[r] ELSE pend[r]]
    /\ pc' = [pc EXCEPT ![ClaimTx(n)] = "idle", ![DoneTx(n)] = "idle"]
    /\ picked' = [picked EXCEPT ![n] = 0]
    /\ disruptions' = disruptions + 1
    /\ UNCHANGED <<row, target, ran, replacedBy, committed, aborts>>

\* The completion: deleted if it succeeded, back to retrying if it failed (into the index under
\* "waiting", where a newer push may already wait). Fenced by the claim number.
DoneOwn(n) ==
    LET x == DoneTx(n) IN
    /\ n \notin dead
    /\ pc[x] = "idle"
    /\ \E h \in runs :
         /\ h.node = n /\ h.phase = "decided"
         /\ lock[h.row] = NoTx
         /\ IF row[h.row].state # "active" \/ row[h.row].claims # h.claims
              THEN /\ runs' = runs \ {h}
                   /\ UNCHANGED <<lock, pend, pc, aborts>>
              ELSE LET new == IF h.outcome = "succeeded" THEN [row[h.row] EXCEPT !.state = "done", !.node = 0]
                              ELSE [row[h.row] EXCEPT !.state = "retrying", !.node = 0] IN
                   /\ InIndex(new) => ~WaitsOnIndex(x, h.row)
                   /\ IF InIndex(new) /\ Occupant(x, h.row) # {}
                        THEN /\ aborts' = aborts \cup {x}
                             /\ UNCHANGED <<lock, pend, pc, runs>>
                        ELSE /\ lock' = [lock EXCEPT ![h.row] = x]
                             /\ pend' = [pend EXCEPT ![h.row] = new]
                             /\ pc' = [pc EXCEPT ![x] = "commit"]
                             /\ runs' = runs \ {h}
                             /\ UNCHANGED aborts
    /\ UNCHANGED <<row, target, picked, dead, ran, replacedBy, committed, disruptions>>

DoneCommit(n) ==
    LET x == DoneTx(n) IN
    /\ pc[x] = "commit"
    /\ CommitRows(x)
    /\ pc' = [pc EXCEPT ![x] = "idle"]
    /\ UNCHANGED <<pend, target, picked, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

-----------------------------------------------------------------------------
(* The leader                                                              *)

\* A retry whose time has come: ready again. The row stays in or out of the index as it was.
Promote(r) ==
    /\ pc[Leader] = "idle"
    /\ row[r].state = "retrying"
    /\ lock[r] = NoTx
    /\ row' = [row EXCEPT ![r].state = "ready"]
    /\ pend' = [pend EXCEPT ![r].state = "ready"]
    /\ UNCHANGED <<lock, pc, target, picked, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

\* Today's leader requeue, when the claim doesn't do it.
LeaderRequeue ==
    /\ ~RequeueInClaim
    /\ pc[Leader] = "idle"
    /\ DeadRows # {}
    /\ Requeue(Leader, "commit")
    /\ UNCHANGED <<row, target, picked, runs, dead, ran, replacedBy, committed, disruptions>>

LeaderCommit ==
    /\ pc[Leader] = "commit"
    /\ CommitRows(Leader)
    /\ pc' = [pc EXCEPT ![Leader] = "idle"]
    /\ UNCHANGED <<pend, target, picked, runs, dead, ran, replacedBy, committed, aborts, disruptions>>

-----------------------------------------------------------------------------

Settled ==
    /\ \A p \in Pushes : pc[p] = "done"
    /\ \A r \in Pushes : row[r].state \in {"none", "done"}

Idle == Settled /\ UNCHANGED vars

Next ==
    \/ \E p \in Pushes : Upsert(p)
    \/ \E p \in Pushes : PushCommit(p)
    \/ \E p \in Pushes : PushRollback(p)
    \/ \E n \in Nodes : ClaimRequeue(n)
    \/ \E n \in Nodes, r \in Pushes : ClaimPick(n, r)
    \/ \E n \in Nodes : ClaimCommit(n)
    \/ Finish
    \/ \E n \in Nodes : Die(n)
    \/ \E n \in Nodes : DoneOwn(n)
    \/ \E n \in Nodes : DoneCommit(n)
    \/ \E r \in Pushes : Promote(r)
    \/ LeaderRequeue
    \/ LeaderCommit
    \/ Idle

Fairness ==
    /\ \A p \in Pushes : WF_vars(Upsert(p)) /\ WF_vars(PushCommit(p))
    /\ \A n \in Nodes : WF_vars(ClaimRequeue(n)) /\ WF_vars(\E r \in Pushes : ClaimPick(n, r)) /\ WF_vars(ClaimCommit(n))
    /\ WF_vars(Finish)
    /\ \A n \in Nodes : WF_vars(DoneOwn(n)) /\ WF_vars(DoneCommit(n))
    /\ WF_vars(\E r \in Pushes : Promote(r))
    /\ WF_vars(LeaderRequeue) /\ WF_vars(LeaderCommit)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------

\* The chain of pushes that overwrote p's payload, p first.
RECURSIVE Successors(_)
Successors(p) == {p} \cup (IF replacedBy[p] = 0 THEN {} ELSE Successors(replacedBy[p]))

\* No update is lost: once everything has run, every committed push's payload ran, or was
\* overwritten by a later committed push whose payload ran (or was in turn overwritten...).
NoLostUpdate == Settled => \A p \in committed : Successors(p) \cap ran # {}

\* No transaction fails on the index: no task's way back to waiting meets a newer one there.
NoUniqueViolation == aborts = {}

\* At most one task of the identifier is in the index: what the unique index enforces.
OneInIndex == \A r1, r2 \in Pushes : r1 # r2 => ~(InIndex(row[r1]) /\ InIndex(row[r2]))

EventuallySettled == <>[]Settled

=============================================================================
