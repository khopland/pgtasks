------------------------------- MODULE Release -------------------------------
(***************************************************************************)
(* Suspend until a key is released, the core-rethink plan's phase D:       *)
(* Decision.suspendedUntil(key), and tasks.release(topic, key) that makes  *)
(* the tasks suspended on the key ready.                                   *)
(*                                                                         *)
(* Waiters are tasks whose handler decides to suspend until the key. The   *)
(* decision is made in the JVM; the completion's transaction then writes   *)
(* it. Releasers are transactions that release the key. Both run at READ   *)
(* COMMITTED granularity, as in Lanes.tla: a statement sees what is        *)
(* committed when it starts, and a release's UPDATE of suspended tasks     *)
(* never sees a suspension that hasn't committed yet.                      *)
(*                                                                         *)
(* Marker says what a release leaves behind for a suspension that commits  *)
(* after it: nothing ("none"), a released flag on the key that every later *)
(* suspension finds ("latch"), or one that the first later suspension      *)
(* takes ("consume"). KeyLock makes releases and suspensions lock the      *)
(* key's row first and read after the lock, in a fresh statement.          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Waiters,     \* tasks whose handlers suspend until the key; each is its completion's transaction (strings)
    Releasers,   \* transactions that release the key (strings)
    Marker,      \* "none", "latch" or "consume"
    KeyLock      \* both sides lock the key's row first

ASSUME
    /\ Waiters \subseteq STRING
    /\ Waiters \cap Releasers = {}
    /\ Releasers \subseteq STRING
    /\ Marker \in {"none", "latch", "consume"}
    /\ KeyLock \in BOOLEAN

NoTx == "-"
Tx == Waiters \cup Releasers

VARIABLES
    state,      \* [Waiters -> {"active", "suspended", "ready"}]: committed
    pend,       \* [Waiters -> ...]: what the row's lock holder wrote
    lock,       \* [Waiters -> Tx \cup {NoTx}]
    released,   \* the key's committed released flag (a marker row)
    keyNext,    \* what the key row's lock holder wrote
    keyLock,    \* who holds the key row's lock
    pc,         \* [Tx -> step]
    owed        \* ghost: waiters a release committed after their handler decided

vars == <<state, pend, lock, released, keyNext, keyLock, pc, owed>>

Init ==
    /\ state = [w \in Waiters |-> "active"]
    /\ pend = state
    /\ lock = [w \in Waiters |-> NoTx]
    /\ released = FALSE
    /\ keyNext = FALSE
    /\ keyLock = NoTx
    /\ pc = [x \in Tx |-> IF x \in Releasers THEN (IF KeyLock THEN "lock" ELSE "wake") ELSE "run"]
    /\ owed = {}

KeyView(x) == IF keyLock = x THEN keyNext ELSE released

\* The handler decides: suspend until the key.
Decide(w) ==
    /\ pc[w] = "run"
    /\ pc' = [pc EXCEPT ![w] = IF KeyLock THEN "lock" ELSE "check"]
    /\ UNCHANGED <<state, pend, lock, released, keyNext, keyLock, owed>>

\* The key row's lock, taken by an upsert so the row needn't exist (KeyLock).
LockKey(x) ==
    /\ pc[x] = "lock"
    /\ keyLock \in {NoTx, x}
    /\ keyLock' = x
    /\ keyNext' = released
    /\ pc' = [pc EXCEPT ![x] = IF x \in Releasers THEN "wake" ELSE "check"]
    /\ UNCHANGED <<state, pend, lock, released, owed>>

\* The completion's statement: if the key was released, the task is ready at once (and with
\* "consume" the release is taken); otherwise it is suspended. Without KeyLock it reads the
\* marker as committed when the statement starts.
Check(w) ==
    LET x == w
        found == Marker # "none" /\ KeyView(x)
    IN /\ pc[x] = "check"
       /\ Marker = "consume" /\ found => keyLock \in {NoTx, x}
       /\ lock' = [lock EXCEPT ![w] = x]
       /\ pend' = [pend EXCEPT ![w] = IF found THEN "ready" ELSE "suspended"]
       /\ IF Marker = "consume" /\ found
            THEN /\ keyLock' = x
                 /\ keyNext' = FALSE
            ELSE UNCHANGED <<keyLock, keyNext>>
       /\ pc' = [pc EXCEPT ![x] = "commit"]
       /\ UNCHANGED <<state, released, owed>>

CommitKey(x) ==
    /\ released' = IF keyLock = x THEN keyNext ELSE released
    /\ keyLock' = IF keyLock = x THEN NoTx ELSE keyLock
    /\ keyNext' = IF keyLock = x THEN keyNext ELSE keyNext

WaiterCommit(w) ==
    LET x == w IN
    /\ pc[x] = "commit"
    /\ state' = [state EXCEPT ![w] = pend[w]]
    /\ lock' = [lock EXCEPT ![w] = NoTx]
    /\ CommitKey(x)
    /\ owed' = IF pend[w] = "ready" THEN owed \ {w} ELSE owed
    /\ pc' = [pc EXCEPT ![x] = "done"]
    /\ UNCHANGED pend

\* UPDATE queue SET state = 'ready' WHERE wait_key = key AND state = 'suspended': the tasks
\* suspended in its snapshot, each locked (waiting for a holder) and re-checked.
Wake(r) ==
    LET W == {w \in Waiters : state[w] = "suspended"} IN
    /\ pc[r] = "wake"
    /\ \A w \in W : lock[w] \in {NoTx, r}
    /\ lock' = [w \in Waiters |-> IF w \in W THEN r ELSE lock[w]]
    /\ pend' = [w \in Waiters |-> IF w \in W THEN "ready" ELSE pend[w]]
    /\ pc' = [pc EXCEPT ![r] = IF Marker = "none" THEN "commit" ELSE "mark"]
    /\ UNCHANGED <<state, released, keyNext, keyLock, owed>>

\* The marker: set on the key's row, locked for it if not already.
Mark(r) ==
    /\ pc[r] = "mark"
    /\ keyLock \in {NoTx, r}
    /\ keyLock' = r
    /\ keyNext' = TRUE
    /\ pc' = [pc EXCEPT ![r] = "commit"]
    /\ UNCHANGED <<state, pend, lock, released, owed>>

\* The release commits. Every waiter whose handler had decided by now and whose task isn't
\* ready is owed a wake-up: its suspension commits after this, or this missed it.
ReleaseCommit(r) ==
    /\ pc[r] = "commit"
    /\ state' = [w \in Waiters |-> IF lock[w] = r THEN pend[w] ELSE state[w]]
    /\ lock' = [w \in Waiters |-> IF lock[w] = r THEN NoTx ELSE lock[w]]
    /\ CommitKey(r)
    /\ owed' = {w \in Waiters : pc[w] # "run" /\ state'[w] # "ready"}
    /\ pc' = [pc EXCEPT ![r] = "done"]
    /\ UNCHANGED pend

Quiet == \A x \in Tx : pc[x] = "done"

Idle == Quiet /\ UNCHANGED vars

Next ==
    \/ \E w \in Waiters : Decide(w)
    \/ \E x \in Tx : LockKey(x)
    \/ \E w \in Waiters : Check(w)
    \/ \E w \in Waiters : WaiterCommit(w)
    \/ \E r \in Releasers : Wake(r)
    \/ \E r \in Releasers : Mark(r)
    \/ \E r \in Releasers : ReleaseCommit(r)
    \/ Idle

Spec == Init /\ [][Next]_vars

\* Once every transaction is over, no task that a release was owed to is still suspended:
\* nothing would ever wake it.
NoLostRelease == Quiet => \A w \in owed : state[w] # "suspended"

=============================================================================
