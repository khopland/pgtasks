------------------------------ MODULE MCPgTasks ------------------------------
(* Definitions the TLC configurations take their constants from. *)
EXTENDS PgTasks, TLC

\* Every task for one identifier, so SINGULAR orderings have something to hold back.
OneIdentifier == [t \in Tasks |-> "a"]

\* Each task its own identifier.
OwnIdentifiers == [t \in Tasks |-> ToString(t)]

\* Nodes are interchangeable; only for runs without liveness properties.
NodeSymmetry == Permutations(Nodes)

=============================================================================
