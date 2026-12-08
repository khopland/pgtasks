------------------------------- MODULE MCLanes -------------------------------
(* Definitions the Lanes*.cfg configurations take their constants from. *)
EXTENDS Lanes, TLC

\* Every task for one identifier.
OneKey == [t \in Tasks |-> "a"]

\* Tasks 1 and 4 for "a", 2 and 3 for "b".
TwoKeys == [t \in Tasks |-> IF t \in {1, 4} THEN "a" ELSE "b"]

\* One push per producer: p1 pushes task 1, p2 task 2, p3 task 3.
TwoPushes == ("p1" :> <<1>>) @@ ("p2" :> <<2>>)
ThreePushes == TwoPushes @@ ("p3" :> <<3>>)

\* Two producers each push both keys in one transaction, in opposite orders: p1 pushes a then
\* b, p2 pushes b then a.
CrossedPushes == ("p1" :> <<1, 2>>) @@ ("p2" :> <<3, 4>>)

=============================================================================
