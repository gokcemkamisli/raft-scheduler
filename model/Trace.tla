------------------------------- MODULE Trace -------------------------------
(* Checks that the model allows what the scheduler did in simulated runs.

   "sim -behavior" writes TraceData.tla. Its Events are the applied commands that
   concern a single task, each with the scheduler's decision. An accepted command
   must be a step of the model, and a refused one must not be possible there. If an
   event fits neither, TLC reports a deadlock in front of it. *)
EXTENDS Lease, TraceData, Sequences

VARIABLE next  \* the position of the next event

TraceInit == Init /\ next = 1

Follow(e) ==
  LET c == IF e.command.kind = "claim"
           THEN [kind |-> "claim", task |-> e.command.task, worker |-> CHOOSE w \in Workers : TRUE]
           ELSE e.command
  IN IF e.accepted
     THEN Apply(c) /\ (c.kind = "claim" => task'[c.task].token = e.token)
     ELSE ~ENABLED Apply(c) /\ UNCHANGED vars

TraceNext ==
  \/ /\ next <= Len(Events)
     /\ Follow(Events[next])
     /\ belief' = belief  \* What the workers believe does not matter here.
     /\ next' = next + 1
  \/ next > Len(Events) /\ UNCHANGED <<vars, next>>

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, next>>
=============================================================================
