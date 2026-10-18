------------------------------- MODULE Lease -------------------------------
(* Leases with fencing tokens on top of a replicated log.

   Raft is abstracted to what it guarantees: commands are applied one after the
   other. A command in flight may be applied at any time, more than once, or
   never. So it does not matter who proposed it: a leader that has been deposed
   since, or a worker that has lost its lease. Time is abstracted too. A timer
   may fire as soon as it is armed, which covers every clock and every failover.

   Each action that changes a task notes in a history variable what the task
   looked like before. The invariants speak about these notes, and not about the
   checks in the actions. *)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS
  Tasks, Workers,
  MaxAttempts, MaxToken, MaxRenewal, MaxInFlight,
  CheckToken  \* FALSE removes the fencing check on completion.

VARIABLES
  task,       \* what the log says about each task
  lastToken,  \* the newest token of any task
  inFlight,   \* commands that may still be applied
  belief,     \* leases that each worker believes it holds
  highest,    \* the newest token that the resource of each task has seen
  completed, expired, written  \* history

vars == <<task, lastToken, inFlight, belief, highest, completed, expired, written>>

Finished == {"succeeded", "failed", "cancelled"}

Command ==
       [kind : {"claim"}, worker : Workers, task : Tasks]
  \cup [kind : {"renew", "attempt timeout"}, task : Tasks, token : 1..MaxToken]
  \cup [kind : {"complete"}, task : Tasks, token : 1..MaxToken, success : BOOLEAN]
  \cup [kind : {"expire"}, task : Tasks, token : 1..MaxToken, renewal : 0..MaxRenewal]
  \cup [kind : {"backoff over"}, task : Tasks, attempts : 1..MaxAttempts]
  \cup [kind : {"cancel"}, task : Tasks]

TypeOK ==
  /\ task \in [Tasks -> [state : {"ready", "leased", "backoff"} \cup Finished,
                         token : 0..MaxToken, renewal : 0..MaxRenewal, attempts : 0..MaxAttempts]]
  /\ lastToken \in 0..MaxToken
  /\ inFlight \subseteq Command
  /\ belief \in [Workers -> SUBSET (Tasks \X (1..MaxToken))]
  /\ highest \in [Tasks -> 0..MaxToken]

Init ==
  /\ task = [t \in Tasks |-> [state |-> "ready", token |-> 0, renewal |-> 0, attempts |-> 0]]
  /\ lastToken = 0
  /\ inFlight = {}
  /\ belief = [w \in Workers |-> {}]
  /\ highest = [t \in Tasks |-> 0]
  /\ completed = {} /\ expired = {} /\ written = {}

-----------------------------------------------------------------------------
(* What is proposed *)

Propose(c) ==
  /\ Cardinality(inFlight) < MaxInFlight
  /\ c \notin inFlight
  /\ inFlight' = inFlight \cup {c}
  /\ UNCHANGED <<task, lastToken, belief, highest, completed, expired, written>>

WorkerProposes(w) ==
  \/ \E t \in Tasks : Propose([kind |-> "claim", worker |-> w, task |-> t])
  \/ \E b \in belief[w] :
       \/ Propose([kind |-> "renew", task |-> b[1], token |-> b[2]])
       \/ \E s \in BOOLEAN : Propose([kind |-> "complete", task |-> b[1], token |-> b[2], success |-> s])

(* The leader proposes that a timer has fired. It names exactly what the timer
   was armed for. *)
TimerFires(t) ==
  \/ /\ task[t].state = "leased"
     /\ \/ Propose([kind |-> "expire", task |-> t, token |-> task[t].token, renewal |-> task[t].renewal])
        \/ Propose([kind |-> "attempt timeout", task |-> t, token |-> task[t].token])
  \/ /\ task[t].state = "backoff"
     /\ Propose([kind |-> "backoff over", task |-> t, attempts |-> task[t].attempts])

Cancel(t) == Propose([kind |-> "cancel", task |-> t])

-----------------------------------------------------------------------------
(* What is applied. A command stays in flight, because the log may hold a copy. *)

Holds(t, token) == task[t].state = "leased" /\ task[t].token = token

(* The task after an attempt that has used up one try. *)
AttemptOver(t) ==
  [task[t] EXCEPT !.state = IF task[t].attempts < MaxAttempts THEN "backoff" ELSE "failed"]

ApplyClaim(c) ==
  /\ c.kind = "claim"
  /\ task[c.task].state = "ready"
  /\ lastToken < MaxToken
  /\ lastToken' = lastToken + 1
  /\ task' = [task EXCEPT ![c.task] = [state |-> "leased", token |-> lastToken', renewal |-> 0,
                                       attempts |-> @.attempts + 1]]
  /\ \/ belief' = [belief EXCEPT ![c.worker] = @ \cup {<<c.task, lastToken'>>}]
     \/ UNCHANGED belief  \* The answer is lost.
  /\ UNCHANGED <<highest, completed, expired, written>>

ApplyRenewal(c) ==
  /\ c.kind = "renew"
  /\ Holds(c.task, c.token)
  /\ task[c.task].renewal < MaxRenewal
  /\ task' = [task EXCEPT ![c.task].renewal = @ + 1]
  /\ UNCHANGED <<lastToken, belief, highest, completed, expired, written>>

ApplyCompletion(c) ==
  /\ c.kind = "complete"
  /\ IF CheckToken THEN Holds(c.task, c.token) ELSE task[c.task].state \notin Finished
  /\ task' = [task EXCEPT ![c.task] = IF c.success THEN [@ EXCEPT !.state = "succeeded"] ELSE AttemptOver(c.task)]
  /\ completed' = completed \cup {[task |-> c.task, token |-> c.token, success |-> c.success,
                                   held |-> Holds(c.task, c.token),
                                   again |-> \E d \in completed : d.task = c.task /\ d.token = c.token]}
  /\ UNCHANGED <<lastToken, belief, highest, expired, written>>

ApplyExpiry(c) ==
  /\ c.kind = "expire"
  /\ Holds(c.task, c.token)
  /\ task[c.task].renewal = c.renewal
  /\ task' = [task EXCEPT ![c.task] = AttemptOver(c.task)]
  /\ expired' = expired \cup {[seen |-> <<c.token, c.renewal>>, actual |-> <<task[c.task].token, task[c.task].renewal>>]}
  /\ UNCHANGED <<lastToken, belief, highest, completed, written>>

ApplyAttemptTimeout(c) ==
  /\ c.kind = "attempt timeout"
  /\ Holds(c.task, c.token)
  /\ task' = [task EXCEPT ![c.task] = AttemptOver(c.task)]
  /\ UNCHANGED <<lastToken, belief, highest, completed, expired, written>>

ApplyBackoffOver(c) ==
  /\ c.kind = "backoff over"
  /\ task[c.task].state = "backoff"
  /\ task[c.task].attempts = c.attempts
  /\ task' = [task EXCEPT ![c.task].state = "ready"]
  /\ UNCHANGED <<lastToken, belief, highest, completed, expired, written>>

ApplyCancellation(c) ==
  /\ c.kind = "cancel"
  /\ task[c.task].state \notin Finished
  /\ task' = [task EXCEPT ![c.task].state = "cancelled"]
  /\ UNCHANGED <<lastToken, belief, highest, completed, expired, written>>

(* A command that does not fit the state changes nothing, so it needs no step. *)
Apply(c) ==
  /\ \/ ApplyClaim(c) \/ ApplyRenewal(c) \/ ApplyCompletion(c) \/ ApplyExpiry(c)
     \/ ApplyAttemptTimeout(c) \/ ApplyBackoffOver(c) \/ ApplyCancellation(c)
  /\ UNCHANGED inFlight

(* No copy of the command is left in the log or on its way to it. *)
Gone(c) ==
  /\ inFlight' = inFlight \ {c}
  /\ UNCHANGED <<task, lastToken, belief, highest, completed, expired, written>>

-----------------------------------------------------------------------------
(* A worker writes to a resource outside, which refuses tokens below the newest
   one that it has seen. The worker may have lost its lease without knowing. *)
Write(w) ==
  \E b \in belief[w] :
    /\ b[2] >= highest[b[1]]
    /\ highest' = [highest EXCEPT ![b[1]] = b[2]]
    /\ written' = written \cup {[token |-> b[2], newest |-> highest[b[1]], held |-> Holds(b[1], b[2])]}
    /\ UNCHANGED <<task, lastToken, inFlight, belief, completed, expired>>

Next ==
  \/ \E w \in Workers : WorkerProposes(w) \/ Write(w)
  \/ \E t \in Tasks : TimerFires(t) \/ Cancel(t)
  \/ \E c \in inFlight : Apply(c) \/ Gone(c)

Spec == Init /\ [][Next]_vars

\* The names of the workers do not matter.
Symmetry == Permutations(Workers)

-----------------------------------------------------------------------------
CompletionHoldsTheLease   == \A c \in completed : c.held
OneCompletionPerLease     == \A c \in completed : ~c.again
OneSuccessPerTask         == \A c, d \in completed : c.success /\ d.success /\ c.task = d.task => c = d
ExpirySawTheLatestRenewal == \A e \in expired : e.seen = e.actual
ResourceNeverGoesBack     == \A w \in written : w.token >= w.newest

TokensGrow     == [][\A t \in Tasks : task'[t].token >= task[t].token]_vars
FinishedIsFinal == [][\A t \in Tasks : task[t].state \in Finished => task'[t] = task[t]]_vars

(* This one does not hold. A worker without a lease can write until the resource
   has seen the next token, and no scheduler can prevent it. *)
OnlyTheHolderWrites == \A w \in written : w.held
=============================================================================
