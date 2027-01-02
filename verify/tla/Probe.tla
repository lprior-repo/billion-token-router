------------------------------ MODULE Probe ------------------------------
EXTENDS Naturals
CONSTANT LatestOnly
Ids == 1..3
VARIABLES wave, recovering, started, trying, pending, wait, committed
vars == <<wave, recovering, started, trying, pending, wait, committed>>
Init == /\ wave = 1 /\ recovering = TRUE /\ started = [i \in Ids |-> 0]
        /\ trying = {} /\ pending = 0 /\ wait = 0 /\ committed = {}
Blocked == pending \in trying /\ wait > 0
Start(i) == /\ recovering /\ ~Blocked /\ started[i] = 0
            /\ started' = [started EXCEPT ![i] = wave]
            /\ trying' = trying \cup {i} /\ pending' = i /\ wait' = 2
            /\ UNCHANGED <<wave,recovering,committed>>
Tick == /\ wait > 0 /\ wait' = wait - 1
        /\ UNCHANGED <<wave,recovering,started,trying,pending,committed>>
SupplyFault == /\ wave = 1 /\ wave' = 2 /\ recovering' = TRUE
               /\ UNCHANGED <<started,trying,pending,wait,committed>>
Finish(i,ok) == /\ i \in trying /\ trying' = trying \ {i}
                /\ committed' = IF ok THEN committed \cup {i} ELSE committed
                /\ LET release == ok /\ started[i] = wave /\ (~LatestOnly \/ i = pending)
                   IN /\ recovering' = (recovering /\ ~release)
                      /\ pending' = IF release THEN 0 ELSE pending
                      /\ wait' = IF release THEN 0 ELSE wait
                /\ UNCHANGED <<wave,started>>
Next == Tick \/ SupplyFault \/ (\E i \in Ids : Start(i) \/ (\E ok \in BOOLEAN : Finish(i,ok))) \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
TypeOK == /\ wave \in 1..2 /\ recovering \in BOOLEAN /\ pending \in 0..3
          /\ wait \in 0..2 /\ started \in [Ids -> 0..2]
          /\ trying \subseteq Ids /\ committed \subseteq Ids /\ trying \cap committed = {}
ReleaseOnCommit == recovering = (~(\E i \in committed : started[i] = wave))
RespectWait == [][Blocked => started' = started]_vars
=============================================================================
