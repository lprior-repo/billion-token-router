---------------------------- MODULE Scheduler ----------------------------
EXTENDS Naturals, FiniteSets, Sequences
CONSTANTS Serial, SkipRecheck, AllowReplay
Jobs == 1..3
Venues == 1..2
Root(j) == IF j = 2 THEN 2 ELSE 1
Cap == 2
VARIABLES queue, phase, route, tried, turn, gate, disturbed, sealed, generation
vars == <<queue,phase,route,tried,turn,gate,disturbed,sealed,generation>>
Init == /\ queue = <<1,2,3>> /\ turn = 1 /\ generation = 1
        /\ phase = [j \in Jobs |-> "wait"] /\ route = [j \in Jobs |-> 0]
        /\ tried = [j \in Jobs |-> 0] /\ sealed = {} /\ disturbed = FALSE
        /\ gate = [v \in Venues |-> "open"]
Reserved(v) == {j \in Jobs : phase[j] = "grant" /\ route[j] = v}
Busy == {j \in Jobs : phase[j] \in {"grant","trying","stream"}}
Cost(v) == IF gate[v] = "price" THEN 51 ELSE 50
Fits(j,v) == /\ (j # 3 \/ v = 1) /\ tried[j] # v /\ Cost(v) <= 50
             /\ gate[v] = "open"
Ready(j,v) == phase[j] = "wait" /\ Fits(j,v) /\ Reserved(v) = {}
Runnable == {i \in 1..Len(queue) : \E v \in Venues : Ready(queue[i],v)}
Preferred == {i \in Runnable : Root(queue[i]) = turn}
Candidates == IF Preferred = {} THEN Runnable ELSE Preferred
First == CHOOSE i \in Candidates : \A k \in Candidates : i <= k
Remove(j) == SelectSeq(queue,LAMBDA k : k # j)
Grant(j,v) == /\ Cardinality(Busy) < Cap /\ Candidates # {} /\ j = queue[First]
              /\ (~Serial \/ (\A u \in Venues : Reserved(u) = {})) /\ Ready(j,v)
              /\ phase' = [phase EXCEPT ![j] = "grant"]
              /\ route' = [route EXCEPT ![j] = v]
              /\ UNCHANGED <<queue,tried,turn,gate,disturbed,sealed,generation>>
Resolve(j) == /\ phase[j] = "grant"
              /\ LET sent == SkipRecheck \/ Fits(j,route[j])
                 IN /\ phase' = [phase EXCEPT ![j] = IF sent THEN "trying" ELSE "wait"]
                    /\ queue' = IF sent THEN Remove(j) ELSE queue
                    /\ turn' = IF sent THEN 3 - Root(j) ELSE turn
                    /\ route' = [route EXCEPT ![j] = IF sent THEN @ ELSE 0]
              /\ UNCHANGED <<tried,gate,disturbed,sealed,generation>>
Commit(j) == /\ phase[j] = "trying" /\ phase' = [phase EXCEPT ![j] = "stream"]
             /\ sealed' = sealed \cup {j}
             /\ UNCHANGED <<queue,route,tried,turn,gate,disturbed,generation>>
Retry(j) == /\ (phase[j] = "trying" \/ (AllowReplay /\ j \in sealed)) /\ tried[j] = 0 /\ j # 3
            /\ tried' = [tried EXCEPT ![j] = route[j]] /\ queue' = Append(queue,j)
            /\ phase' = [phase EXCEPT ![j] = "wait"] /\ route' = [route EXCEPT ![j] = 0]
            /\ UNCHANGED <<turn,gate,disturbed,sealed,generation>>
End(j) == /\ phase[j] # "done" /\ phase' = [phase EXCEPT ![j] = "done"]
          /\ queue' = Remove(j) /\ route' = [route EXCEPT ![j] = 0]
          /\ sealed' = IF phase[j] = "trying" THEN sealed \cup {j} ELSE sealed
          /\ UNCHANGED <<tried,turn,gate,disturbed,generation>>
Disturb(v) == /\ ~disturbed /\ disturbed' = TRUE
              /\ \E g \in {"price","cooldown","probe","pacing"} : gate' = [gate EXCEPT ![v] = g]
              /\ UNCHANGED <<queue,phase,route,tried,turn,sealed,generation>>
Recover(v) == /\ gate[v] # "open" /\ gate' = [gate EXCEPT ![v] = "open"]
              /\ UNCHANGED <<queue,phase,route,tried,turn,disturbed,sealed,generation>>
Swap == /\ generation = 1 /\ generation' = 2 /\ \E j \in Jobs : phase[j] = "stream"
        /\ UNCHANGED <<queue,phase,route,tried,turn,gate,disturbed,sealed>>
Dispatch == \E j \in Jobs, v \in Venues : Grant(j,v)
Done == \A j \in Jobs : phase[j] = "done"
Next == Dispatch \/ Swap \/ (\E v \in Venues : Disturb(v) \/ Recover(v))
        \/ (\E j \in Jobs : Resolve(j) \/ Retry(j) \/ Commit(j) \/ End(j))
        \/ (Done /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Accounting == /\ Cardinality(Busy) <= Cap /\ \A v \in Venues : Cardinality(Reserved(v)) <= 1
              /\ {queue[i] : i \in 1..Len(queue)} = {j \in Jobs : phase[j] \in {"wait","grant"}}
              /\ Len(queue) = Cardinality({queue[i] : i \in 1..Len(queue)})
              /\ \A j \in Jobs : (j \in Busy) = (route[j] \in Venues)
NoIdle == (Cardinality(Busy) < Cap /\ Runnable # {}) => ENABLED Dispatch
NoReplay == \A j \in sealed : phase[j] \in {"stream","done"}
SafeStarts == [][\A j \in Jobs : (phase[j] = "grant" /\ phase'[j] = "trying") =>
              (Cost(route[j]) <= 50 /\ gate[route[j]] = "open" /\ route[j] # tried[j])]_vars
FairTurn == [][\A j \in Jobs : (phase[j] = "wait" /\ phase'[j] = "grant" /\ Preferred # {}) => Root(j) = turn]_vars
Pinned == [][generation # generation' => UNCHANGED <<phase,route,sealed>>]_vars
Isolation == [][\A v \in Venues : gate[v] # gate'[v] => gate[3-v] = gate'[3-v]]_vars
Drain == <>Done
=============================================================================
