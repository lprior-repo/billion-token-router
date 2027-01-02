---------------------------- MODULE History ----------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANTS Cap, TTL, GuardFinal, GuardReplay
VARIABLES phase, headers, q, saved, age, swapped, sends, dropped, sawFinal
vars == <<phase, headers, q, saved, age, swapped, sends, dropped, sawFinal>>
Terminal == {"failed", "done"}
States == Terminal \cup {"open"}
Init == /\ phase = "new" /\ headers = FALSE /\ q = <<>> /\ saved = "none"
        /\ age = 0 /\ swapped = FALSE /\ sends = 0 /\ dropped = FALSE /\ sawFinal = FALSE
Push(v) == IF Len(q) < Cap
           THEN /\ q' = Append(q,v) /\ UNCHANGED dropped
           ELSE /\ UNCHANGED q /\ dropped' = TRUE
Dispatch == /\ (phase = "new" \/ (~GuardReplay /\ phase = "failed" /\ sends = 1))
            /\ phase' = "open" /\ sends' = sends + 1
            /\ UNCHANGED <<headers,q,saved,age,swapped,dropped,sawFinal>>
Headers == /\ phase \in States /\ ~headers /\ headers' = TRUE /\ Push(phase)
           /\ UNCHANGED <<phase,saved,age,swapped,sends,sawFinal>>
Finish == /\ phase = "open" /\ phase' \in Terminal
          /\ IF headers THEN Push(phase') ELSE UNCHANGED <<q,dropped>>
          /\ UNCHANGED <<headers,saved,age,swapped,sends,sawFinal>>
Delayed == /\ headers /\ phase \in Terminal /\ Len(q) < Cap /\ Push("open")
           /\ UNCHANGED <<phase,headers,saved,age,swapped,sends,sawFinal>>
Write == /\ q # <<>> /\ q' = Tail(q)
         /\ LET v == Head(q) IN
            /\ saved' = IF age >= TTL \/ (GuardFinal /\ saved \in Terminal /\ v = "open")
                         THEN saved ELSE v
            /\ sawFinal' = (sawFinal \/ (age < TTL /\ v \in Terminal))
         /\ UNCHANGED <<phase,headers,age,swapped,sends,dropped>>
Loss == /\ q # <<>> /\ q' = Tail(q) /\ dropped' = TRUE
        /\ UNCHANGED <<phase,headers,saved,age,swapped,sends,sawFinal>>
Swap == /\ ~swapped /\ swapped' = TRUE
        /\ UNCHANGED <<phase,headers,q,saved,age,sends,dropped,sawFinal>>
Tick == /\ age < TTL /\ age' = age + 1
        /\ UNCHANGED <<phase,headers,q,saved,swapped,sends,dropped,sawFinal>>
Prune == /\ age = TTL /\ saved' = "none"
         /\ UNCHANGED <<phase,headers,q,age,swapped,sends,dropped,sawFinal>>
Next == Dispatch \/ Headers \/ Finish \/ Delayed \/ Write \/ Loss \/ Swap \/ Tick \/ Prune
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Prune)
TypeOK == /\ phase \in States \cup {"new"} /\ saved \in States \cup {"none"}
          /\ age \in 0..TTL /\ sends \in 0..2 /\ q \in Seq(States) /\ Len(q) <= Cap
          /\ {headers,swapped,dropped,sawFinal} \subseteq BOOLEAN
NoRegression == sawFinal /\ age < TTL => saved \in Terminal
NoReplay == sends <= 1
EventuallyClean == <>[](age = TTL /\ saved = "none")
=============================================================================
