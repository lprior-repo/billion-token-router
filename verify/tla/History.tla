---------------------------- MODULE History ----------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANTS Cap, TTL, GuardFinal, GuardReplay, AtMax
VARIABLES phase, headers, q, saved, swapped, sends, dropped, sawFinal,
          worker, pid, id, admission, admissionAt, now, backed, finalAt, watermark
vars == <<phase, headers, q, saved, swapped, sends, dropped, sawFinal,
          worker, pid, id, admission, admissionAt, now, backed, finalAt, watermark>>
Terminal == {"failed", "done"}
States == Terminal \cup {"open"}
Snapshot == [pid: 0..1, id: 0..1, admission: 0..1,
             at: 0..AtMax, status: States]
Empty == [pid |-> 0, id |-> 0, admission |-> 0, at |-> 0, status |-> "empty"]
NoFinal == AtMax + 1
ClockMax == AtMax + TTL
AdmissionTime(a) == IF a = 0 THEN 0 ELSE 2
Base == IF saved = Empty THEN admissionAt ELSE saved.at
Elapsed(clock, at) == IF clock < at THEN 0
                      ELSE IF clock - at >= TTL THEN TTL
                      ELSE clock - at
Effective == IF now > watermark THEN now ELSE watermark
age == Elapsed(Effective, Base)
Expired == Effective >= Base /\ Effective - Base >= TTL
SnapshotExpired(s) == Effective >= s.at /\ Effective - s.at >= TTL
Supersedes(oldAt, oldFinal, newAt, newFinal) ==
    newAt > oldAt \/ (newAt = oldAt /\ (~GuardFinal \/ ~oldFinal \/ newFinal))
Init == /\ phase = "new" /\ headers = FALSE /\ q = <<>> /\ saved = Empty
        /\ swapped = FALSE /\ sends = 0 /\ dropped = FALSE /\ sawFinal = FALSE
        /\ worker = 0 /\ pid = 0 /\ id = 0 /\ admission = 0 /\ admissionAt = 0
        /\ now = 0 /\ backed = FALSE /\ watermark = 0
        /\ finalAt = [a \in 0..1 |-> NoFinal]
Push(v, at) == IF Len(q) < Cap
               THEN /\ q' = Append(q, [pid |-> pid, id |-> id,
                                      admission |-> admission,
                                      at |-> at, status |-> v])
                    /\ dropped' = dropped
               ELSE /\ UNCHANGED q
                    /\ dropped' = TRUE
PushAny(v) == Push(v, admissionAt)
Dispatch == /\ (phase = "new" \/ (~GuardReplay /\ phase = "failed" /\ sends = 1))
            /\ phase' = "open" /\ sends' = sends + 1
            /\ UNCHANGED <<headers,q,saved,swapped,dropped,sawFinal,
                          worker,pid,id,admission,admissionAt,now,backed,finalAt,watermark>>
Headers == /\ phase \in States /\ ~headers /\ headers' = TRUE
           /\ PushAny(phase)
           /\ UNCHANGED <<phase,saved,swapped,sends,sawFinal,
                         worker,pid,id,admission,admissionAt,now,backed,finalAt,watermark>>
Finish == /\ phase = "open" /\ phase' \in Terminal
          /\ IF headers THEN PushAny(phase') ELSE UNCHANGED <<q,dropped>>
          /\ UNCHANGED <<headers,saved,swapped,sends,sawFinal,
                        worker,pid,id,admission,admissionAt,now,backed,finalAt,watermark>>
Delayed == /\ headers /\ phase \in Terminal /\ Len(q) < Cap
           /\ PushAny("open")
           /\ UNCHANGED <<phase,headers,saved,swapped,sends,sawFinal,
                         worker,pid,id,admission,admissionAt,now,backed,finalAt,watermark>>
Write == /\ q # <<>>
         /\ LET v == Head(q)
                replace == IF saved = Empty THEN TRUE
                           ELSE Supersedes(saved.at, saved.status \in Terminal,
                                           v.at, v.status \in Terminal)
                accepted == ~SnapshotExpired(v) /\ replace
                newSaved == IF accepted THEN v ELSE saved
            IN /\ q' = Tail(q)
               /\ saved' = newSaved
               /\ finalAt' = IF accepted /\ v.status \in Terminal
                             THEN [finalAt EXCEPT ![v.admission] =
                                   IF finalAt[v.admission] = NoFinal \/
                                      finalAt[v.admission] < v.at
                                   THEN v.at ELSE finalAt[v.admission]]
                             ELSE finalAt
               /\ sawFinal' = IF accepted /\ v.status \in Terminal
                                  /\ v.admission = admission
                              THEN TRUE ELSE sawFinal
               /\ UNCHANGED <<phase,headers,swapped,sends,dropped,
                             worker,pid,id,admission,admissionAt,now,backed,watermark>>
Loss == /\ q # <<>> /\ q' = Tail(q) /\ dropped' = TRUE
        /\ UNCHANGED <<phase,headers,saved,swapped,sends,sawFinal,
                      worker,pid,id,admission,admissionAt,now,backed,finalAt,watermark>>
Swap == /\ ~swapped /\ now = 2 /\ swapped' = TRUE
        /\ worker' = 1 - worker
        /\ admission' = admission + 1
        /\ admissionAt' = now
        /\ phase' = "new" /\ headers' = FALSE /\ sends' = 0
        /\ sawFinal' = FALSE
        /\ UNCHANGED <<q,saved,pid,id,dropped,now,backed,finalAt,watermark>>
Tick == /\ now < ClockMax /\ now' = now + 1
        /\ UNCHANGED <<phase,headers,q,saved,swapped,sends,dropped,sawFinal,
                      worker,pid,id,admission,admissionAt,backed,finalAt,watermark>>
Back == /\ ~backed /\ now > 0
        /\ now' = now - 1 /\ backed' = TRUE
        /\ UNCHANGED <<phase,headers,q,saved,swapped,sends,dropped,sawFinal,
                      worker,pid,id,admission,admissionAt,finalAt,watermark>>
Prune == /\ Expired /\ saved' = Empty
         /\ watermark' = IF saved = Empty THEN watermark ELSE Effective
         /\ UNCHANGED <<phase,headers,q,swapped,sends,dropped,sawFinal,
                       worker,pid,id,admission,admissionAt,now,backed,finalAt>>
Next == Dispatch \/ Headers \/ Finish \/ Delayed \/ Write \/ Loss \/ Swap
        \/ Tick \/ Back \/ Prune
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Prune)
TypeOK == /\ phase \in States \cup {"new"}
          /\ IF saved = Empty THEN TRUE ELSE saved \in Snapshot
          /\ q \in Seq(Snapshot) /\ Len(q) <= Cap
          /\ {headers,swapped,dropped,sawFinal,backed} \subseteq BOOLEAN
          /\ worker \in 0..1
          /\ pid = 0 /\ id = 0
          /\ admission \in 0..1
          /\ admissionAt = AdmissionTime(admission)
          /\ now \in 0..ClockMax /\ watermark \in 0..ClockMax
          /\ finalAt \in [0..1 -> 0..NoFinal]
          /\ age \in 0..TTL
NoRegression == IF saved = Empty THEN TRUE
                ELSE IF saved.status # "open" THEN TRUE
                ELSE finalAt[saved.admission] = NoFinal \/
                     finalAt[saved.admission] < saved.at
NoReplay == sends <= 1
EventuallyClean == <>[](age = TTL /\ saved = Empty)
=============================================================================
