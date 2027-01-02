----------------------------- MODULE Pacing -----------------------------
EXTENDS Naturals
CONSTANT Base
Venue == {0,1}
Ceiling == 50 * Base
Floor == Base \div 20
Min(a,b) == IF a <= b THEN a ELSE b
Max(a,b) == IF a >= b THEN a ELSE b
VARIABLES rate, streak, paused, steps, active, busy, healthy
vars == <<rate,streak,paused,steps,active,busy,healthy>>
Init == /\ active \in Venue /\ busy \in BOOLEAN /\ steps = 0
        /\ \E r \in {Floor,Base \div 10 - 1, Base \div 10, Base - 1, Base, Ceiling - 1, Ceiling},
               n \in {0,4,9,19,59}, h \in {0,59,60} :
            /\ healthy = [v \in Venue |-> IF v = active THEN Max(h,n) ELSE 0]
            /\ rate = [v \in Venue |-> IF v = active THEN r ELSE Base]
            /\ streak = [v \in Venue |-> IF v = active THEN n ELSE 0]
            /\ n < (IF r < Base \div 10 THEN 60 ELSE IF r < Base THEN 10 ELSE 20)
        /\ paused = [v \in Venue |-> FALSE]
Throttle(v,s) == /\ paused' = [paused EXCEPT ![v] = TRUE]
                 /\ healthy' = [healthy EXCEPT ![v] = IF paused[v] THEN @ ELSE 0]
                 /\ LET reduced == IF healthy[v] >= 60 THEN (rate[v]*4) \div 5 ELSE rate[v] \div 2
                    IN rate' = [rate EXCEPT ![v] = IF paused[v] THEN @ ELSE Min(@,Max(reduced, IF s = 429 THEN Floor ELSE Base \div 10))]
                 /\ streak' = [streak EXCEPT ![v] = IF s = 429 \/ ~paused[v] THEN 0 ELSE @]
Commit(v) == LET r == rate[v]
                 high == r >= Base
                 deep == r < Base \div 10
                 stop == high /\ (~busy \/ r >= Ceiling)
                 needed == IF high THEN 20 ELSE IF busy THEN 5 ELSE IF deep THEN 60 ELSE 10
                 grow == ~stop /\ streak[v]+1 >= needed
                 inc == IF deep THEN Base \div 100 ELSE Base \div 10
             IN /\ ~paused[v] /\ UNCHANGED paused
                /\ healthy' = [healthy EXCEPT ![v] = Min(60,@+1)]
                /\ rate' = [rate EXCEPT ![v] = IF grow THEN Min(r+inc,IF high THEN Ceiling ELSE Base) ELSE r]
                /\ streak' = [streak EXCEPT ![v] = IF stop \/ grow THEN 0 ELSE @+1]
Tick(v) == /\ paused[v] /\ paused' = [paused EXCEPT ![v] = FALSE] /\ UNCHANGED <<rate,streak,healthy>>
Step == /\ steps < 4 /\ steps' = steps+1 /\ active' = active /\ busy' \in BOOLEAN
        /\ (Throttle(active,429) \/ Throttle(active,503) \/ Commit(active) \/ Tick(active) \/ UNCHANGED <<rate,streak,paused,healthy>>)
Recover == /\ steps = 4 /\ UNCHANGED <<steps,active>> /\ busy' = TRUE
           /\ (Tick(active) \/ Commit(active))
Next == Step \/ Recover
Spec == Init /\ [][Next]_vars /\ WF_vars(Step) /\ WF_vars(Recover)
TypeOK == /\ rate \in [Venue -> Floor..Ceiling] /\ paused \in [Venue -> BOOLEAN]
          /\ healthy \in [Venue -> 0..60]
          /\ streak \in [Venue -> 0..59] /\ steps \in 0..4
Isolation == healthy[1-active] = 0 /\ rate[1-active] = Base /\ streak[1-active] = 0 /\ ~paused[1-active]
Safe == [][(paused[active] => rate' = rate) /\ (rate'[active] > Base /\ rate'[active] > rate[active] => busy /\ streak[active] = 19)]_vars
Progress == <>[](steps = 4 /\ ~paused[active] /\ rate[active] = Ceiling)
=============================================================================
