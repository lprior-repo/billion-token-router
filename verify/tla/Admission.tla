----------------------------- MODULE Admission -----------------------------
EXTENDS Naturals

CONSTANTS WINDOW, TEMPLATE_MARGIN, MIN_ROOM, REPLY, GuardNoReplay, GuardCompactFresh

VARIABLES
    phase, id, headerPresent, headerValid, headerValue, estimate, requested,
    context, source, room, budgetPresent, budgetValue, dispatched, committed,
    billed, responded, finished, dispatchCount, replayed, compacted, fresh,
    usageTiming

vars == <<phase, id, headerPresent, headerValid, headerValue, estimate,
    requested, context, source, room, budgetPresent, budgetValue, dispatched,
    committed, billed, responded, finished, dispatchCount, replayed, compacted,
    fresh, usageTiming>>

Phases == {"Idle", "Arrive", "Admit", "Dispatch", "Committed", "UsageCommitted",
    "Responded", "Finished", "Refused", "Replayed"}
SourceValues == {"None", "Header", "Estimate"}
TimingValues == {"None", "BeforeResponse", "AfterResponse"}
ContextValues == {0, 125951, 125952, 125953, 131072, 2147483647}
HeaderValues == ContextValues
EstimateValues == ContextValues
RequestedValues == {0, 1, 1024, 16384, 16385, 2147483647}
CompactedValues == {0, 125951, 125952}
CONTEXT_LIMIT == WINDOW - TEMPLATE_MARGIN - MIN_ROOM

SaturatingSub(x, y) == IF x > y THEN x - y ELSE 0
RoomFor(c) == SaturatingSub(SaturatingSub(WINDOW, c), TEMPLATE_MARGIN)
Max(a, b) == IF a > b THEN a ELSE b
Min(a, b, c) == IF a < b THEN IF a < c THEN a ELSE c ELSE IF b < c THEN b ELSE c
BudgetPresent(c) == RoomFor(c) >= MIN_ROOM
BudgetFor(c, r) == IF BudgetPresent(c) THEN Min(RoomFor(c), REPLY, Max(r, 1)) ELSE 0

Init ==
    /\ phase = "Idle"
    /\ id = 1
    /\ headerPresent = FALSE
    /\ headerValid = FALSE
    /\ headerValue = 0
    /\ estimate = 0
    /\ requested = 1
    /\ context = 0
    /\ source = "None"
    /\ room = 0
    /\ budgetPresent = FALSE
    /\ budgetValue = 0
    /\ dispatched = FALSE
    /\ committed = FALSE
    /\ billed = FALSE
    /\ responded = FALSE
    /\ finished = FALSE
    /\ dispatchCount = 0
    /\ replayed = FALSE
    /\ compacted = FALSE
    /\ fresh = FALSE
    /\ usageTiming = "None"

Arrive ==
    /\ phase = "Idle"
    /\ \E hp \in BOOLEAN, hv \in BOOLEAN, hval \in HeaderValues,
        est \in EstimateValues, req \in RequestedValues :
        /\ hv => hp
        /\ headerPresent' = hp
        /\ headerValid' = hv
        /\ headerValue' = hval
        /\ estimate' = est
        /\ requested' = req
        /\ context' = IF hv THEN hval ELSE est
        /\ source' = IF hv THEN "Header" ELSE "Estimate"
        /\ room' = RoomFor(IF hv THEN hval ELSE est)
        /\ budgetPresent' = BudgetPresent(IF hv THEN hval ELSE est)
        /\ budgetValue' = BudgetFor(IF hv THEN hval ELSE est, req)
        /\ phase' = "Arrive"
    /\ UNCHANGED <<id, dispatched, committed, billed, responded, finished,
        dispatchCount, replayed, compacted, fresh, usageTiming>>

Admit ==
    /\ phase = "Arrive"
    /\ budgetPresent
    /\ phase' = "Admit"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, billed, responded, finished, dispatchCount, replayed, compacted,
        fresh, usageTiming>>

Dispatch ==
    /\ phase = "Admit"
    /\ dispatched' = TRUE
    /\ dispatchCount' = 1
    /\ phase' = "Dispatch"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, committed,
        billed, responded, finished, replayed, compacted, fresh, usageTiming>>

CommitReply ==
    /\ phase = "Dispatch"
    /\ committed' = TRUE
    /\ phase' = "Committed"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        billed, responded, finished, dispatchCount, replayed, compacted, fresh,
        usageTiming>>

UsageBeforeResponse ==
    /\ phase = "Committed"
    /\ ~billed
    /\ billed' = TRUE
    /\ usageTiming' = "BeforeResponse"
    /\ phase' = "UsageCommitted"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, responded, finished, dispatchCount, replayed, compacted, fresh>>

Respond ==
    /\ phase \in {"Committed", "UsageCommitted"}
    /\ ~responded
    /\ responded' = TRUE
    /\ phase' = "Responded"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, billed, finished, dispatchCount, replayed, compacted, fresh,
        usageTiming>>

UsageAfterResponse ==
    /\ phase = "Responded"
    /\ responded
    /\ ~billed
    /\ billed' = TRUE
    /\ usageTiming' = "AfterResponse"
    /\ phase' = "UsageCommitted"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, responded, finished, dispatchCount, replayed, compacted, fresh>>

Finish ==
    /\ phase \in {"Responded", "UsageCommitted"}
    /\ responded
    /\ ~finished
    /\ finished' = TRUE
    /\ phase' = "Finished"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, billed, responded, dispatchCount, replayed, compacted, fresh,
        usageTiming>>

Refuse ==
    /\ phase = "Arrive"
    /\ ~budgetPresent
    /\ phase' = "Refused"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, billed, responded, finished, dispatchCount, replayed, compacted,
        fresh, usageTiming>>

CompactFresh ==
    /\ phase = "Refused"
    /\ \E c \in CompactedValues :
        /\ id' = 2
        /\ compacted' = TRUE
        /\ fresh' \in BOOLEAN
        /\ (GuardCompactFresh => fresh')
        /\ headerPresent' = FALSE
        /\ headerValid' = FALSE
        /\ headerValue' = 0
        /\ estimate' = c
        /\ requested' = 1
        /\ context' = c
        /\ source' = "Estimate"
        /\ room' = RoomFor(c)
        /\ budgetPresent' = BudgetPresent(c)
        /\ budgetValue' = BudgetFor(c, 1)
        /\ phase' = "Arrive"
    /\ UNCHANGED <<dispatched, committed, billed, responded, finished,
        dispatchCount, replayed, usageTiming>>

Replay ==
    /\ phase \in {"Committed", "UsageCommitted", "Responded", "Finished"}
    /\ ~GuardNoReplay
    /\ dispatchCount' = 2
    /\ replayed' = TRUE
    /\ phase' = "Replayed"
    /\ UNCHANGED <<id, headerPresent, headerValid, headerValue, estimate,
        requested, context, source, room, budgetPresent, budgetValue, dispatched,
        committed, billed, responded, finished, compacted, fresh, usageTiming>>

Terminal == phase \in {"Finished", "Refused", "Replayed"} /\ UNCHANGED vars

Next == Arrive \/ Admit \/ Dispatch \/ CommitReply \/ UsageBeforeResponse
    \/ Respond \/ UsageAfterResponse \/ Finish \/ Refuse \/ CompactFresh \/ Replay
    \/ Terminal

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ phase \in Phases
    /\ id \in {1, 2}
    /\ headerPresent \in BOOLEAN
    /\ headerValid \in BOOLEAN
    /\ headerValue \in HeaderValues
    /\ estimate \in EstimateValues
    /\ requested \in RequestedValues
    /\ context \in ContextValues
    /\ source \in SourceValues
    /\ room \in 0..WINDOW
    /\ budgetPresent \in BOOLEAN
    /\ budgetValue \in 0..REPLY
    /\ dispatched \in BOOLEAN
    /\ committed \in BOOLEAN
    /\ billed \in BOOLEAN
    /\ responded \in BOOLEAN
    /\ finished \in BOOLEAN
    /\ dispatchCount \in 0..2
    /\ replayed \in BOOLEAN
    /\ compacted \in BOOLEAN
    /\ fresh \in BOOLEAN
    /\ usageTiming \in TimingValues

ContextSelection ==
    phase /= "Idle" =>
        /\ headerValid => headerPresent
        /\ headerValid => source = "Header" /\ context = headerValue
        /\ (~headerValid => source = "Estimate" /\ context = estimate)

ReplyBudgetExact ==
    phase /= "Idle" =>
        /\ room = RoomFor(context)
        /\ budgetPresent = BudgetPresent(context)
        /\ budgetValue = BudgetFor(context, requested)

AdmitBeforeDispatch ==
    /\ dispatched => budgetPresent
    /\ phase = "Admit" => budgetPresent
    /\ phase = "Dispatch" => dispatchCount = 1

RefusalBeforeDispatch ==
    /\ phase = "Refused" => ~dispatched /\ ~committed /\ ~billed /\ dispatchCount = 0
    /\ ~budgetPresent => phase \in {"Idle", "Arrive", "Refused"} /\ ~dispatched

CommittedUsageTiming ==
    /\ billed => committed /\ usageTiming \in {"BeforeResponse", "AfterResponse"}
    /\ usageTiming = "AfterResponse" => responded
    /\ usageTiming = "BeforeResponse" => committed

NoBilledReplay ==
    /\ (committed \/ billed) => dispatchCount = 1 /\ ~replayed
    /\ replayed => dispatchCount = 2 /\ (committed \/ billed)

CompactedFreshOnly ==
    /\ id = 2 => compacted /\ fresh /\ context <= CONTEXT_LIMIT
    /\ phase = "Admit" => id = 1 \/ (id = 2 /\ compacted /\ fresh)

=============================================================================
