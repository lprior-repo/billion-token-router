---------------------------- MODULE Pages ----------------------------
EXTENDS Naturals, Sequences, TLC

CONSTANTS CountCap, ByteCap, ScanCap, TimestampOnly
ASSUME CapsPositive == CountCap > 0 /\ ByteCap > 0 /\ ScanCap > 0
ASSUME RecordFits == \A r \in [kind : {"trace", "metrics"}, at : 1..3, tie : 1..2] :
    (IF r.at = 1 THEN 2 ELSE 1) <= ByteCap

Kinds == {"trace", "metrics"}
Keys == [kind : Kinds, at : 1..3, tie : 1..2]
KeysFor(k) == {r \in Keys : r.kind = k}
Size(r) == IF r.at = 1 THEN 2 ELSE 1

KeyLess(a, b) ==
    /\ a.kind = b.kind
    /\ \/ a.at < b.at
       \/ a.at = b.at /\ a.tie < b.tie

MaxKey(S) == CHOOSE k \in S : \A j \in S : ~KeyLess(k, j)
Last(s) == s[Len(s)]

Eligible(S, cursor) ==
    IF cursor = <<>>
    THEN S
    ELSE {r \in S :
        \/ TimestampOnly /\ r.at < cursor[1].at
        \/ ~TimestampOnly /\ KeyLess(r, cursor[1])}

RECURSIVE PageFrom(_, _, _, _)
PageFrom(S, count, bytes, scan) ==
    IF S = {} \/ count = CountCap \/ scan = ScanCap
    THEN [keys |-> <<>>, bytes |-> bytes, scanned |-> scan]
    ELSE
        LET k == MaxKey(S)
        IN IF bytes + Size(k) > ByteCap
           THEN [keys |-> <<>>, bytes |-> bytes, scanned |-> scan + 1]
           ELSE LET tail == PageFrom(S \ {k}, count + 1, bytes + Size(k), scan + 1)
                IN [keys |-> <<k>> \o tail.keys,
                    bytes |-> tail.bytes,
                    scanned |-> tail.scanned]

RECURSIVE SumSizes(_)
SumSizes(s) == IF s = <<>> THEN 0 ELSE Size(Head(s)) + SumSizes(Tail(s))

VARIABLES history, kind, cursor, emitted, page, pageBytes, scanned, done
vars == <<history, kind, cursor, emitted, page, pageBytes, scanned, done>>

Init ==
    \E k \in Kinds :
        /\ kind = k
        /\ history \in SUBSET KeysFor(k)
        /\ cursor = <<>>
        /\ emitted = <<>>
        /\ page = <<>>
        /\ pageBytes = 0
        /\ scanned = 0
        /\ done = FALSE

Read ==
    /\ ~done
    /\ LET p == PageFrom(Eligible(history, cursor), 0, 0, 0)
       IN /\ cursor' = IF p.keys = <<>> THEN <<>> ELSE <<Last(p.keys)>>
          /\ emitted' = emitted \o p.keys
          /\ page' = p.keys
          /\ pageBytes' = p.bytes
          /\ scanned' = p.scanned
          /\ done' = (p.keys = <<>>)
          /\ UNCHANGED <<history, kind>>

Finish ==
    /\ done
    /\ UNCHANGED vars

Next == Read \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Read)

EmittedSet == {emitted[i] : i \in 1..Len(emitted)}
Pending == history \ EmittedSet

PageSuffix ==
    \A i \in 1..Len(page) :
        page[i] = emitted[Len(emitted) - Len(page) + i]

CursorMatches ==
    IF done
    THEN cursor = <<>>
    ELSE IF Len(emitted) = 0
         THEN cursor = <<>>
         ELSE cursor = <<Last(emitted)>>

TypeOK ==
    /\ kind \in Kinds
    /\ history \subseteq KeysFor(kind)
    /\ emitted \in Seq(history)
    /\ page \in Seq(history)
    /\ cursor \in Seq(history)
    /\ Len(cursor) <= 1
    /\ done \in BOOLEAN
    /\ pageBytes \in 0..ByteCap
    /\ scanned \in 0..ScanCap
    /\ pageBytes = SumSizes(page)
    /\ scanned >= Len(page)
    /\ PageSuffix
    /\ CursorMatches

NoDuplicates ==
    \A i, j \in 1..Len(emitted) : emitted[i] = emitted[j] => i = j

Descending ==
    \A i \in 1..(Len(emitted) - 1) : KeyLess(emitted[i + 1], emitted[i])

NoOmissionAtRest ==
    done => EmittedSet = history

CursorPartition ==
    IF cursor = <<>>
    THEN TRUE
    ELSE \A r \in Pending : KeyLess(r, cursor[1])

PageCaps ==
    /\ Len(page) <= CountCap
    /\ pageBytes <= ByteCap
    /\ scanned <= ScanCap

Exhaustion == <>done

=============================================================================
