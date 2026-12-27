------------------------------ MODULE HoldFlush ------------------------------
(* The hold and flush protocol of src/scrub/stream.rs. This is a model, not    *)
(* the shipped code. One symbol stands for a run of bytes:                     *)
(*   w  clean word      s  white space                                         *)
(*   K  the first 8 bytes of a key, prefix included     k  one more piece      *)
(*   B  "-----BEGIN .. PRIVATE KEY-----"   e  "-----END "   f  "KEY-----"      *)
(* The scanner finds K followed by at least two k, and B up to e f or the end. *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Limit,          \* symbols each channel may receive, e.g. <<5, 2>>
    Symbols,        \* symbols each channel may receive, as a tuple of sets
    MaxBlanks,      \* lines without text
    MaxHeld, Overlap, Context, SiblingWait, MaxQueued,
    MarkIncomplete, \* a flush redacts a key that is still incomplete
    KeepEndTail,    \* a flush remembers half of a private key's end line
    SkipAfterFlush, \* a flush at a key drops the rest of that token
    UsePii

VARIABLES src, st, out, gone, blanks, ended

vars == <<src, st, out, gone, blanks, ended>>

Channels == DOMAIN Limit
Token == {"w", "K", "k", "f", "L", "l", "d", "p"}
Sep == {"p", "s"}
Number == {"d"} \cup Sep
Mark == [i |-> 0, s |-> "M"]
Min(a, b) == IF a < b THEN a ELSE b
Max(a, b) == IF a > b THEN a ELSE b
Skipping(q, n) == SubSeq(q, n + 1, Len(q))

------------------------------------------------------------------------------
(* The scanner, and the difference between text before and after it. *)

RECURSIVE Run(_, _, _)
Run(q, at, set) ==
    IF at <= Len(q) /\ q[at].s \in set THEN 1 + Run(q, at + 1, set) ELSE 0

EndLine(q) == {j \in 1..Len(q) - 1 : q[j].s = "e" /\ q[j + 1].s = "f"}
First(set) == CHOOSE x \in set : \A y \in set : x <= y
Last(set) == CHOOSE x \in set : \A y \in set : x >= y

PhoneAt(t, a) ==
    /\ a + 4 <= Len(t)
    /\ t[a] = "d" /\ t[a + 2] = "d" /\ t[a + 4] = "d"
    /\ t[a + 1] \in Sep /\ t[a + 3] \in Sep
    /\ (a = 1 \/ t[a - 1] # "d")
    /\ (a <= 2 \/ t[a - 1] # "p" \/ t[a - 2] # "d")
    /\ (a <= 2 \/ t[a - 1] # "s" \/ t[a - 2] # "d" \/ "p" \in {t[a + 1], t[a + 3]})
    /\ (a + 5 > Len(t) \/ t[a + 5] # "d")
    /\ (a + 6 > Len(t) \/ t[a + 5] # "p" \/ t[a + 6] # "d")

Plain(q) == [i \in 1..Len(q) |-> q[i].s]

MatchLen(whole, at, flush) ==
    LET q == Skipping(whole, at - 1) IN
    IF q[1].s = "K" THEN
        LET n == 1 + Run(q, 2, {"k"})
        IN  IF n >= 3 \/ (flush /\ MarkIncomplete /\ n = Len(q)) THEN n ELSE 0
    ELSE IF q[1].s = "B" THEN
        IF EndLine(q) = {} THEN Len(q) ELSE First(EndLine(q)) + 1
    ELSE IF UsePii /\ q[1].s = "d" THEN
        IF PhoneAt(Plain(whole), at) THEN 5 ELSE 0
    ELSE IF q[1].s = "L" THEN
        LET n == 1 + Run(q, 2, {"l"})
        IN  IF n >= 2 \/ (flush /\ MarkIncomplete /\ n = Len(q)) THEN n ELSE 0
    ELSE 0

RECURSIVE CleanFrom(_, _, _)
CleanFrom(q, at, flush) ==
    IF at > Len(q) THEN <<>>
    ELSE LET n == MatchLen(q, at, flush)
         IN  IF n > 0 THEN <<Mark>> \o CleanFrom(q, at + n, flush)
             ELSE <<q[at]>> \o CleanFrom(q, at + 1, flush)
Clean(q, flush) == CleanFrom(q, 1, flush)

RECURSIVE Same(_, _)
Same(a, b) ==
    IF a # <<>> /\ b # <<>> /\ a[1] = b[1] THEN 1 + Same(Tail(a), Tail(b)) ELSE 0

Reverse(q) == [i \in 1..Len(q) |-> q[Len(q) + 1 - i]]
Prefix(a, b) == Same(a, b)
Suffix(a, b) ==
    LET p == Prefix(a, b) IN Same(Reverse(Skipping(a, p)), Reverse(Skipping(b, p)))

InsideKey(q) ==
    \E b \in 1..Len(q) : q[b].s = "B" /\ \A j \in b + 1..Len(q) : q[j].s \notin {"B", "e"}

SkipAtEnd(joined, flush) ==
    IF InsideKey(joined) THEN "PrivateKey"
    ELSE IF flush /\ joined[Len(joined)].s \in {"L", "l"} THEN "Literal"
    ELSE IF flush /\ ~SkipAfterFlush THEN "Nothing"
    ELSE "Token"

HalfSkip(joined) ==
    IF InsideKey(joined) THEN "PrivateKey"
    ELSE IF joined[Len(joined)].s \in {"l", "L"} THEN "Literal"
    ELSE "Token"

------------------------------------------------------------------------------
(* Stream::apply: spread a verdict over the undecided fragments, in order. *)

RECURSIVE Apply(_, _, _, _, _, _, _, _)
Apply(q, j, c, text, start, lo, hi, new) ==
    IF j > Len(q) \/ start = Len(text) THEN q
    ELSE IF q[j].c # c \/ q[j].u = 0 THEN Apply(q, j + 1, c, text, start, lo, hi, new)
    ELSE LET stop == Min(Len(text), start + q[j].u)
             cut == lo < stop /\ start < hi
             add == (IF start < lo THEN SubSeq(text, start + 1, Min(stop, lo)) ELSE <<>>)
                    \o (IF cut THEN new ELSE <<>>)
                    \o (IF stop > hi THEN SubSeq(text, Max(start, hi) + 1, stop) ELSE <<>>)
             line == [q[j] EXCEPT !.u = @ - (stop - start), !.t = @ \o add]
         IN  Apply([q EXCEPT ![j] = line], j + 1, c, text, stop, lo, hi,
                   IF cut THEN <<>> ELSE new)

(* Channel::decide *)
Decide(x, c, n, flush) ==
    IF n = 0 THEN x
    ELSE
    LET text == SubSeq(x.held[c], 1, n)
        sent == Len(x.ctx[c])
        joined == x.ctx[c] \o text
        clean == Clean(joined, flush)
        p == Prefix(joined, clean)
        z == Suffix(joined, clean)
        hit == clean # joined /\ z < n
        lo == IF hit THEN Max(p - sent, 0) ELSE 0
        hi == IF hit THEN n - z ELSE 0
        new == IF hit THEN SubSeq(clean, p + 1, Len(clean) - z) ELSE <<>>
        kept == IF hit THEN clean ELSE joined
        skip == IF ~hit \/ z > 0 THEN x.skip[c] ELSE SkipAtEnd(joined, flush)
    IN [x EXCEPT !.held[c] = Skipping(@, n),
                 !.ctx[c] = Skipping(kept, Max(Len(kept) - Context, 0)),
                 !.skip[c] = skip,
                 !.queue = Apply(@, 1, c, text, 0, lo, hi, new)]

(* Channel::continuation and Stream::drop_continuation *)
Drop(x, c, n) ==
    [x EXCEPT !.held[c] = Skipping(@, n),
              !.queue = Apply(@, 1, c, SubSeq(x.held[c], 1, n), 0, 0, n, <<>>)]

TokenRun(held) == Run(held, 1, {"K", "k", "w", "L", "l", "d", "p"})

LastDigit(q) ==
    IF \E j \in 1..Len(q) : q[j].s = "d" THEN Last({j \in 1..Len(q) : q[j].s = "d"}) ELSE 0

DropContinuation(x, c, last) ==
    LET held == x.held[c] IN
    CASE x.skip[c] = "Nothing" \/ held = <<>> -> x
      [] x.skip[c] = "Token" /\ held # <<>> ->
            LET n == TokenRun(held)
                over == n < Len(held)
            IN  Drop([x EXCEPT !.skip[c] = IF over THEN "Nothing" ELSE @,
                               !.ctx[c] = IF over /\ held[n + 1].s = "s" THEN <<>> ELSE @], c, n)
      [] x.skip[c] = "Literal" /\ held # <<>> ->
            LET n == Run(held, 1, {"l"})
            IN  Drop([x EXCEPT !.skip[c] = IF n < Len(held) THEN "Nothing" ELSE @], c, n)
      [] x.skip[c] = "Number" /\ held # <<>> ->
            LET run == Run(held, 1, Number)
            IN  Drop([x EXCEPT !.skip[c] = IF run < Len(held) THEN "Nothing" ELSE @],
                     c, LastDigit(SubSeq(held, 1, run)))
      [] x.skip[c] = "PrivateKey" /\ held # <<>> ->
            IF x.half[c] /\ held[1].s = "f" THEN
                Drop([x EXCEPT !.skip[c] = "Nothing", !.half[c] = FALSE], c, 1)
            ELSE IF EndLine(held) # {} THEN
                Drop([x EXCEPT !.skip[c] = "Nothing", !.half[c] = FALSE],
                     c, First(EndLine(held)) + 1)
            ELSE IF last THEN
                Drop([x EXCEPT !.half[c] = KeepEndTail /\ held[Len(held)].s = "e"],
                     c, Len(held))
            ELSE Drop([x EXCEPT !.half[c] = @ /\ Len(held) = 1], c, Len(held) - 1)

(* Channel::releasable, Channel::forced and Stream::extend *)
LiteralStart(held, end) ==
    LET across == {a \in 1..end :
                      /\ held[a].s = "L"
                      /\ LET stop == a + Run(held, a + 1, {"l"})
                         IN  stop > end \/ stop = Len(held)}
    IN  IF across = {} THEN end ELSE First(across) - 1

RECURSIVE Trimmed(_, _)
Trimmed(q, t) == IF t = 0 \/ q[t].s # "s" THEN t ELSE Trimmed(q, t - 1)

RECURSIVE WordStart(_, _)
WordStart(q, t) == IF t = 0 THEN 1 ELSE IF q[t].s = "s" THEN t + 1 ELSE WordStart(q, t - 1)

RECURSIVE NumericRun(_, _, _)
NumericRun(q, t, start) == IF t >= start /\ q[t].s \in {"d", "p"} THEN 1 + NumericRun(q, t - 1, start) ELSE 0

RECURSIVE NumberGroupsStart(_, _)
NumberGroupsStart(held, end) ==
    LET t == Trimmed(held, end)
        start == WordStart(held, t) - 1
        numeric == NumericRun(held, t, start + 1)
        from == t - numeric IN
    IF numeric = 0 THEN end
    ELSE IF from > start /\ held[from].s \in {"w", "K", "k", "L", "l"} THEN
        IF held[start + 1].s = "d" THEN NumberGroupsStart(held, start) ELSE start
    ELSE IF from > start THEN from
    ELSE NumberGroupsStart(held, from)

Releasable(x, c) ==
    IF x.skip[c] = "PrivateKey" THEN 0
    ELSE LET held == x.held[c]
             tail == Run(Reverse(held), 1, {"w", "K", "k", "B", "e", "f", "d", "p"})
             base == Len(held) - tail
             lo == IF UsePii THEN NumberGroupsStart(held, base) ELSE base IN
         LiteralStart(held, lo)

ForcedLen(x, c) ==
    LET joined == x.ctx[c] \o x.held[c]
        clean == Clean(joined, FALSE)
        after == IF clean = joined THEN Overlap ELSE Suffix(joined, clean)
    IN  Len(x.held[c]) - Min(Overlap, after)

RECURSIVE Extend(_, _)
Extend(x, c) ==
    LET y == DropContinuation(x, c, FALSE)
        ready == Releasable(y, c)
        forced == ready = 0 /\ Len(y.held[c]) > MaxHeld
        n == IF forced THEN ForcedLen(y, c) ELSE ready
        z == Decide(y, c, n, FALSE)
    IN  IF n = 0 THEN y
        ELSE Extend(IF forced /\ z.skip[c] = "Token" /\ z.held[c] # <<>>
                    THEN [z EXCEPT !.skip[c] = "Nothing"] ELSE z, c)

DecideAll(x, c) ==
    LET y == DropContinuation(x, c, TRUE) IN Decide(y, c, Len(y.held[c]), TRUE)

HalfRedact(x, c, joined) ==
    LET y == Decide(x, c, Len(x.held[c]), TRUE)
    IN  IF y.skip[c] = "PrivateKey" THEN y ELSE [y EXCEPT !.skip[c] = HalfSkip(joined)]

NumberEnding(joined, first) ==
    LET groups == Cardinality({j \in first..Len(joined) : joined[j].s = "d"})
        glued == \E j \in first..Len(joined) - 1 : joined[j].s = "d" /\ joined[j + 1].s = "d"
        rest == IF glued THEN <<>>
                ELSE IF groups = 1 THEN <<"p", "d", "p", "d">>
                ELSE IF groups = 2 THEN <<"p", "d">>
                ELSE <<>>
        ending == IF rest # <<>> /\ joined[Len(joined)].s \in Sep THEN Tail(rest) ELSE rest
    IN  [i \in 1..Len(ending) |-> [i |-> -1, s |-> ending[i]]]

OpenNumber(joined) ==
    LET lo == Len(joined) - Run(Reverse(joined), 1, Number) + 1
        digits == {j \in lo..Len(joined) : joined[j].s = "d"}
    IN  IF digits = {} THEN 0
        ELSE LET first == First(digits)
                 ending == NumberEnding(joined, first)
                 whole == joined \o ending
                 clean == Clean(whole, FALSE)
             IN  IF ending # <<>> /\ clean # whole /\ Prefix(whole, clean) < first
                    /\ Suffix(whole, clean) = 0
                 THEN first ELSE 0

HeldBefore(x, c, first) == Max(first - 1 - Len(x.ctx[c]), 0)

NumberRedact(x, c) ==
    LET held == x.held[c]
        cut == LastDigit(held)
    IN  IF held = <<>> THEN x
        ELSE [x EXCEPT !.held[c] = Skipping(held, cut),
                       !.ctx[c] = Append(@, Mark),
                       !.skip[c] = "Number",
                       !.queue = Apply(@, 1, c, SubSeq(held, 1, cut), 0, 0, cut, <<Mark>>)]

NumberHalf(x, c, first) ==
    NumberRedact(DropContinuation(Decide(x, c, HeldBefore(x, c, first), TRUE), c, FALSE), c)

RECURSIVE FlushChannel(_, _)
FlushChannel(x, c) ==
    LET held == x.held[c]
        joined == x.ctx[c] \o held IN
    IF x.skip[c] = "PrivateKey" \/ held = <<>> THEN DecideAll(x, c)
    ELSE IF joined[1].s # "d" /\ MatchLen(joined, 1, TRUE) = Len(joined) /\ Len(joined) > Len(x.ctx[c])
        THEN FlushChannel(HalfRedact(x, c, joined), c)
    ELSE IF UsePii /\ OpenNumber(joined) # 0 /\ HeldBefore(x, c, OpenNumber(joined)) < Len(held)
        THEN FlushChannel(NumberHalf(x, c, OpenNumber(joined)), c)
    ELSE DecideAll(x, c)

RECURSIVE MergeQueues(_, _, _, _)
MergeQueues(x, all, keep, j) ==
    IF j > Len(x.queue) THEN <<>>
    ELSE LET owner == x.queue[j].c
             entry == IF owner = 0 \/ owner \in keep THEN x.queue[j] ELSE all[owner].queue[j]
         IN  <<entry>> \o MergeQueues(x, all, keep, j + 1)

Flushed(x, keep) ==
    LET all == [d \in Channels |-> FlushChannel(x, d)]
    IN  [x EXCEPT !.held = [d \in Channels |-> IF d \in keep THEN x.held[d] ELSE all[d].held[d]],
                  !.ctx = [d \in Channels |-> IF d \in keep THEN x.ctx[d] ELSE all[d].ctx[d]],
                  !.skip = [d \in Channels |-> IF d \in keep THEN x.skip[d] ELSE all[d].skip[d]],
                  !.half = [d \in Channels |-> IF d \in keep THEN x.half[d] ELSE all[d].half[d]],
                  !.queue = MergeQueues(x, all, keep, 1)]

FlushOthers(x, c) == Flushed(x, {c})

FlushAll(x) == Flushed(x, {})

------------------------------------------------------------------------------
(* Lines wait in one queue. Each costs its text plus a fixed amount. *)

RECURSIVE Cost(_)
Cost(q) == IF q = <<>> THEN 0 ELSE q[1].n + 1 + Cost(Tail(q))

Line(c, n) == [c |-> c, n |-> n, u |-> n, t |-> <<>>]

RECURSIVE Ready(_)
Ready(q) == IF q # <<>> /\ q[1].u = 0 THEN 1 + Ready(Tail(q)) ELSE 0

RECURSIVE TextOf(_, _), SizeOf(_, _)
TextOf(q, c) ==
    IF q = <<>> THEN <<>>
    ELSE (IF q[1].c = c THEN [i \in 1..Len(q[1].t) |-> q[1].t[i].i] ELSE <<>>) \o TextOf(Tail(q), c)
SizeOf(q, c) ==
    IF q = <<>> THEN 0 ELSE (IF q[1].c = c THEN q[1].n ELSE 0) + SizeOf(Tail(q), c)

Release(x, n) ==
    LET lines == SubSeq(x.queue, 1, n) IN
    /\ out' = [c \in Channels |-> out[c] \o TextOf(lines, c)]
    /\ gone' = [c \in Channels |-> gone[c] + SizeOf(lines, c)]
    /\ st' = [x EXCEPT !.queue = Skipping(@, n)]

Pushed(x) ==
    LET y == IF Cost(x.queue) > MaxQueued THEN FlushAll(x) ELSE x
    IN  Release(y, Ready(y.queue))

Init ==
    /\ src = [c \in Channels |-> <<>>]
    /\ st = [held |-> [c \in Channels |-> <<>>], ctx |-> [c \in Channels |-> <<>>],
             skip |-> [c \in Channels |-> "Nothing"], half |-> [c \in Channels |-> FALSE],
             queue |-> <<>>]
    /\ out = [c \in Channels |-> <<>>]
    /\ gone = [c \in Channels |-> 0]
    /\ blanks = 0
    /\ ended = FALSE

(* A line with text for one channel. Other channels are flushed if too much waits. *)
Text(c, new) ==
    /\ ~ended
    /\ Len(src[c]) + Len(new) <= Limit[c]
    /\ src' = [src EXCEPT ![c] = @ \o new]
    /\ LET items == [i \in 1..Len(new) |-> [i |-> Len(src[c]) + i, s |-> new[i]]]
           x == IF Cost(st.queue) > SiblingWait THEN FlushOthers(st, c) ELSE st
           y == [x EXCEPT !.queue = Append(@, Line(c, Len(new))), !.held[c] = @ \o items]
       IN  Pushed(Extend(y, c))
    /\ UNCHANGED <<blanks, ended>>

Blank ==
    /\ ~ended /\ blanks < MaxBlanks
    /\ blanks' = blanks + 1
    /\ Pushed([st EXCEPT !.queue = Append(@, Line(0, 0))])
    /\ UNCHANGED <<src, ended>>

(* finish(): the input ends, then channels are settled and lines leave one by one. *)
End == ~ended /\ ended' = TRUE /\ UNCHANGED <<src, st, out, gone, blanks>>

SettleOne(c) ==
    /\ ended /\ st.held[c] # <<>>
    /\ st' = DecideAll(st, c)
    /\ UNCHANGED <<src, out, gone, blanks, ended>>

ReleaseOne ==
    /\ ended /\ Ready(st.queue) > 0
    /\ Release(st, 1)
    /\ UNCHANGED <<src, blanks, ended>>

Finished == ended /\ st.queue = <<>> /\ UNCHANGED vars

Next ==
    \/ \E c \in Channels :
        \/ \E a \in Symbols[c] : Text(c, <<a>>) \/ \E b \in Symbols[c] : Text(c, <<a, b>>)
        \/ SettleOne(c)
    \/ Blank \/ End \/ ReleaseOne \/ Finished

Spec == Init /\ [][Next]_vars
        /\ WF_vars(ReleaseOne) /\ \A c \in Channels : WF_vars(SettleOne(c))

------------------------------------------------------------------------------
(* What the received text really holds, judged with hindsight. *)

(* A key: K and at least two k. All of it is secret. *)
InToken(q, i) ==
    \E a \in 1..i : /\ q[a] = "K"
                    /\ ( \A j \in a + 1..i : q[j] = "k" )
                    /\ a + 2 <= Len(q) /\ q[a + 1] = "k" /\ q[a + 2] = "k"
(* A private key: from B to the next e, or to the end if there is none. *)
InPrivateKey(q, i) ==
    \E a \in 1..i : q[a] = "B" /\ ( \A j \in a..i - 1 : q[j] # "e" )
InNumber(q, i) == q[i] = "d" /\ \E a \in Max(i - 4, 1)..i : PhoneAt(q, a)
InLiteral(q, i) ==
    \E a \in 1..i : /\ q[a] = "L" /\ a + 1 <= Len(q) /\ q[a + 1] = "l"
                    /\ ( \A j \in a + 1..i : q[j] = "l" )
Secret(q, i) == InToken(q, i) \/ InPrivateKey(q, i)
                  \/ (UsePii /\ InNumber(q, i)) \/ InLiteral(q, i)

(* Dropping these is allowed: what follows "-----END " until the label closes, *)
(* and the rest of a token that began with a key or a closing label.           *)
InBlock(q, i) ==
    \E a \in 1..i : /\ q[a] = "B"
                    /\ ( ~\E j \in a + 1..i - 2 : q[j] = "e" /\ q[j + 1] = "f" )
MayDrop(q, i) ==
    \/ InBlock(q, i)
    \/ q[i] \in Token /\ \E a \in 1..i : ( /\ \A j \in a..i : q[j] \in Token
                                         /\ (q[a] \in {"K", "L"} \/ (UsePii /\ q[a] = "d") \/ InBlock(q, a)) )
    \/ UsePii /\ \E a \in 1..i : q[a] = "d" /\ \A j \in a..i : q[j] \in Number
    \/ q[i] \in Token /\ InBlock(q, i)

Sent(c) == {out[c][k] : k \in 1..Len(out[c])}

NoSecretLeaves ==
    \A c \in Channels : \A i \in Sent(c) \ {0} : ~Secret(src[c], i)
CleanTextIsKept ==
    \A c \in Channels : \A i \in 1..gone[c] : MayDrop(src[c], i) \/ i \in Sent(c)
CleanTextKeepsItsOrder ==
    \A c \in Channels : \A j, k \in 1..Len(out[c]) :
        (j < k /\ out[c][j] # 0 /\ out[c][k] # 0) => out[c][j] < out[c][k]
EverySecretLeavesAMark ==
    \A c \in Channels : (\E i \in 1..gone[c] : Secret(src[c], i)) => 0 \in Sent(c)
MemoryIsBounded ==
    /\ Cost(st.queue) <= MaxQueued
    /\ \A c \in Channels : Len(st.held[c]) <= MaxHeld /\ Len(st.ctx[c]) <= Context + 1
RECURSIVE Undecided(_, _)
Undecided(q, c) ==
    IF q = <<>> THEN 0 ELSE (IF q[1].c = c THEN q[1].u ELSE 0) + Undecided(Tail(q), c)
QueueMatchesHeldText ==
    \A c \in Channels : Undecided(st.queue, c) = Len(st.held[c])

EverythingIsReleased ==
    ended ~> (st.queue = <<>> /\ \A c \in Channels : gone[c] = Len(src[c]))
=============================================================================
