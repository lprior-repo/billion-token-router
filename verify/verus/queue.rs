//! A model of the queue accounting in `src/scrub/stream.rs`, not the shipped code.
//! `Line` keeps only its length and whether its text is decided. Each line costs
//! its length plus `LINE_COST`. At 10d23a3 the shipped code charges only the length.

use std::collections::VecDeque;
use vstd::prelude::*;

verus! {

const MAX_LINE: usize = 512 * 1024;
const MAX_QUEUED: usize = 4 * MAX_LINE;
const LINE_COST: usize = 256;

struct Line {
    len: usize,
    decided: bool,
}

struct Queue {
    lines: VecDeque<Line>,
    queued: usize,
}

spec fn cost(lines: Seq<Line>) -> int
    decreases lines.len(),
{
    if lines.len() == 0 { 0 } else { cost(lines.drop_first()) + lines[0].len + LINE_COST }
}

proof fn cost_of_push(lines: Seq<Line>, line: Line)
    ensures
        cost(lines.push(line)) == cost(lines) + line.len + LINE_COST,
    decreases lines.len(),
{
    let more = lines.push(line);
    if lines.len() == 0 {
        assert(more.drop_first() =~= lines);
        assert(cost(more.drop_first()) == 0);
    } else {
        assert(more.drop_first() =~= lines.drop_first().push(line));
        cost_of_push(lines.drop_first(), line);
    }
}

proof fn every_line_costs(lines: Seq<Line>)
    ensures
        LINE_COST * lines.len() <= cost(lines),
    decreases lines.len(),
{
    if lines.len() > 0 {
        every_line_costs(lines.drop_first());
    }
}

impl Queue {
    spec fn exact(&self) -> bool {
        self.queued == cost(self.lines@)
    }

    spec fn bounded(&self) -> bool {
        &&& self.exact()
        &&& self.queued <= MAX_QUEUED
        &&& self.lines@.len() <= 8192
    }

    fn enqueue(&mut self, line: Line)
        requires
            old(self).exact(),
            old(self).queued + line.len + LINE_COST <= usize::MAX,
        ensures
            final(self).exact(),
            final(self).lines@ == old(self).lines@.push(line),
    {
        proof { cost_of_push(self.lines@, line); }
        self.queued += line.len + LINE_COST;
        self.lines.push_back(line);
    }

    /// `all` is the case after `settle(|_| true)`, when every line is decided.
    fn release(&mut self, all: bool)
        requires
            old(self).exact(),
        ensures
            final(self).exact(),
            final(self).queued <= old(self).queued,
            all ==> final(self).queued == 0,
    {
        while self.lines.len() > 0 && (all || self.lines[0].decided)
            invariant
                self.exact(),
                self.queued <= old(self).queued,
            ensures
                self.exact(),
                self.queued <= old(self).queued,
                all ==> self.lines@.len() == 0,
            decreases self.lines@.len(),
        {
            let ghost lines = self.lines@;
            if let Some(line) = self.lines.pop_front() {
                assert(self.lines@ =~= lines.drop_first());
                proof { every_line_costs(self.lines@); }
                self.queued -= line.len + LINE_COST;
            }
        }
    }

    /// One `push` of one line: whatever arrives, the queue is under the cap after it.
    fn push(&mut self, line: Line)
        requires
            old(self).bounded(),
            line.len <= MAX_LINE,
        ensures
            final(self).bounded(),
    {
        self.enqueue(line);
        let over = self.queued > MAX_QUEUED;
        self.release(over);
        proof { every_line_costs(self.lines@); }
    }
}

} // verus!
fn main() {}
