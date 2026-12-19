//! One upstream attempt as a pure state machine. The shell feeds it what the
//! socket did, in order, and does what it says. It never reads a clock: it
//! names which timer applies and when that timer starts over.

use crate::{
    core::{Cause, Usage},
    wire::{self, Precommit, Tail, Verdict},
};

/// Bytes of an error reply kept for the client and the bill.
pub const ERROR_BODY: usize = 64 * 1024;
/// Bytes of a non-streaming reply read before giving up.
pub const FULL_BODY: usize = 64 * 1024 * 1024;
const BAD_GATEWAY: u16 = 502;

/// Which wait the shell must enforce now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clock {
    /// From sending until the reply proves itself, for that route's first byte.
    First,
    /// Reading a whole non-streaming reply.
    Whole,
    /// Between two relayed chunks.
    Idle,
}

/// A timer the shell must keep. A new `generation` means start it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timer {
    pub clock: Clock,
    pub generation: u32,
}

/// What the socket did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event<'a> {
    /// The request was never answered.
    Unreachable(Cause),
    /// The status line arrived.
    Head {
        status: u16,
    },
    Chunk(&'a [u8]),
    End,
    /// The body broke off.
    Broken,
    /// The current timer ran out.
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub cause: Cause,
    /// The upstream status and body to show if this was the last route.
    pub detail: Option<(u16, Vec<u8>)>,
    /// Usage the upstream billed for the failed attempt.
    pub bill: Option<Usage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Keep feeding.
    Wait,
    /// Send these bytes to the client. Nothing may be retried after this.
    Commit(Vec<u8>),
    /// The attempt failed before any byte reached the client.
    Fail(Failure),
    /// Forward the chunk just fed.
    Relay,
    /// The reply is over. Report this usage.
    Finish(Option<Usage>),
}

#[derive(Debug, Clone)]
enum State {
    Head,
    Error { status: u16, body: Vec<u8> },
    Scan(Precommit),
    Whole(Vec<u8>),
    Relay(Tail),
    Settled(Option<Usage>),
    Done,
}

#[derive(Debug, Clone)]
pub struct Exchange {
    stream: bool,
    state: State,
    generation: u32,
}

fn fail(cause: Cause) -> Step {
    Step::Fail(Failure {
        cause,
        detail: None,
        bill: None,
    })
}

fn streamed_usage(bytes: &[u8]) -> Option<Usage> {
    let mut tail = Tail::default();
    tail.push(bytes);
    tail.usage()
}

impl Exchange {
    pub fn new(stream: bool) -> Self {
        Self {
            stream,
            state: State::Head,
            generation: 0,
        }
    }

    pub fn timer(&self) -> Option<Timer> {
        let clock = match self.state {
            State::Head | State::Error { .. } | State::Scan(_) => Clock::First,
            State::Whole(_) => Clock::Whole,
            State::Relay(_) => Clock::Idle,
            State::Settled(_) | State::Done => return None,
        };
        Some(Timer {
            clock,
            generation: self.generation,
        })
    }

    /// True once the client may have seen a byte.
    pub fn committed(&self) -> bool {
        matches!(
            self.state,
            State::Relay(_) | State::Settled(_) | State::Done
        )
    }

    fn enter(&mut self, state: State) {
        self.state = state;
        self.generation = self.generation.wrapping_add(1);
    }

    pub fn feed(&mut self, event: Event<'_>) -> Step {
        let state = std::mem::replace(&mut self.state, State::Done);
        let (state, step, restart) = advance(self.stream, state, event);
        self.state = state;
        if restart {
            self.generation = self.generation.wrapping_add(1);
        }
        step
    }

    /// Usage of a committed reply that will get no more events, such as a
    /// whole body or a relay the client walked away from. `None` before commit.
    pub fn finish(&mut self) -> Option<Usage> {
        let usage = match &self.state {
            State::Relay(tail) => tail.usage(),
            State::Settled(usage) => *usage,
            _ => None,
        };
        self.enter(State::Done);
        usage
    }

    /// True while a relay still owes the core its `Finished`.
    pub fn open(&self) -> bool {
        matches!(self.state, State::Relay(_) | State::Settled(_))
    }
}

// The next state, what to do, and whether the current timer starts over.
fn advance(stream: bool, state: State, event: Event<'_>) -> (State, Step, bool) {
    use State::{Done, Error, Head, Relay, Scan, Settled, Whole};
    match (state, event) {
        (s @ (Done | Settled(_)), _) => (s, Step::Wait, false),
        (Head, Event::Head { status }) if (200..300).contains(&status) => {
            let next = if stream {
                Scan(Precommit::default())
            } else {
                Whole(Vec::new())
            };
            (next, Step::Wait, true)
        }
        (Head, Event::Head { status }) => (
            Error {
                status,
                body: Vec::new(),
            },
            Step::Wait,
            true,
        ),
        (Head | Error { .. } | Scan(_) | Whole(_), Event::Unreachable(cause)) => {
            (Done, fail(cause), true)
        }
        (Head, Event::Expired) => (Done, fail(Cause::Timeout), true),
        (Head, _) => (Done, fail(Cause::Stream), true),
        (Error { status, mut body }, Event::Chunk(chunk))
            if body.len() + chunk.len() <= ERROR_BODY =>
        {
            body.extend_from_slice(chunk);
            (Error { status, body }, Step::Wait, false)
        }
        (Error { status, body }, event) => {
            // Oversized, cut off or slow: fail on the status alone.
            let body = if event == Event::End {
                body
            } else {
                Vec::new()
            };
            let bill = wire::usage(&body);
            let failure = Failure {
                cause: Cause::Status(status),
                detail: Some((status, body)),
                bill,
            };
            (Done, Step::Fail(failure), true)
        }
        (Scan(mut pre), Event::Chunk(chunk)) => match pre.push(chunk) {
            Verdict::Pending => (Scan(pre), Step::Wait, false),
            Verdict::Commit => {
                let head = pre.into_bytes();
                let mut tail = Tail::default();
                tail.push(&head);
                (Relay(tail), Step::Commit(head), true)
            }
            Verdict::Failed => {
                let bytes = pre.into_bytes();
                let bill = streamed_usage(&bytes);
                let failure = Failure {
                    cause: Cause::Stream,
                    detail: Some((BAD_GATEWAY, bytes)),
                    bill,
                };
                (Done, Step::Fail(failure), true)
            }
        },
        (Scan(_) | Whole(_), Event::Expired) => (Done, fail(Cause::Timeout), true),
        (Whole(mut body), Event::Chunk(chunk)) => {
            if body.len() + chunk.len() > FULL_BODY {
                return (Done, fail(Cause::Stream), true);
            }
            body.extend_from_slice(chunk);
            (Whole(body), Step::Wait, false)
        }
        (Whole(body), Event::End) => {
            let usage = wire::usage(&body);
            if wire::classify(&body) == wire::Event::Visible {
                (Settled(usage), Step::Commit(body), true)
            } else {
                let failure = Failure {
                    cause: Cause::Stream,
                    detail: Some((BAD_GATEWAY, body)),
                    bill: usage,
                };
                (Done, Step::Fail(failure), true)
            }
        }
        (Scan(_) | Whole(_), _) => (Done, fail(Cause::Stream), true),
        (Relay(mut tail), Event::Chunk(chunk)) => {
            tail.push(chunk);
            (Relay(tail), Step::Relay, true)
        }
        (Relay(tail), _) => (Done, Step::Finish(tail.usage()), true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{Spend, Tokens};

    fn run(stream: bool, status: u16, chunks: &[&[u8]], last: Event<'_>) -> Vec<Step> {
        let mut ex = Exchange::new(stream);
        let mut steps = vec![ex.feed(Event::Head { status })];
        steps.extend(chunks.iter().map(|c| ex.feed(Event::Chunk(c))));
        steps.push(ex.feed(last));
        steps.retain(|s| *s != Step::Wait);
        steps
    }

    const BILL: &[u8] =
        br#"{"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#;

    fn bill() -> Option<Usage> {
        Some(Usage {
            prompt: Tokens::new(1),
            completion: Tokens::new(2),
            charged: Some(Spend::new(3)),
        })
    }

    #[test]
    fn an_error_status_fails_with_its_body_and_bill() {
        assert_eq!(
            run(true, 503, &[&BILL[..10], &BILL[10..]], Event::End),
            [Step::Fail(Failure {
                cause: Cause::Status(503),
                detail: Some((503, BILL.to_vec())),
                bill: bill(),
            })]
        );
        let huge = vec![b' '; ERROR_BODY + 1];
        assert_eq!(
            run(false, 429, &[&huge], Event::End),
            [Step::Fail(Failure {
                cause: Cause::Status(429),
                detail: Some((429, Vec::new())),
                bill: None,
            })],
            "an oversized error body fails at once, without the body"
        );
    }

    #[test]
    fn a_whole_reply_commits_only_when_something_is_visible() {
        let visible = br#"{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#;
        let mut ex = Exchange::new(false);
        ex.feed(Event::Head { status: 200 });
        assert_eq!(ex.timer().map(|t| t.clock), Some(Clock::Whole));
        ex.feed(Event::Chunk(&visible[..7]));
        ex.feed(Event::Chunk(&visible[7..]));
        assert_eq!(ex.feed(Event::End), Step::Commit(visible.to_vec()));
        assert!(ex.open());
        assert_eq!(ex.finish(), bill());
        assert!(!ex.open() && ex.timer().is_none());
        let empty = br#"{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#;
        assert!(matches!(
            run(false, 200, &[empty], Event::End).as_slice(),
            [Step::Fail(Failure { cause: Cause::Stream, detail: Some((502, _)), bill })] if *bill == self::tests::bill()
        ));
    }

    #[test]
    fn a_stream_commits_on_the_first_visible_event_then_relays_to_its_usage() {
        let mut ex = Exchange::new(true);
        ex.feed(Event::Head { status: 200 });
        let first = ex.timer().unwrap();
        assert_eq!(first.clock, Clock::First);
        assert_eq!(
            ex.feed(Event::Chunk(b"data: {\"choices\":[]}\n")),
            Step::Wait
        );
        assert_eq!(
            ex.timer(),
            Some(first),
            "quiet bytes do not restart the first wait"
        );
        let head = b"data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n";
        assert!(matches!(ex.feed(Event::Chunk(head)), Step::Commit(_)));
        let idle = ex.timer().unwrap();
        assert_eq!(idle.clock, Clock::Idle);
        let mut usage = b"data: ".to_vec();
        usage.extend_from_slice(BILL);
        usage.push(b'\n');
        assert_eq!(ex.feed(Event::Chunk(&usage)), Step::Relay);
        assert_ne!(ex.timer(), Some(idle), "each chunk restarts the idle wait");
        assert_eq!(ex.feed(Event::End), Step::Finish(bill()));
        assert_eq!(ex.feed(Event::Unreachable(Cause::Connect)), Step::Wait);
    }

    #[test]
    fn stream_failures_before_commit_map_to_causes() {
        let error = b"data: {\"error\":{\"message\":\"boom\"}}\n";
        assert!(matches!(
            run(true, 200, &[error], Event::End).as_slice(),
            [Step::Fail(Failure {
                cause: Cause::Stream,
                detail: Some((502, _)),
                ..
            })]
        ));
        for (last, cause) in [
            (Event::End, Cause::Stream),
            (Event::Broken, Cause::Stream),
            (Event::Expired, Cause::Timeout),
        ] {
            assert_eq!(
                run(true, 200, &[b"data: {}\n"], last),
                [Step::Fail(Failure {
                    cause,
                    detail: None,
                    bill: None
                })]
            );
        }
        let mut ex = Exchange::new(true);
        assert_eq!(
            ex.feed(Event::Unreachable(Cause::Connect)),
            Step::Fail(Failure {
                cause: Cause::Connect,
                detail: None,
                bill: None
            })
        );
        assert_eq!(
            Exchange::new(true).feed(Event::Expired),
            fail(Cause::Timeout)
        );
    }
}
