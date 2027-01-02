//! One upstream attempt as a pure state machine. The shell feeds it what the
//! socket did, in order, and does what it says. It never reads a clock: the
//! shell holds one deadline until the reply proves itself, then an idle limit.

use crate::{
    core::{Cause, Usage},
    wire::{self, Precommit, Tail, Verdict},
};

/// Bytes of an error reply kept for the client and the bill.
pub const ERROR_BODY: usize = 64 * 1024;
/// Bytes of a non-streaming reply read before giving up.
pub const FULL_BODY: usize = 64 * 1024 * 1024;
const BAD_GATEWAY: u16 = 502;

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
    /// The shell's deadline or idle limit passed.
    Expired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub cause: Cause,
    /// The upstream status and body to show if this was the last route.
    pub detail: Option<(u16, Vec<u8>)>,
    /// Usage the upstream billed for the failed attempt.
    pub bill: Option<Usage>,
    /// The upstream may have done the work without saying so, so a paid
    /// attempt must not be replayed.
    pub unknown: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Keep feeding.
    Wait,
    /// Send `head` to the client, then the last `leftover` bytes of the chunk
    /// just fed, which lie past the scan window: feed those again. Nothing may
    /// be retried after this.
    Commit { head: Vec<u8>, leftover: usize },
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
    Relay,
    Settled(Option<Usage>),
    Done,
}

#[derive(Debug, Clone)]
pub struct Exchange {
    stream: bool,
    state: State,
    // The relayed reply's last bytes, where its usage and terminator are.
    tail: Tail,
}

fn fail(cause: Cause, unknown: bool) -> Step {
    Step::Fail(Failure {
        cause,
        detail: None,
        bill: None,
        unknown,
    })
}

// The cause of a reply that stopped before its verdict.
fn cut_off(event: Event<'_>) -> Cause {
    if event == Event::Expired {
        Cause::Timeout
    } else {
        Cause::Stream
    }
}

// The newest usage line among the bytes held while scanning.
fn scanned_usage(bytes: &[u8]) -> Option<Usage> {
    bytes
        .split(|&b| b == b'\n')
        .rev()
        .filter_map(|line| line.strip_prefix(b"data:"))
        .find_map(wire::usage)
}

fn error_status(data: &[u8]) -> Option<u16> {
    let data = data.trim_ascii();
    if wire::credit_exhausted(data) {
        return Some(402);
    }
    if wire::supply_unavailable(data) {
        return Some(503);
    }
    #[derive(serde::Deserialize)]
    struct Failure {
        error: Detail,
    }
    #[derive(serde::Deserialize)]
    struct Detail {
        code: Option<serde_json::Value>,
        #[serde(rename = "type")]
        kind: Option<serde_json::Value>,
    }
    let failure = serde_json::from_slice::<Failure>(data).ok()?;
    [failure.error.code, failure.error.kind]
        .into_iter()
        .flatten()
        .find_map(|value| match value.as_str()? {
            "invalid_request_error" => Some(400),
            "rate_limit_exceeded" => Some(429),
            _ => None,
        })
}

fn sse_error(bytes: &[u8]) -> Option<(u16, Vec<u8>)> {
    bytes
        .split(|&b| b == b'\n')
        .rev()
        .filter_map(|line| line.strip_prefix(b"data:"))
        .find_map(|data| {
            let data = data.trim_ascii();
            error_status(data).map(|status| (status, data.to_vec()))
        })
}

impl Exchange {
    pub fn new(stream: bool) -> Self {
        Self {
            stream,
            state: State::Head,
            tail: Tail::default(),
        }
    }

    /// Relay through a recycled, empty tail buffer. Call before the commit.
    pub fn lend(&mut self, tail: Tail) {
        self.tail = tail;
    }

    /// Take the tail buffer back, emptied.
    pub fn reclaim(&mut self) -> Tail {
        let mut tail = std::mem::take(&mut self.tail);
        tail.reset();
        tail
    }

    /// The relayed tail, while a stream is being relayed.
    pub fn tail(&self) -> Option<&Tail> {
        matches!(self.state, State::Relay).then_some(&self.tail)
    }

    pub fn feed(&mut self, event: Event<'_>) -> Step {
        let state = std::mem::replace(&mut self.state, State::Done);
        let (state, step) = advance(self.stream, &mut self.tail, state, event);
        self.state = state;
        step
    }

    /// Usage a still-scanning reply has shown. A caller that stops feeding
    /// before the verdict still owes it.
    pub fn unsettled(&self) -> Option<Usage> {
        match &self.state {
            State::Scan(pre) => scanned_usage(pre.bytes()),
            _ => None,
        }
    }

    /// Usage of a committed reply that will get no more events, such as a
    /// whole body or a relay the client walked away from. `None` before commit.
    pub fn finish(&mut self) -> Option<Usage> {
        let usage = match &self.state {
            State::Relay => self.tail.usage(),
            State::Settled(usage) => *usage,
            _ => None,
        };
        self.state = State::Done;
        usage
    }

    /// True while a relay still owes the core its `Finished`.
    pub fn open(&self) -> bool {
        matches!(self.state, State::Relay | State::Settled(_))
    }
}

// The next state and what to do.
fn advance(stream: bool, tail: &mut Tail, state: State, event: Event<'_>) -> (State, Step) {
    use State::{Done, Error, Head, Relay, Scan, Settled, Whole};
    match (state, event) {
        (s @ (Done | Settled(_)), _) => (s, Step::Wait),
        (Head, Event::Head { status }) if (200..300).contains(&status) => {
            let next = if stream {
                Scan(Precommit::default())
            } else {
                Whole(Vec::new())
            };
            (next, Step::Wait)
        }
        (Head, Event::Head { status }) => (
            Error {
                status,
                body: Vec::new(),
            },
            Step::Wait,
        ),
        // A refused connection proves the request never ran.
        (Head | Error { .. } | Scan(_) | Whole(_), Event::Unreachable(cause)) => (
            Done,
            fail(cause, matches!(cause, Cause::Timeout | Cause::Stream)),
        ),
        (Head, event) => (Done, fail(cut_off(event), true)),
        (Error { status, mut body }, Event::Chunk(chunk))
            if body.len() + chunk.len() <= ERROR_BODY =>
        {
            body.extend_from_slice(chunk);
            (Error { status, body }, Step::Wait)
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
                unknown: false,
            };
            (Done, Step::Fail(failure))
        }
        (Scan(mut pre), Event::Chunk(chunk)) => {
            let fits = chunk.len().min(pre.remaining());
            match pre.push(chunk) {
                Verdict::Pending => (Scan(pre), Step::Wait),
                Verdict::Commit => {
                    let head = pre.into_bytes();
                    tail.push(&head);
                    let leftover = chunk.len() - fits;
                    (Relay, Step::Commit { head, leftover })
                }
                Verdict::Failed => {
                    let window = pre.into_bytes();
                    // Usage past the window still bills.
                    tail.push(&window);
                    tail.push(&chunk[fits..]);
                    let bill = tail.usage();
                    let failure = if let Some((status, body)) = sse_error(&window) {
                        Failure {
                            cause: Cause::Status(status),
                            detail: Some((status, body)),
                            bill,
                            unknown: false,
                        }
                    } else {
                        Failure {
                            cause: Cause::Stream,
                            detail: Some((BAD_GATEWAY, window)),
                            bill,
                            unknown: false,
                        }
                    };
                    (Done, Step::Fail(failure))
                }
            }
        }
        (Scan(pre), event) => {
            let failure = Failure {
                cause: cut_off(event),
                detail: None,
                bill: scanned_usage(pre.bytes()),
                unknown: true,
            };
            (Done, Step::Fail(failure))
        }
        (Whole(mut body), Event::Chunk(chunk)) => {
            if body.len() + chunk.len() > FULL_BODY {
                return (Done, fail(Cause::Stream, true));
            }
            body.extend_from_slice(chunk);
            (Whole(body), Step::Wait)
        }
        (Whole(body), Event::End) => {
            let usage = wire::usage(&body);
            let seen = wire::classify(&body);
            if seen == wire::Event::Visible {
                let commit = Step::Commit {
                    head: body,
                    leftover: 0,
                };
                (Settled(usage), commit)
            } else {
                // An error object is the upstream's own verdict; anything else
                // with nothing to show may still have been worked on.
                let status = error_status(&body);
                let failure = Failure {
                    cause: status.map_or(Cause::Stream, Cause::Status),
                    detail: Some((status.unwrap_or(BAD_GATEWAY), body)),
                    bill: usage,
                    unknown: seen == wire::Event::Quiet,
                };
                (Done, Step::Fail(failure))
            }
        }
        (Whole(_), event) => (Done, fail(cut_off(event), true)),
        (Relay, Event::Chunk(chunk)) => {
            tail.push(chunk);
            (Relay, Step::Relay)
        }
        (Relay, _) => (Done, Step::Finish(tail.usage())),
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
                unknown: false,
            })]
        );
        let huge = vec![b' '; ERROR_BODY + 1];
        assert_eq!(
            run(false, 429, &[&huge], Event::End),
            [Step::Fail(Failure {
                cause: Cause::Status(429),
                detail: Some((429, Vec::new())),
                bill: None,
                unknown: false,
            })],
            "an oversized error body fails at once, without the body"
        );
    }

    #[test]
    fn a_whole_reply_commits_only_when_something_is_visible() {
        let visible = br#"{"choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#;
        let mut ex = Exchange::new(false);
        ex.feed(Event::Head { status: 200 });
        ex.feed(Event::Chunk(&visible[..7]));
        ex.feed(Event::Chunk(&visible[7..]));
        assert_eq!(
            ex.feed(Event::End),
            Step::Commit {
                head: visible.to_vec(),
                leftover: 0
            }
        );
        assert!(ex.open() && ex.tail().is_none());
        assert_eq!(ex.finish(), bill());
        assert!(!ex.open());
        let empty: &[u8] = br#"{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}"#;
        let error: &[u8] = br#"{"error":{"message":"boom"}}"#;
        for (body, billed, unknown) in [(empty, bill(), true), (error, None, false)] {
            assert_eq!(
                run(false, 200, &[body], Event::End),
                [Step::Fail(Failure {
                    cause: Cause::Stream,
                    detail: Some((502, body.to_vec())),
                    bill: billed,
                    unknown,
                })]
            );
        }
        assert_eq!(
            run(false, 200, &[&visible[..7]], Event::Broken),
            [fail(Cause::Stream, true)],
            "a whole reply cut off may have run"
        );
    }

    #[test]
    fn structured_errors_map_to_statuses_and_keep_their_bills() {
        for (code, status) in [
            ("invalid_request_error", 400),
            ("insufficient_credits", 402),
            ("billing_error", 402),
            ("rate_limit_exceeded", 429),
            ("overloaded_error", 503),
            ("price_limit_exceeded", 503),
            ("no_available_offers", 503),
        ] {
            for key in ["code", "type"] {
                let json = format!(
                    r#"{{"error":{{"{key}":"{code}"}},"usage":{{"prompt_tokens":1,"completion_tokens":2,"buyer_cost_micro":3}}}}"#
                );
                assert_eq!(
                    run(false, 200, &[json.as_bytes()], Event::End),
                    [Step::Fail(Failure {
                        cause: Cause::Status(status),
                        detail: Some((status, json.as_bytes().to_vec())),
                        bill: bill(),
                        unknown: false,
                    })]
                );
                let mut sse = billed_line();
                sse.extend_from_slice(format!("data: {json}\n").as_bytes());
                assert_eq!(
                    run(true, 200, &[&sse], Event::End),
                    [Step::Fail(Failure {
                        cause: Cause::Status(status),
                        detail: Some((status, json.as_bytes().to_vec())),
                        bill: bill(),
                        unknown: false,
                    })]
                );
            }
        }
    }

    #[test]
    fn a_stream_commits_on_the_first_visible_event_then_relays_to_its_usage() {
        let mut ex = Exchange::new(true);
        ex.feed(Event::Head { status: 200 });
        assert_eq!(
            ex.feed(Event::Chunk(b"data: {\"choices\":[]}\n")),
            Step::Wait
        );
        let head = b"data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n";
        assert!(matches!(
            ex.feed(Event::Chunk(head)),
            Step::Commit { leftover: 0, .. }
        ));
        assert!(ex.tail().is_some());
        assert_eq!(ex.feed(Event::Chunk(&billed_line())), Step::Relay);
        assert_eq!(ex.feed(Event::End), Step::Finish(bill()));
        assert_eq!(ex.feed(Event::Unreachable(Cause::Connect)), Step::Wait);
        assert!(ex.tail().is_none());
    }

    fn billed_line() -> Vec<u8> {
        [b"data: ", BILL, b"\n"].concat()
    }

    #[test]
    fn a_chunk_past_the_scan_window_commits_and_hands_back_the_rest() {
        let mut ex = Exchange::new(true);
        ex.feed(Event::Head { status: 200 });
        let pad = vec![b':'; wire::PRECOMMIT_LIMIT + 5];
        let Step::Commit { head, leftover } = ex.feed(Event::Chunk(&pad)) else {
            panic!("a full window must commit");
        };
        assert_eq!((head.len(), leftover), (wire::PRECOMMIT_LIMIT, 5));
        let mut ex = Exchange::new(true);
        ex.feed(Event::Head { status: 200 });
        let mut late = b"data: {\"error\":{\"message\":\"x\"}}\n".to_vec();
        late.resize(wire::PRECOMMIT_LIMIT, b':');
        late.push(b'\n');
        late.extend_from_slice(&billed_line());
        assert!(
            matches!(
                ex.feed(Event::Chunk(&late)),
                Step::Fail(Failure { bill: billed, unknown: false, .. }) if billed == bill()
            ),
            "usage past the window still bills"
        );
    }

    #[test]
    fn a_stream_cut_off_mid_scan_keeps_the_usage_it_saw() {
        let mut ex = Exchange::new(true);
        ex.feed(Event::Head { status: 200 });
        assert_eq!(ex.unsettled(), None);
        assert_eq!(ex.feed(Event::Chunk(&billed_line())), Step::Wait);
        assert_eq!(ex.unsettled(), bill());
        assert_eq!(
            ex.feed(Event::Broken),
            Step::Fail(Failure {
                cause: Cause::Stream,
                detail: None,
                bill: bill(),
                unknown: true,
            })
        );
        assert_eq!(ex.unsettled(), None);
    }

    #[test]
    fn stream_failures_before_commit_map_to_causes() {
        let error = b"data: {\"error\":{\"message\":\"boom\"}}\n";
        assert!(matches!(
            run(true, 200, &[error], Event::End).as_slice(),
            [Step::Fail(Failure {
                cause: Cause::Stream,
                detail: Some((502, _)),
                unknown: false,
                ..
            })]
        ));
        for (last, cause) in [
            (Event::End, Cause::Stream),
            (Event::Broken, Cause::Stream),
            (Event::Expired, Cause::Timeout),
        ] {
            assert_eq!(run(true, 200, &[b"data: {}\n"], last), [fail(cause, true)]);
        }
        assert_eq!(
            Exchange::new(true).feed(Event::Unreachable(Cause::Connect)),
            fail(Cause::Connect, false)
        );
        assert_eq!(
            Exchange::new(true).feed(Event::Expired),
            fail(Cause::Timeout, true)
        );
    }
}
