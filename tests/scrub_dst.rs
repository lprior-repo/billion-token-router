//! Deterministic simulation of the streaming scrubber.
//!
//! Every seed builds a chat completion stream, relays it through
//! `scrub::Stream` in arbitrary TCP chunks and compares what a client puts
//! together again with what the model said. `DST_SEEDS` sets how many seeds
//! run, `DST_SEED` replays one.
#![allow(clippy::print_stderr)]

use axum::http::{HeaderMap, HeaderValue};
use billion_token_router::scrub::{MARKER, Policy, Redactor, Stream};
use bytes::Bytes;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        LazyLock, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const DEFAULT_SEEDS: u64 = 300;
const SEED_BASE: u64 = 0x5C2B_0000_0000_0000;
const HEAD: usize = 5;
const WINDOW: usize = 12;
const MAX_SHRINK_RUNS: usize = 600;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }

    fn range(&mut self, from: usize, to: usize) -> usize {
        from + self.below(to - from + 1)
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum When {
    Always,
    /// Personal data: a secret for one policy, clean text for the other.
    Pii,
    /// A private key without an end, which hides all that follows it.
    Last,
}

/// `<` and `>` enclose the secret, `|` ends the prefix that anyone may know.
/// `{a36}` stands for 36 random letters and digits, `{h32}` for hex digits,
/// `{b50}` for Base32, `{u16}` for capitals and digits, `{l6}` for lower case.
/// `{env0}`, `{env1}`, `{client0}` and `{client1}` are the known literals.
const CATALOG: &[(&str, When, &str)] = &[
    ("ghp", When::Always, "<ghp_|{a36}>"),
    ("github_pat", When::Always, "<github_pat_|{a22}_{a59}>"),
    ("sk-proj", When::Always, "<sk-proj-|{a48}>"),
    ("sk-ant", When::Always, "<sk-ant-api03-|{a80}>"),
    ("openrouter", When::Always, "<sk-or-v1-|{h64}>"),
    ("sk-live", When::Always, "<sk-live-|{a32}>"),
    ("stripe", When::Always, "<sk_live_|{a24}>"),
    ("whsec", When::Always, "<whsec_|{a32}>"),
    ("gitlab", When::Always, "<glpat-|{a20}>"),
    ("google api", When::Always, "<AIza|{a35}>"),
    ("google oauth", When::Always, "<ya29.|{a40}>"),
    ("captcha", When::Always, "<6L|{a38}>"),
    ("mailgun", When::Always, "<key-|{a32}>"),
    ("slack", When::Always, "<xoxb-|{a40}>"),
    ("vault", When::Always, "<hvs.|{a24}>"),
    ("npm", When::Always, "<npm_|{a36}>"),
    ("pypi", When::Always, "<pypi-|{a60}>"),
    ("hugging face", When::Always, "<hf_|{a34}>"),
    ("twilio", When::Always, "<AC|{h32}>"),
    ("groq", When::Always, "<gsk_|{a52}>"),
    ("xai", When::Always, "<xai-|{a80}>"),
    ("pplx", When::Always, "<pplx-|{a48}>"),
    ("nvidia", When::Always, "<nvapi-|{a64}>"),
    ("replicate", When::Always, "<r8_|{a37}>"),
    ("aws id", When::Always, "<AKIA|{u16}>"),
    ("digitalocean", When::Always, "<dop_v1_|{h64}>"),
    ("docker", When::Always, "<dckr_pat_|{a27}>"),
    ("sendgrid", When::Always, "<SG.|{a22}.{a43}>"),
    ("shopify", When::Always, "<shpat_|{h32}>"),
    ("linear", When::Always, "<lin_api_|{a40}>"),
    ("figma", When::Always, "<figd_|{a40}>"),
    ("notion", When::Always, "<ntn_|{a46}>"),
    ("sentry", When::Always, "<sntrys_|{a60}>"),
    ("supabase", When::Always, "<sbp_|{h40}>"),
    ("supabase secret", When::Always, "<sb_secret_|{a31}>"),
    ("age", When::Always, "<AGE-SECRET-KEY-1|{b58}>"),
    ("telegram", When::Always, "123456789:<AA|{a33}>"),
    (
        "slack hook",
        When::Always,
        "https://hooks.slack.com/services/T0ABCDEFG/B0ABCDEFG/<|{a24}>",
    ),
    (
        "discord hook",
        When::Always,
        "https://discord.com/api/webhooks/123456789012345678/<|{a68}>",
    ),
    ("atlassian", When::Always, "<ATATT3xFfGF0|{a170}>"),
    ("databricks", When::Always, "<dapi|{h32}>"),
    ("gcp refresh", When::Always, "<1//0|{a60}>"),
    ("google hmac", When::Always, "<GOOG1E|{b55}>"),
    (
        "jwt",
        When::Always,
        "<eyJhbGciOiJIUzI1NiJ9.eyJ|{a30}.{a43}>",
    ),
    (
        "azure account",
        When::Always,
        "DefaultEndpointsProtocol=https;AccountName=x;AccountKey=<|{a86}>==;EndpointSuffix=core",
    ),
    (
        "azure sas",
        When::Always,
        "https://x.blob.core.windows.net/c?sv=x&sig=<|{a43}>%3D&se=x",
    ),
    (
        "aws signature",
        When::Always,
        "https://b.s3.amazonaws.com/k?X-Amz-Signature=<|{h64}>&x=y",
    ),
    ("bearer tab", When::Always, "Bearer\t<|{a30}>"),
    ("bearer", When::Always, "Authorization: Bearer <|{a30}>"),
    ("bearer upper", When::Always, "BEARER <|{a30}>"),
    ("nested json", When::Always, r#"{"password": "<|{a14}>"}"#),
    (
        "nested json twice",
        When::Always,
        r#"{\"api_key\": \"<|{a14}>\"}"#,
    ),
    ("camel case", When::Always, "apiKey: '<|{a12}>'"),
    ("assignment", When::Always, "password = <|{a14}>"),
    (
        "query",
        When::Always,
        "https://h/x?api_key=<|{a12}>&model=glm",
    ),
    ("cookie", When::Always, "Cookie: a=b; session=<|{a24}>"),
    ("db url", When::Always, "postgres://u:<|{a11}>@db/x"),
    ("db url srv", When::Always, "mongodb+srv://u:<|{a11}>@db/x"),
    ("env words", When::Always, "<|{env0}>"),
    ("env symbols", When::Always, "<|{env1}>"),
    ("client bearer", When::Always, "<|{client0}>"),
    ("client key", When::Always, "<|{client1}>"),
    ("email", When::Pii, "<|{l7}@example.com>"),
    ("card", When::Pii, "<|4111 1111 1111 1111>"),
    ("ip", When::Pii, "<|10.41.72.93>"),
    ("pem", When::Always, "{pem}"),
    ("pem escaped", When::Always, "{pem escaped}"),
    ("pem cut", When::Last, "{pem cut}"),
];

const PEM_LABELS: [&str; 7] = [
    "RSA PRIVATE KEY",
    "PRIVATE KEY",
    "OPENSSH PRIVATE KEY",
    "EC PRIVATE KEY",
    "ENCRYPTED PRIVATE KEY",
    "DSA PRIVATE KEY",
    "PGP PRIVATE KEY BLOCK",
];

const ENVIRONMENT: [&str; 2] = ["correct horse battery", "p@ss/w0rd+x=Q7"];

const WORDS: &[&str] = &[
    "the",
    "quick",
    "brown",
    "fox",
    "extraordinarily",
    "internationalization",
    "naïve",
    "日本語",
    "🦀",
    "👩‍💻",
    "e\u{301}",
    "Ελλάδα",
    "\"quoted\"",
    "back\\slash",
    "tab\there",
    "line\nbreak",
    "note: this",
    "a = b",
    "x=y",
    "https://example.com/docs/index.html",
    "sk-learn-pipeline",
    "ghost_writer",
    "AT&T",
    "glacier",
    "do",
    "fn main() {}",
    "`code`",
    "C:\\dir",
    "/usr/share/doc",
    "--flag",
    "**bold**",
    "[link](url)",
    "...",
    "Bearer of news",
    "{\"k\": [true, null]}",
    "<b>&amp;</b>",
];

const RUNS: [&str; 5] = ["QUJD", "ab,", "x", "界", "wide-kebab-"];

fn random(rng: &mut Rng, kind: u8, len: usize) -> String {
    let all: &[u8] = match kind {
        b'h' => b"0123456789abcdef",
        b'b' => b"234567ABCDEFGHJKLMNPQRSTUVWXYZ",
        b'u' => b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ",
        b'l' => b"abcdefghijklmnopqrstuvwxyz",
        _ => b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ",
    };
    (0..len)
        .map(|at| match (kind, at) {
            // A digit among the first characters tells it from any prose.
            (b'l', _) => char::from(*rng.pick(all)),
            (_, 1 | 3) => char::from(*rng.pick(b"234567")),
            _ => char::from(*rng.pick(all)),
        })
        .collect()
}

struct Secret {
    kind: usize,
    span: Range<usize>,
    public: usize,
}

enum Part {
    Clean,
    Secret(Secret),
}

/// Everything one field of one choice says.
struct Channel {
    choice: usize,
    field: Field,
    text: String,
    parts: Vec<(Range<usize>, Part)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Field {
    Content,
    Reasoning,
    Refusal,
    Tool(u8),
    /// `error.message`, sent whole.
    Error,
}

#[derive(Clone, Debug)]
struct Piece {
    channel: usize,
    span: Range<usize>,
}

#[derive(Clone, Debug)]
enum Event {
    Data {
        pieces: Vec<Piece>,
        finish: Option<usize>,
        style: u64,
    },
    Comment,
    Blank(usize),
    Other(&'static str),
    Done,
}

#[derive(Clone, Copy, Debug)]
struct Wire {
    crlf: bool,
    spaces: usize,
    escaped: usize,
    logprobs: bool,
    /// The connection breaks after this many thousandths of the bytes.
    cut: Option<usize>,
    /// The largest TCP chunk, or one chunk for each event.
    chunk: Option<usize>,
    chunk_seed: u64,
}

struct Plan {
    policy: Policy,
    clients: [String; 2],
    channels: Vec<Channel>,
}

#[derive(Clone)]
struct Case {
    events: Vec<Event>,
    wire: Wire,
}

impl Plan {
    fn draw(seed: u64) -> (Self, Case) {
        let rng = &mut Rng(seed);
        let policy = if seed.is_multiple_of(2) {
            Policy::Secrets
        } else {
            Policy::SecretsAndPii
        };
        let clients = [random(rng, b'a', 24), random(rng, b'a', 9)];
        let mut plan = Self {
            policy,
            clients,
            channels: Vec::new(),
        };
        let dirty = rng.chance(80);
        let mut tag = 0;
        for choice in 0..rng.range(1, 3) {
            for field in [
                Field::Content,
                Field::Reasoning,
                Field::Tool(0),
                Field::Tool(3),
            ] {
                if rng.chance(if field == Field::Content { 90 } else { 35 }) {
                    let channel = plan.say(rng, choice, field, dirty, &mut tag);
                    plan.channels.push(channel);
                }
            }
        }
        let spoken = plan.channels.len();
        if dirty && rng.chance(10) {
            let channel = plan.say(rng, 9, Field::Error, true, &mut tag);
            plan.channels.push(channel);
        }
        let mut events = plan.interleave(rng, spoken);
        if spoken < plan.channels.len() {
            let span = 0..plan.channels[spoken].text.len();
            events.insert(rng.below(events.len() + 1), data(rng, spoken, span));
        }
        if rng.chance(35) {
            plan.flood(rng, &mut events, &mut tag);
        }
        let quiet = rng.chance(40);
        let mut noisy = Vec::with_capacity(events.len());
        for event in events {
            noisy.push(event);
            if !quiet && rng.chance(4) {
                noisy.push(match rng.below(6) {
                    0..=2 => Event::Comment,
                    3 => Event::Blank(rng.range(1, 400)),
                    4 => Event::Other("event: ping"),
                    _ => Event::Other("data: {\"type\":\"ping\",\"n\":1.50}"),
                });
            }
        }
        if rng.chance(70) {
            noisy.push(Event::Done);
        }
        let wire = Wire {
            crlf: rng.chance(30),
            spaces: rng.below(4),
            escaped: *rng.pick(&[0, 0, 5, 60]),
            logprobs: rng.chance(35),
            cut: rng.chance(20).then(|| rng.below(1000)),
            chunk: *rng.pick(&[None, None, Some(7), Some(90), Some(1500), Some(100_000)]),
            chunk_seed: rng.next(),
        };
        let case = Case {
            events: noisy,
            wire,
        };
        (plan, case)
    }

    fn redactor(&self) -> Redactor {
        static BOTH: LazyLock<[Redactor; 2]> = LazyLock::new(|| {
            [Policy::Secrets, Policy::SecretsAndPii].map(|policy| {
                let names = ["APP_PASSWORD", "A_KEY"].map(str::to_owned);
                Redactor::new(
                    policy,
                    names.into_iter().zip(ENVIRONMENT.map(str::to_owned)),
                )
                .unwrap()
            })
        });
        let mut headers = HeaderMap::new();
        let value = |v: &str| HeaderValue::from_str(v).unwrap();
        headers.insert(
            "authorization",
            value(&format!("Bearer {}", self.clients[0])),
        );
        headers.insert("x-api-key", value(&self.clients[1]));
        BOTH[usize::from(self.policy == Policy::SecretsAndPii)].for_client(&headers)
    }

    fn say(
        &self,
        rng: &mut Rng,
        choice: usize,
        field: Field,
        dirty: bool,
        tag: &mut usize,
    ) -> Channel {
        let mut channel = Channel {
            choice,
            field,
            text: String::new(),
            parts: Vec::new(),
        };
        let mut used = Vec::new();
        channel.clean(prose(rng, "", tag));
        for _ in 0..if dirty { rng.range(0, 4) } else { 1 } {
            let mut open = "";
            let mut close = "";
            if dirty {
                let kind = rng.below(CATALOG.len());
                // The engine treats everything between two keys as one, and a
                // literal said twice cannot be told apart in the result.
                let group = CATALOG[kind].0.split(' ').next();
                if used.contains(&group) {
                    continue;
                }
                used.push(group);
                (open, close) = *rng.pick(&[
                    ("", ""),
                    ("", ""),
                    ("\"", "\""),
                    ("(", ")"),
                    ("\n", "\n"),
                    ("", ","),
                ]);
                channel.clean(open.to_owned());
                channel.secret(rng, self, kind);
                if CATALOG[kind].1 == When::Last {
                    return channel;
                }
            }
            if !open.is_empty() || !close.is_empty() {
                channel.clean(close.to_owned());
            }
            if rng.chance(6) {
                let run = rng.pick(&RUNS);
                let len = rng.range(8_300, 20_000);
                channel.clean(format!(" {} ", run.repeat(len / run.len())));
            }
            channel.clean(prose(rng, " ", tag));
        }
        channel
    }

    /// Cuts the channels in pieces and mixes them, each in its own order.
    fn interleave(&self, rng: &mut Rng, spoken: usize) -> Vec<Event> {
        let mut waiting: Vec<_> = (0..spoken)
            .map(|channel| {
                let text = &self.channels[channel].text;
                let longest = if text.len() > 5_000 {
                    *rng.pick(&[60, 700, 9_000])
                } else {
                    *rng.pick(&[1, 4, 4, 7, 12, 40, 300])
                };
                let mut at = 0;
                let mut pieces = Vec::new();
                while at < text.len() {
                    let mut end = text.len().min(at + rng.range(1, longest));
                    while !text.is_char_boundary(end) {
                        end += 1;
                    }
                    pieces.push(Piece {
                        channel,
                        span: at..end,
                    });
                    at = end;
                }
                pieces.reverse();
                pieces
            })
            .collect();
        let ends = rng.chance(80);
        let sticky = *rng.pick(&[0, 50, 95]);
        let mut events = Vec::new();
        let mut last = 0;
        while waiting.iter().any(|w| !w.is_empty()) {
            let open: Vec<_> = (0..spoken).filter(|c| !waiting[*c].is_empty()).collect();
            if !(open.contains(&last) && rng.chance(sticky)) {
                last = *rng.pick(&open);
            }
            let mut pieces: Vec<_> = waiting[last].pop().into_iter().collect();
            if rng.chance(10) {
                let other = *rng.pick(&open);
                if other != last {
                    pieces.extend(waiting[other].pop());
                }
            }
            let choice = self.channels[last].choice;
            let over = (0..spoken)
                .filter(|c| self.channels[*c].choice == choice)
                .all(|c| waiting[c].is_empty());
            events.push(Event::Data {
                pieces,
                finish: (over && ends).then_some(choice),
                style: rng.next(),
            });
        }
        events
    }

    /// Lets another field speak for a long time while a secret is half said.
    fn flood(&mut self, rng: &mut Rng, events: &mut Vec<Event>, tag: &mut usize) {
        let halves: Vec<_> = events
            .iter()
            .enumerate()
            .filter_map(|(at, event)| {
                let Event::Data { pieces, .. } = event else {
                    return None;
                };
                pieces.iter().find_map(|piece| {
                    let channel = &self.channels[piece.channel];
                    let half = channel.parts.iter().any(|(_, part)| match part {
                        Part::Secret(s) => {
                            s.span.start + s.public + HEAD <= piece.span.end
                                && piece.span.end < s.span.end
                        }
                        Part::Clean => false,
                    });
                    (half && channel.field != Field::Error).then_some((at, channel.choice))
                })
            })
            .collect();
        if halves.is_empty() {
            return;
        }
        let (at, choice) = *rng.pick(&halves);
        let choice = if rng.chance(75) { choice } else { choice + 1 };
        let mut channel = Channel {
            choice,
            field: Field::Refusal,
            text: String::new(),
            parts: Vec::new(),
        };
        let size = rng.range(4_200, 9_000);
        while channel.text.len() < size {
            channel.clean(prose(rng, " ", tag));
        }
        let step = rng.range(20, 400);
        let mut said = Vec::new();
        let mut from = 0;
        while from < channel.text.len() {
            let mut end = channel.text.len().min(from + step);
            while !channel.text.is_char_boundary(end) {
                end += 1;
            }
            said.push(data(rng, self.channels.len(), from..end));
            from = end;
        }
        self.channels.push(channel);
        events.splice(at + 1..at + 1, said);
    }
}

fn data(rng: &mut Rng, channel: usize, span: Range<usize>) -> Event {
    Event::Data {
        pieces: vec![Piece { channel, span }],
        finish: None,
        style: rng.next(),
    }
}

/// Clean words. The numbered word makes every part unlike any other.
fn prose(rng: &mut Rng, before: &str, tag: &mut usize) -> String {
    *tag += 1;
    let letters = [*tag / 676, *tag / 26, *tag].map(|n| char::from(b'a' + (n % 26) as u8));
    let mut out = format!("{before}w{}", letters.iter().collect::<String>());
    for _ in 0..rng.below(12) {
        out.push(' ');
        out.push_str(rng.pick(WORDS));
    }
    out.push(' ');
    out
}

impl Channel {
    fn clean(&mut self, text: String) {
        let start = self.text.len();
        self.text.push_str(&text);
        self.parts.push((start..self.text.len(), Part::Clean));
    }

    fn secret(&mut self, rng: &mut Rng, plan: &Plan, kind: usize) {
        let (_, when, template) = CATALOG[kind];
        let start = self.text.len();
        let (mut open, mut close, mut public) = (start, None, start);
        let mut rest = template;
        while let Some(c) = rest.chars().next() {
            rest = &rest[c.len_utf8()..];
            match c {
                '<' => open = self.text.len(),
                '|' => public = self.text.len(),
                '>' => close = Some(self.text.len()),
                '{' => {
                    let (name, after) = rest.split_once('}').unwrap_or((rest, ""));
                    let sized = name.get(1..).and_then(|n| n.parse().ok());
                    match name {
                        "env0" | "env1" => {
                            self.text.push_str(ENVIRONMENT[usize::from(name == "env1")])
                        }
                        "client0" | "client1" => self
                            .text
                            .push_str(&plan.clients[usize::from(name == "client1")]),
                        "pem" | "pem escaped" | "pem cut" => {
                            let line = if name == "pem escaped" { "\\n" } else { "\n" };
                            let label = rng.pick(&PEM_LABELS);
                            let _ = write!(self.text, "-----BEGIN {label}-----{line}");
                            (open, public) = (self.text.len(), self.text.len());
                            for _ in 0..rng.range(1, 4) {
                                self.text.push_str(&random(rng, b'a', 64));
                                self.text.push_str(line);
                            }
                            close = Some(self.text.len() - line.len());
                            if name != "pem cut" {
                                let _ = write!(self.text, "-----END {label}-----");
                            }
                        }
                        _ => match sized {
                            Some(len) => {
                                self.text.push_str(&random(rng, name.as_bytes()[0], len));
                            }
                            None => {
                                self.text.push('{');
                                continue;
                            }
                        },
                    }
                    rest = after;
                }
                _ => self.text.push(c),
            }
        }
        let part = if when == When::Pii && plan.policy == Policy::Secrets {
            Part::Clean
        } else {
            Part::Secret(Secret {
                kind,
                span: open..close.unwrap_or(self.text.len()),
                public: public - open,
            })
        };
        self.parts.push((start..self.text.len(), part));
    }
}

/// The bytes on the wire and which pieces a client would have received.
struct Sent {
    bytes: Bytes,
    ends: Vec<usize>,
    pieces: Vec<Piece>,
    /// Start of a data line that the end of the connection cut short.
    broken: Option<usize>,
}

fn quote(rng: &mut Rng, text: &str, escaped: usize, out: &mut String) {
    out.push('"');
    for c in text.chars() {
        if escaped > 0 && rng.chance(escaped) {
            for unit in c.encode_utf16(&mut [0; 2]) {
                let _ = if rng.chance(50) {
                    write!(out, "\\u{unit:04x}")
                } else {
                    write!(out, "\\u{unit:04X}")
                };
            }
        } else {
            match c {
                '"' => out.push_str("\\\""),
                '\\' => out.push_str("\\\\"),
                '\n' => out.push_str("\\n"),
                '\t' => out.push_str("\\t"),
                _ => out.push(c),
            }
        }
    }
    out.push('"');
}

fn logprobs(rng: &mut Rng, text: &str, escaped: usize, out: &mut String) {
    out.push_str("{\"content\":[");
    let step = rng.range(1, 3);
    let chars: Vec<char> = text.chars().collect();
    for (at, token) in chars.chunks(chars.len().div_ceil(step).max(1)).enumerate() {
        let token: String = token.iter().collect();
        if at > 0 {
            out.push(',');
        }
        out.push_str("{\"token\":");
        quote(rng, &token, escaped, out);
        let _ = write!(out, ",\"logprob\":-0.5,\"bytes\":{:?}", token.as_bytes());
        out.push_str(",\"top_logprobs\":[{\"token\":");
        quote(rng, &token, escaped, out);
        out.push_str(",\"logprob\":-0.5}]}");
    }
    out.push_str("]}");
}

fn render(plan: &Plan, case: &Case) -> Sent {
    let wire = case.wire;
    let line_end = if wire.crlf { "\r\n" } else { "\n" };
    let start = format!("data:{}", " ".repeat(wire.spaces));
    let mut out = String::new();
    let mut ends = Vec::new();
    let mut lines = Vec::new();
    for event in &case.events {
        match event {
            Event::Comment => {
                let _ = write!(out, ": keepalive{line_end}{line_end}");
            }
            Event::Blank(n) => out.push_str(&line_end.repeat(*n)),
            Event::Other(line) => {
                let _ = write!(out, "{line}{line_end}{line_end}");
            }
            Event::Done => {
                let _ = write!(out, "{start}[DONE]{line_end}{line_end}");
            }
            Event::Data {
                pieces,
                finish,
                style,
            } => {
                let from = out.len();
                out.push_str(&start);
                body(plan, wire, pieces, *finish, &mut Rng(*style), &mut out);
                lines.push((from..out.len(), pieces));
                let _ = write!(out, "{line_end}{line_end}");
            }
        }
        ends.push(out.len());
    }
    let mut bytes = Bytes::from(out);
    if let Some(cut) = wire.cut {
        bytes.truncate(bytes.len() * cut / 1000);
    }
    let received = lines.iter().take_while(|(at, _)| at.end <= bytes.len());
    Sent {
        pieces: received.flat_map(|(_, p)| p.iter().cloned()).collect(),
        broken: lines
            .iter()
            .find(|(at, _)| at.end > bytes.len() && at.start < bytes.len())
            .map(|(at, _)| at.start),
        bytes,
        ends,
    }
}

fn body(
    plan: &Plan,
    wire: Wire,
    pieces: &[Piece],
    finish: Option<usize>,
    rng: &mut Rng,
    out: &mut String,
) {
    let text = |piece: &Piece| &plan.channels[piece.channel].text[piece.span.clone()];
    let of = |piece: &Piece| &plan.channels[piece.channel];
    if let Some(piece) = pieces.iter().find(|p| of(p).field == Field::Error) {
        out.push_str("{\"error\":{\"message\":");
        quote(rng, text(piece), wire.escaped, out);
        out.push_str("}}");
        return;
    }
    out.push_str("{\"id\":\"c\",\"created\":1.50,\"choices\":[");
    let mut choices: Vec<usize> = pieces.iter().map(|p| of(p).choice).chain(finish).collect();
    choices.dedup();
    if choices.len() == 3 && choices[0] == choices[2] {
        choices.pop();
    }
    for (at, choice) in choices.iter().enumerate() {
        if at > 0 {
            out.push_str(", ");
        }
        let _ = write!(out, "{{\"index\":{choice},\"delta\":{{");
        let mut mine: Vec<_> = pieces.iter().filter(|p| of(p).choice == *choice).collect();
        mine.sort_by_key(|p| of(p).field);
        let mut tools = false;
        for (at, piece) in mine.iter().enumerate() {
            if at > 0 {
                out.push(',');
            }
            match of(piece).field {
                Field::Content => out.push_str("\"content\":"),
                Field::Reasoning => out.push_str("\"reasoning_content\":"),
                Field::Refusal => out.push_str("\"refusal\" : "),
                Field::Tool(index) => {
                    if !tools {
                        out.push_str("\"tool_calls\":[");
                    }
                    tools = true;
                    let _ = write!(out, "{{\"index\":{index},\"function\":{{\"arguments\":");
                }
                Field::Error => (),
            }
            quote(rng, text(piece), wire.escaped, out);
            if matches!(of(piece).field, Field::Tool(_)) {
                out.push_str("}}");
            }
        }
        if tools {
            out.push(']');
        }
        out.push('}');
        let content = mine.iter().find(|p| of(p).field == Field::Content);
        if let Some(piece) = content.filter(|_| wire.logprobs) {
            out.push_str(",\"logprobs\":");
            logprobs(rng, text(piece), wire.escaped, out);
        }
        out.push_str(if finish == Some(*choice) {
            ",\"finish_reason\":\"stop\"}"
        } else {
            ",\"finish_reason\":null}"
        });
    }
    out.push_str("]}");
}

#[derive(Clone, Debug)]
struct Failure {
    class: String,
    detail: String,
}

fn fail(failures: &mut Vec<Failure>, class: impl Into<String>, detail: impl Into<String>) {
    failures.push(Failure {
        class: class.into(),
        detail: detail.into(),
    });
}

/// What a client has after it put the pieces together.
#[derive(Default)]
struct Heard {
    texts: BTreeMap<(usize, Field), String>,
    /// The tokens, their bytes and the alternatives of each choice.
    logprobs: BTreeMap<usize, [String; 3]>,
}

impl Heard {
    fn line(&mut self, body: &Value) {
        if let Some(text) = body["error"]["message"].as_str() {
            self.add(9, Field::Error, text);
        }
        for choice in body["choices"].as_array().into_iter().flatten() {
            let index = choice["index"].as_u64().unwrap_or(0) as usize;
            let delta = choice.get("delta").unwrap_or(&choice["message"]);
            for (name, field) in [
                ("content", Field::Content),
                ("reasoning_content", Field::Reasoning),
                ("refusal", Field::Refusal),
            ] {
                if let Some(text) = delta[name].as_str() {
                    self.add(index, field, text);
                }
            }
            for call in delta["tool_calls"].as_array().into_iter().flatten() {
                if let Some(text) = call["function"]["arguments"].as_str() {
                    let tool = call["index"].as_u64().unwrap_or(0) as u8;
                    self.add(index, Field::Tool(tool), text);
                }
            }
            if choice["logprobs"].is_null() {
                // Tokens on both sides of a gap are not next to each other.
                for said in self.logprobs.entry(index).or_default() {
                    said.push('\u{0}');
                }
            }
            let mut spelled = Vec::new();
            for token in choice["logprobs"]["content"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let said = self.logprobs.entry(index).or_default();
                said[0].push_str(token["token"].as_str().unwrap_or(""));
                said[2].push_str(token["top_logprobs"][0]["token"].as_str().unwrap_or(""));
                let bytes = token["bytes"].as_array().into_iter().flatten();
                spelled.extend(bytes.filter_map(|b| Some(b.as_u64()? as u8)));
            }
            if !spelled.is_empty() {
                self.logprobs.entry(index).or_default()[1]
                    .push_str(&String::from_utf8_lossy(&spelled));
            }
        }
    }

    fn add(&mut self, choice: usize, field: Field, text: &str) {
        self.texts
            .entry((choice, field))
            .or_default()
            .push_str(text);
    }
}

/// One channel as it was sent, after the shrinker or a cut took pieces away.
#[derive(Default)]
struct Spoken<'a> {
    text: String,
    /// Clean text between secrets. The first and the last may be empty.
    clean: Vec<String>,
    secrets: Vec<(&'a Secret, &'a str, bool)>,
    /// The shrinker took the middle of a secret, so it is not one any more.
    torn: bool,
}

fn spoken<'a>(plan: &'a Plan, pieces: &[Piece]) -> BTreeMap<(usize, Field), Spoken<'a>> {
    let mut out: BTreeMap<_, Spoken<'a>> = BTreeMap::new();
    for (at, channel) in plan.channels.iter().enumerate() {
        let mine: Vec<_> = pieces.iter().filter(|p| p.channel == at).collect();
        if mine.is_empty() {
            continue;
        }
        let said = out.entry((channel.choice, channel.field)).or_default();
        for piece in &mine {
            said.text.push_str(&channel.text[piece.span.clone()]);
        }
        let mut run = String::new();
        for (range, part) in &channel.parts {
            said.torn |= said.secrets.last().is_some_and(|(.., whole)| !whole)
                && mine.iter().any(|p| p.span.end > range.start);
            let mut had = 0;
            let mut kept = 0;
            let mut next = range.start;
            for piece in &mine {
                let from = piece.span.start.max(range.start);
                let to = piece.span.end.min(range.end);
                if from < to {
                    had += to - from;
                    said.torn |= matches!(part, Part::Secret(_)) && from != next;
                    next = to;
                    if matches!(part, Part::Clean) {
                        run.push_str(&channel.text[from..to]);
                    }
                }
                if let Part::Secret(s) = part {
                    let from = piece.span.start.max(s.span.start);
                    let to = piece.span.end.min(s.span.end);
                    kept += to.saturating_sub(from);
                }
            }
            if let Part::Secret(s) = part
                && had > 0
            {
                said.clean.push(std::mem::take(&mut run));
                let whole = had == range.len() && kept == s.span.len();
                said.secrets.push((s, &channel.text[s.span.clone()], whole));
            }
        }
        said.clean.push(run);
    }
    out
}

/// Whether the clean parts stand in `text` in order, with anything in between.
fn keeps(text: &str, clean: &[String]) -> bool {
    let [first, middle @ ..] = clean else {
        return true;
    };
    let Some((last, middle)) = middle.split_last() else {
        return text == first;
    };
    let Some(mut rest) = text.strip_prefix(first.as_str()) else {
        return false;
    };
    for part in middle {
        let Some(at) = rest.find(part.as_str()) else {
            return false;
        };
        rest = &rest[at + part.len()..];
    }
    rest.ends_with(last.as_str())
}

/// How much of the start of a secret is in `text`, or `usize::MAX` when a part
/// from its middle is.
fn exposed(text: &str, secret: &Secret, value: &str) -> usize {
    let hidden = &value[secret.public..];
    if hidden.len() > WINDOW
        && (HEAD..=hidden.len() - WINDOW).any(|at| text.contains(&hidden[at..at + WINDOW]))
    {
        return usize::MAX;
    }
    (HEAD..=hidden.len())
        .take_while(|len| text.contains(&hidden[..*len]))
        .last()
        .map(|len| hidden[..len].trim_end().len())
        .filter(|len| *len >= HEAD)
        .unwrap_or(0)
}

fn amount(exposed: usize) -> &'static str {
    match exposed {
        0..8 => "5 to 7 leading characters",
        usize::MAX => "the inside",
        _ => "8 or more leading characters",
    }
}

fn excerpt(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= 400 {
        return format!("{text:?}");
    }
    let head: String = chars[..200].iter().collect();
    let tail: String = chars[chars.len() - 200..].iter().collect();
    format!("{head:?} ... {tail:?} ({} characters)", chars.len())
}

fn check(plan: &Plan, case: &Case) -> Vec<Failure> {
    let run = AssertUnwindSafe(|| {
        let mut failures = Vec::new();
        check_stream(plan, case, &mut failures);
        failures
    });
    catch_unwind(run).unwrap_or_else(|panic| {
        let text = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()));
        vec![Failure {
            class: "panic".to_owned(),
            detail: text.unwrap_or_default(),
        }]
    })
}

fn chunks(sent: &Sent, wire: Wire) -> Vec<Bytes> {
    let mut rng = Rng(wire.chunk_seed);
    let mut out = Vec::new();
    let mut at = 0;
    let mut ends = sent.ends.iter();
    while at < sent.bytes.len() {
        let end = match wire.chunk {
            Some(longest) => at + rng.range(1, longest),
            None => *ends.next().unwrap_or(&sent.bytes.len()),
        };
        let end = end.min(sent.bytes.len());
        out.push(sent.bytes.slice(at..end));
        at = end;
    }
    out
}

fn check_lines(out: &[u8], checked: &mut usize, heard: &mut Heard, last: bool) -> Option<String> {
    while *checked < out.len() {
        let rest = &out[*checked..];
        let end = memchr::memchr(b'\n', rest);
        if end.is_none() && !last {
            return None;
        }
        let line = &rest[..end.unwrap_or(rest.len())];
        *checked += end.map_or(rest.len(), |end| end + 1);
        let Some(payload) = line.strip_prefix(b"data:") else {
            continue;
        };
        let payload = payload.trim_ascii();
        if payload == b"[DONE]" {
            continue;
        }
        match serde_json::from_slice::<Value>(payload) {
            Ok(body) => heard.line(&body),
            Err(e) if end.is_some() => {
                return Some(format!("{e}: {}", excerpt(&String::from_utf8_lossy(line))));
            }
            Err(_) => (),
        }
    }
    None
}

/// A line that the connection cut in the middle of its JSON is of no use to
/// any client, and is scanned as plain text.
fn without_broken_end(bytes: &[u8]) -> &[u8] {
    let start = memchr::memrchr(b'\n', bytes).map_or(0, |at| at + 1);
    match bytes[start..].strip_prefix(b"data:") {
        Some(json) if serde_json::from_slice::<Value>(json).is_err() => &bytes[..start],
        _ => bytes,
    }
}

fn without_comments(bytes: &[u8]) -> (Vec<&[u8]>, Vec<&[u8]>) {
    bytes
        .split_inclusive(|b| *b == b'\n')
        .partition(|line| line.starts_with(b":"))
}

fn check_stream(plan: &Plan, case: &Case, failures: &mut Vec<Failure>) {
    let redactor = plan.redactor();
    let sent = render(plan, case);
    let mut stream = Stream::new(redactor.clone());
    let mut out: Vec<u8> = Vec::new();
    let mut checked = 0;
    let mut heard = Heard::default();
    for chunk in chunks(&sent, case.wire) {
        out.extend_from_slice(&stream.push(&chunk));
        if let Some(line) = check_lines(&out, &mut checked, &mut heard, false) {
            return fail(failures, "an emitted line is not JSON", line);
        }
    }
    out.extend_from_slice(&stream.finish());
    if let Some(line) = check_lines(&out, &mut checked, &mut heard, true) {
        return fail(failures, "an emitted line is not JSON", line);
    }

    let said = spoken(plan, &sent.pieces);
    if plan.channels.iter().all(|c| c.is_clean()) {
        // Keepalives may overtake text that is held, everything else stays.
        let sent_whole = without_broken_end(&sent.bytes);
        let out = without_broken_end(&out);
        let same = if case.events.iter().any(|e| matches!(e, Event::Comment)) {
            without_comments(out) == without_comments(sent_whole)
        } else {
            out == sent_whole
        };
        if !same {
            fail(
                failures,
                "a stream without a secret was changed",
                excerpt(&String::from_utf8_lossy(out)),
            );
        }
    }
    for (at, said) in &said {
        let got = heard.texts.get(at).map_or("", String::as_str);
        let alone = heard.texts.keys().filter(|(c, _)| *c == at.0).count() == 1;
        check_field(&redactor, *at, said, got, alone, failures);
        for (secret, value, _) in said.secrets.iter().filter(|(.., whole)| *whole) {
            let name = CATALOG[secret.kind].0;
            if at.1 == Field::Content
                && let Some(tokens) = heard.logprobs.get(&at.0)
                && let Some(n) = tokens
                    .iter()
                    .map(|t| exposed(t, secret, value))
                    .find(|n| *n > 0 && !is_local_part(name, *n, alone))
            {
                fail(
                    failures,
                    format!("stream: logprobs show {} of a secret", amount(n)),
                    format!("{name} {value:?} in {}", excerpt(&tokens[0])),
                );
            }
        }
    }
    if let Some(broken) = sent.broken {
        let raw = String::from_utf8_lossy(&sent.bytes[broken..]);
        for channel in &plan.channels {
            for (_, part) in &channel.parts {
                if let Part::Secret(s) = part
                    && let value = &channel.text[s.span.clone()]
                    && raw.contains(value)
                    && let n = exposed(&String::from_utf8_lossy(&out), s, value)
                    && n > 0
                {
                    fail(
                        failures,
                        format!("stream: a line cut short shows {} of a secret", amount(n)),
                        format!("{} {value:?}", CATALOG[s.kind].0),
                    );
                }
            }
        }
    }
    check_buffered(plan, case, &sent, &said, &redactor, failures);
}

impl Channel {
    fn is_clean(&self) -> bool {
        self.parts.iter().all(|(_, p)| matches!(p, Part::Clean))
    }
}

fn check_field(
    redactor: &Redactor,
    at: (usize, Field),
    said: &Spoken<'_>,
    got: &str,
    alone: bool,
    failures: &mut Vec<Failure>,
) {
    let scrubbed = redactor.text(&said.text);
    let reference = scrubbed.as_deref().unwrap_or(&said.text);
    for (secret, value, complete) in said.secrets.iter().filter(|_| !said.torn) {
        let name = CATALOG[secret.kind].0;
        let missed = exposed(reference, secret, value);
        let shown = exposed(got, secret, value);
        if *complete && missed > 0 {
            fail(
                failures,
                format!("whole text: {name} shows {}", amount(missed)),
                format!("{value:?} in {}", excerpt(reference)),
            );
        }
        // Half a secret is only a secret when the engine says so.
        if shown > 0 && (*complete || missed == 0) && !is_local_part(name, shown, alone) {
            fail(
                failures,
                format!("stream: a field shows {} of a secret", amount(shown)),
                format!("{at:?} {name} {value:?} in {}", excerpt(got)),
            );
        }
    }
    // After an early redaction the punctuation right behind it may belong to
    // the secret, as in `password=ab$c`, so it goes too.
    let mut clean = said.clean.clone();
    if !alone {
        for part in clean.iter_mut().skip(1) {
            let kept = part.trim_start_matches(|c: char| c.is_ascii_punctuation());
            *part = kept.to_owned();
        }
    }
    let whole_keeps = said.torn || keeps(reference, &said.clean);
    if !whole_keeps {
        fail(
            failures,
            "whole text: clean text is lost",
            format!("{at:?} {}", excerpt(reference)),
        );
    }
    if whole_keeps && !said.torn && !keeps(got, &clean) {
        fail(
            failures,
            "stream: clean text is lost",
            format!("{at:?} got {} for {}", excerpt(got), excerpt(&said.text)),
        );
    }
    // An address is masked in its own form, not with the marker.
    let marked = |(secret, _, complete): &&(&Secret, &str, bool)| {
        *complete && CATALOG[secret.kind].0 != "ip"
    };
    let marks = |text: &str| text.matches(MARKER).count() + text.matches(MASKED).count();
    // A private key without its end hides the secrets after it, and one marker
    // can stand for two secrets when the first is redacted early.
    let expected = said.secrets.iter().filter(marked).count();
    let expected = expected.min(if alone { marks(reference) } else { 1 });
    if expected > marks(got) {
        fail(
            failures,
            "stream: a secret left no marker",
            format!("{at:?} {}", excerpt(got)),
        );
    }
    // The first line of a private key is sent before anything secret follows,
    // and text that another field interrupts for long is redacted early.
    let has_key = said
        .secrets
        .iter()
        .any(|(s, ..)| CATALOG[s.kind].0.starts_with("pem"));
    if alone && !has_key && got != reference {
        fail(
            failures,
            PARITY,
            format!("{at:?} got {} not {}", excerpt(got), excerpt(reference)),
        );
    }
}

/// The name in an address is only a word until the `@` is said. When another
/// field of the choice interrupts it there for long, it has to be sent.
fn is_local_part(name: &str, shown: usize, alone: bool) -> bool {
    name == "email" && shown <= 7 && !alone
}

/// A number that was taken for a personal one before the rest was said.
const MASKED: &str = "***-**-****";

const PARITY: &str = "parity: streamed text differs from whole text";

/// The same answer as one reply, with its tokens listed next to it.
fn check_buffered(
    plan: &Plan,
    case: &Case,
    sent: &Sent,
    said: &BTreeMap<(usize, Field), Spoken<'_>>,
    redactor: &Redactor,
    failures: &mut Vec<Failure>,
) {
    let rng = &mut Rng(case.wire.chunk_seed);
    for ((choice, field), said) in said {
        if *field != Field::Content {
            continue;
        }
        let mut tokens = String::new();
        for piece in &sent.pieces {
            let channel = &plan.channels[piece.channel];
            if (channel.choice, channel.field) == (*choice, *field) {
                let mut some = String::new();
                logprobs(rng, &channel.text[piece.span.clone()], 0, &mut some);
                let some = some
                    .trim_start_matches("{\"content\":[")
                    .trim_end_matches("]}");
                if !tokens.is_empty() {
                    tokens.push(',');
                }
                // The nested list ends in `]}` as well.
                let _ = write!(tokens, "{some}]}}");
            }
        }
        let mut content = String::new();
        quote(rng, &said.text, case.wire.escaped, &mut content);
        let body = format!(
            "{{\"choices\":[{{\"index\":{choice},\"message\":{{\"content\":{content}}},\"logprobs\":{{\"content\":[{tokens}]}}}}]}}"
        );
        assert!(serde_json::from_str::<Value>(&body).is_ok(), "{body}");
        let out = redactor.bytes(body.as_bytes());
        let out = out.as_deref().unwrap_or(body.as_bytes());
        let Ok(reply) = serde_json::from_slice(out) else {
            fail(
                failures,
                "buffered: the reply is not JSON",
                excerpt(&String::from_utf8_lossy(out)),
            );
            continue;
        };
        let mut heard = Heard::default();
        heard.line(&reply);
        for (secret, value, _) in said.secrets.iter().filter(|(.., complete)| *complete) {
            let tokens = heard.logprobs.get(choice).into_iter().flatten();
            if let Some(n) = tokens.map(|t| exposed(t, secret, value)).find(|n| *n > 0) {
                fail(
                    failures,
                    format!("buffered: logprobs show {} of a secret", amount(n)),
                    format!("{} {value:?}", CATALOG[secret.kind].0),
                );
            }
        }
    }
}

/// Takes events, pieces and options away for as long as the failure stays.
fn shrink(plan: &Plan, mut case: Case, class: &str) -> (Case, Failure) {
    let mut runs = 0;
    let is_whole = |f: &Failure| f.class.starts_with("whole text");
    let whole_fails = check(plan, &case).iter().any(is_whole);
    let mut try_case = |case: &Case| {
        runs += 1;
        (runs <= MAX_SHRINK_RUNS)
            .then(|| check(plan, case))
            .filter(|failures| whole_fails || !failures.iter().any(is_whole))
            .and_then(|failures| failures.into_iter().find(|f| f.class == class))
    };
    let Some(mut best) = try_case(&case) else {
        let detail = "does not reproduce".to_owned();
        let class = class.to_owned();
        return (case, Failure { class, detail });
    };
    let plain: [fn(&mut Wire); 6] = [
        |w| w.cut = None,
        |w| w.chunk = None,
        |w| w.escaped = 0,
        |w| w.logprobs = false,
        |w| w.crlf = false,
        |w| w.spaces = 1,
    ];
    for simplify in plain {
        let mut next = case.clone();
        simplify(&mut next.wire);
        if let Some(failure) = try_case(&next) {
            (case, best) = (next, failure);
        }
    }
    loop {
        let before = (case.events.len(), weight(&case));
        let mut size = case.events.len().div_ceil(2);
        while size > 0 {
            let mut at = 0;
            while at < case.events.len() {
                let mut next = case.clone();
                next.events.drain(at..next.events.len().min(at + size));
                if let Some(failure) = try_case(&next) {
                    (case, best) = (next, failure);
                } else {
                    at += size;
                }
            }
            size /= 2;
        }
        let mut at = 0;
        while at + 1 < case.events.len() {
            if let Some(both) = merged(&case.events[at], &case.events[at + 1]) {
                let mut next = case.clone();
                next.events.splice(at..at + 2, [both]);
                if let Some(failure) = try_case(&next) {
                    (case, best) = (next, failure);
                    continue;
                }
            }
            at += 1;
        }
        for at in 0..case.events.len() {
            for next in smaller(plan, &case.events[at]) {
                let mut next_case = case.clone();
                next_case.events[at] = next;
                if let Some(failure) = try_case(&next_case) {
                    (case, best) = (next_case, failure);
                    break;
                }
            }
        }
        if before == (case.events.len(), weight(&case)) {
            return (case, best);
        }
    }
}

/// Two events that go on in the same field as one.
fn merged(first: &Event, second: &Event) -> Option<Event> {
    let (
        Event::Data { pieces: a, .. },
        Event::Data {
            pieces: b,
            finish,
            style,
        },
    ) = (first, second)
    else {
        return None;
    };
    let ([a], [b]) = (a.as_slice(), b.as_slice()) else {
        return None;
    };
    (a.channel == b.channel && a.span.end == b.span.start).then(|| Event::Data {
        pieces: vec![Piece {
            channel: a.channel,
            span: a.span.start..b.span.end,
        }],
        finish: *finish,
        style: *style,
    })
}

/// The events in a form that can be read and copied in a unit test.
fn story(plan: &Plan, case: &Case) -> String {
    let mut out = String::new();
    for event in case.events.iter().take(40) {
        out.push_str("\n     ");
        match event {
            Event::Data { pieces, finish, .. } => {
                for piece in pieces {
                    let channel = &plan.channels[piece.channel];
                    let text = excerpt(&channel.text[piece.span.clone()]);
                    let _ = write!(out, "[{}] {:?} {text} ", channel.choice, channel.field);
                }
                if let Some(choice) = finish {
                    let _ = write!(out, "[{choice}] finish");
                }
            }
            other => {
                let _ = write!(out, "{other:?}");
            }
        }
    }
    out
}

fn weight(case: &Case) -> usize {
    let one = |event: &Event| match event {
        Event::Data { pieces, finish, .. } => {
            pieces.iter().map(|p| 1 + p.span.len()).sum::<usize>() + usize::from(finish.is_some())
        }
        Event::Blank(n) => *n,
        _ => 1,
    };
    case.events.iter().map(one).sum()
}

fn smaller(plan: &Plan, event: &Event) -> Vec<Event> {
    match event {
        Event::Data {
            pieces,
            finish,
            style,
        } => {
            let with = |pieces: Vec<Piece>, finish| Event::Data {
                pieces,
                finish,
                style: *style,
            };
            let mut out = Vec::new();
            if finish.is_some() {
                out.push(with(pieces.clone(), None));
            }
            for at in 0..pieces.len() {
                if pieces.len() > 1 {
                    let mut fewer = pieces.clone();
                    fewer.remove(at);
                    out.push(with(fewer, *finish));
                }
                let span = &pieces[at].span;
                let text = &plan.channels[pieces[at].channel].text;
                let mut cut = span.len() / 2;
                while cut > 0 {
                    for half in [span.start + cut..span.end, span.start..span.end - cut] {
                        if text.is_char_boundary(half.start) && text.is_char_boundary(half.end) {
                            let mut shorter = pieces.clone();
                            shorter[at].span = half;
                            out.push(with(shorter, *finish));
                        }
                    }
                    cut /= 2;
                }
            }
            out
        }
        Event::Blank(n) if *n > 1 => vec![Event::Blank(1), Event::Blank(n / 2)],
        _ => Vec::new(),
    }
}

struct Found {
    seeds: u64,
    first: u64,
}

struct Report {
    ran: usize,
    found: BTreeMap<String, Found>,
}

fn seeds() -> Vec<u64> {
    let var = |name: &str| Some(std::env::var(name).ok()?.parse::<u64>().expect("a number"));
    match var("DST_SEED") {
        Some(seed) => vec![seed],
        None => (0..var("DST_SEEDS").unwrap_or(DEFAULT_SEEDS))
            .map(|n| SEED_BASE ^ n)
            .collect(),
    }
}

fn report() -> &'static Report {
    static REPORT: OnceLock<Report> = OnceLock::new();
    REPORT.get_or_init(|| {
        let seeds = seeds();
        let next = AtomicU64::new(0);
        let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(16));
        let mut found: BTreeMap<String, Found> = BTreeMap::new();
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        let mut mine = Vec::new();
                        while let Some(seed) =
                            seeds.get(next.fetch_add(1, Ordering::Relaxed) as usize)
                        {
                            let (plan, case) = Plan::draw(*seed);
                            let mut classes: Vec<_> =
                                check(&plan, &case).into_iter().map(|f| f.class).collect();
                            classes.sort_unstable();
                            classes.dedup();
                            mine.extend(classes.into_iter().map(|class| (class, *seed)));
                        }
                        mine
                    })
                })
                .collect();
            for (class, seed) in workers.into_iter().flat_map(|w| w.join().unwrap()) {
                let entry = found.entry(class).or_insert(Found {
                    seeds: 0,
                    first: seed,
                });
                entry.seeds += 1;
                entry.first = entry.first.min(seed);
            }
        });
        Report {
            ran: seeds.len(),
            found,
        }
    })
}

/// Shrinks the first seed of each kind of failure and fails with all of them.
fn assert_none(wanted: impl Fn(&str) -> bool) {
    let report = report();
    let mut text = String::new();
    for (class, found) in report.found.iter().filter(|(class, _)| wanted(class)) {
        let (plan, case) = Plan::draw(found.first);
        let (case, failure) = shrink(&plan, case, class);
        let _ = writeln!(
            text,
            "\n== {class}\n   {} of {} seeds, replay with DST_SEED={}\n   {:?} {:?}, {} events\n   {}{}",
            found.seeds,
            report.ran,
            found.first,
            plan.policy,
            case.wire,
            case.events.len(),
            failure.detail,
            story(&plan, &case),
        );
    }
    assert!(text.is_empty(), "{text}");
}

#[test]
fn no_secret_and_no_clean_text_is_lost_in_a_stream() {
    assert_none(|class| class != PARITY);
}

#[test]
fn streamed_text_is_redacted_like_whole_text() {
    assert_none(|class| class == PARITY);
}

#[test]
fn every_catalog_entry_is_redacted_in_whole_text() {
    let mut missed = Vec::new();
    for (kind, (name, ..)) in CATALOG.iter().enumerate() {
        let plan = Plan {
            policy: Policy::SecretsAndPii,
            clients: ["aB3dE5fG7hJ9kL2mN4pQ6rS8".into(), "zQ8wX7cV6".into()],
            channels: Vec::new(),
        };
        let mut channel = Channel {
            choice: 0,
            field: Field::Content,
            text: String::new(),
            parts: Vec::new(),
        };
        channel.clean("see ".to_owned());
        channel.secret(&mut Rng(kind as u64), &plan, kind);
        let out = plan.redactor().text(&channel.text).unwrap_or_default();
        let Part::Secret(secret) = &channel.parts[1].1 else {
            continue;
        };
        if out.is_empty() || exposed(&out, secret, &channel.text[secret.span.clone()]) > 0 {
            missed.push((*name, out));
        }
    }
    assert!(missed.is_empty(), "{missed:#?}");
}

#[test]
fn the_generator_reaches_every_case() {
    let mut kinds = vec![0; CATALOG.len()];
    let mut reached = BTreeMap::new();
    for seed in (0..DEFAULT_SEEDS).map(|n| SEED_BASE ^ n) {
        let (plan, case) = Plan::draw(seed);
        let sent = render(&plan, &case);
        let mut saw = |name: &'static str, yes: bool| {
            *reached.entry(name).or_insert(0) += u32::from(yes);
        };
        saw("policy secrets", plan.policy == Policy::Secrets);
        saw("policy pii", plan.policy == Policy::SecretsAndPii);
        saw("clean", plan.channels.iter().all(Channel::is_clean));
        saw("choices", plan.channels.iter().any(|c| c.choice == 1));
        saw(
            "sibling",
            plan.channels.iter().any(|c| c.field == Field::Refusal),
        );
        saw(
            "long run",
            plan.channels.iter().any(|c| c.text.len() > 8192),
        );
        saw("cut line", sent.broken.is_some());
        saw("crlf", case.wire.crlf);
        saw("logprobs", case.wire.logprobs);
        saw("escapes", case.wire.escaped > 0);
        for event in &case.events {
            saw("comment", matches!(event, Event::Comment));
            saw("blank lines", matches!(event, Event::Blank(100..)));
        }
        for (_, part) in plan.channels.iter().flat_map(|c| &c.parts) {
            if let Part::Secret(s) = part {
                kinds[s.kind] += 1;
            }
        }
    }
    assert!(reached.values().all(|n| *n > 0), "{reached:?}");
    assert!(kinds.iter().all(|n| *n > 0), "{kinds:?}");
}

/// Compares two sizes on the same machine, so only the growth counts.
#[test]
fn blank_lines_behind_held_text_cost_the_same_each() {
    let plan = Plan::draw(SEED_BASE).0;
    let held = Bytes::from_static(
        b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"extraordinarily\"}}]}\n\n",
    );
    let blank = Bytes::from_static(b"\n");
    let cost = |lines: usize| {
        (0..7)
            .map(|_| {
                let mut stream = Stream::new(plan.redactor());
                stream.push(&held);
                let start = Instant::now();
                for _ in 0..lines {
                    stream.push(&blank);
                }
                start.elapsed()
            })
            .min()
            .unwrap_or(Duration::MAX)
    };
    let (few, many) = (cost(16_000), cost(128_000));
    let growth = many.as_secs_f64() / few.as_secs_f64();
    assert!(
        growth < 24.0,
        "8 times the blank lines cost {growth:.0} times as much ({few:?}, {many:?})"
    );
}
