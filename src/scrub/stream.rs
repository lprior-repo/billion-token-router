use super::{
    MARKER, Policy, Redactor, json,
    patterns::PREFIXES,
    span::{
        Edit, KEY_BEGIN, changed, ends_inside_key, floor, is_number_char, is_token_byte, key_end,
        may_start_token, number_groups_start, splice, tail, whole_chars, word_start,
    },
    unfinished::{Half, SCHEMES, Skip, Value, common_start, half_a_secret},
};
use bytes::{Bytes, BytesMut};
use serde::{
    Deserialize,
    de::{Deserializer, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use std::{borrow::Cow, collections::VecDeque, fmt, ops::Range};

const MAX_LINE: usize = 512 * 1024;
const MAX_QUEUED: usize = 4 * MAX_LINE;
const MAX_HELD: usize = 8 * 1024;
const SIBLING_WAIT: usize = 4 * 1024;
const OVERLAP: usize = 4 * 1024;
const CONTEXT: usize = 256;
const HOLD_FROM: usize = 8;
const MAX_CHANNELS: usize = 128;
const KEY_END_LINE: usize = 128;
const WHOLE_FIELDS: [&str; 7] = ["role", "id", "type", "name", "format", "signature", "data"];
const LINE_COST: usize = 256;
const RAW: u64 = u64::MAX;

type ChannelId = (u64, String);

/// The number of a line, counted from the first of the stream, and of a
/// fragment in it.
type Place = (usize, usize);

pub struct Stream {
    redactor: Redactor,
    partial: BytesMut,
    overlong: bool,
    queue: VecDeque<Line>,
    first: usize,
    comments: Vec<usize>,
    queued: usize,
    channels: Vec<Channel>,
    clean_envelope: Vec<u8>,
}

struct Line {
    raw: Bytes,
    edits: Vec<Edit>,
    fragments: Vec<Fragment>,
    /// The token probabilities of each choice in the line.
    logprobs: Vec<(u64, Range<usize>)>,
}

struct Fragment {
    /// The choice that the text belongs to.
    choice: u64,
    span: Range<usize>,
    json: bool,
    undecided: usize,
    text: String,
    redacted: bool,
}

struct Channel {
    id: ChannelId,
    context: String,
    held: String,
    undecided: VecDeque<Place>,
    skip: Skip,
    key_tail: String,
    /// What may still come of a known literal that was redacted early, once
    /// for each of its spellings.
    literal_rests: Vec<String>,
    or_number: bool,
    abroad: bool,
    /// The value that [`Skip::Token`] is about.
    value: Value,
    finished: bool,
}

struct Verdict {
    text: String,
    cut: Range<usize>,
    replacement: String,
}

#[derive(Default)]
struct Event<'a> {
    texts: Vec<Text<'a>>,
    logprobs: Vec<(u64, Range<usize>)>,
    finished: Vec<u64>,
}

struct Text<'a> {
    channel: ChannelId,
    span: Range<usize>,
    value: Cow<'a, str>,
}

impl Stream {
    pub fn new(redactor: Redactor) -> Self {
        Self {
            redactor,
            partial: BytesMut::new(),
            overlong: false,
            queue: VecDeque::new(),
            first: 0,
            comments: Vec::new(),
            queued: 0,
            channels: Vec::new(),
            clean_envelope: Vec::new(),
        }
    }

    pub fn push(&mut self, chunk: &Bytes) -> Bytes {
        let mut fresh = self.partial.is_empty() && self.queue.is_empty();
        let mut out = Vec::new();
        let mut start = 0;
        for end in memchr::memchr_iter(b'\n', chunk) {
            let mut line = chunk.slice(start..=end);
            start = end + 1;
            if !self.partial.is_empty() {
                self.partial.extend_from_slice(&line);
                line = self.partial.split().freeze();
            }
            if self.overlong {
                self.overlong_part(line);
                self.settle(|_| true);
                self.overlong = false;
            } else {
                self.line(line);
            }
            if self.is_full() {
                self.flush();
            }
            // Lines that could go already must not count as a long wait.
            if self.queued > SIBLING_WAIT || self.is_full() {
                self.release(&mut out);
                fresh = false;
            }
        }
        self.partial.extend_from_slice(&chunk[start..]);
        if self.overlong || self.partial.len() > MAX_LINE {
            if !self.overlong {
                self.flush();
                self.overlong = true;
            }
            let whole = whole_chars(&self.partial);
            let part = self.partial.split_to(whole).freeze();
            self.overlong_part(part);
        }
        if fresh && self.partial.is_empty() && self.queue.iter().all(Line::is_clean) {
            self.first += self.queue.len();
            self.queue.clear();
            self.comments.clear();
            self.queued = 0;
            return chunk.clone();
        }
        self.release(&mut out);
        out.into()
    }

    pub fn finish(&mut self) -> Bytes {
        if !self.partial.is_empty() {
            let rest = self.partial.split().freeze();
            if is_half_an_event(&rest) && !self.overlong {
                // Without its end no client can use the line, and a secret in
                // half a JSON string is hard to recognize.
            } else if self.overlong {
                self.overlong_part(rest);
            } else {
                self.line(rest);
            }
        }
        self.overlong = false;
        self.settle(|_| true);
        let mut out = Vec::new();
        self.release(&mut out);
        out.into()
    }

    fn is_full(&self) -> bool {
        self.queued + self.queue.len() * LINE_COST > MAX_QUEUED
    }

    fn follow_fragment(&mut self, channel: usize, line: &mut Line, fragment: Fragment) {
        let place = (self.first + self.queue.len(), line.fragments.len());
        self.channels[channel].undecided.push_back(place);
        line.fragments.push(fragment);
    }

    fn enqueue(&mut self, line: Line) {
        self.queued += line.raw.len();
        self.queue.push_back(line);
    }

    fn release(&mut self, out: &mut Vec<u8>) {
        while self.queue.front().is_some_and(Line::is_decided) {
            if let Some(line) = self.queue.pop_front() {
                self.first += 1;
                self.queued -= line.raw.len();
                line.render(out);
            }
        }
        for number in std::mem::take(&mut self.comments) {
            if let Some(at) = number.checked_sub(self.first) {
                let empty = Line::plain(Bytes::new());
                let comment = std::mem::replace(&mut self.queue[at], empty);
                self.queued -= comment.raw.len();
                comment.render(out);
            }
        }
    }

    fn overlong_part(&mut self, raw: Bytes) {
        if raw.is_empty() {
            return;
        }
        let text = String::from_utf8_lossy(&raw).into_owned();
        let channel = self.channel((RAW, String::new()));
        let fragment = Fragment::new(RAW, 0..raw.len(), false, text.len());
        let mut line = Line::plain(raw);
        self.follow_fragment(channel, &mut line, fragment);
        self.enqueue(line);
        self.extend(channel, &text);
    }

    fn line(&mut self, raw: Bytes) {
        let mut line = Line::plain(raw.clone());
        let content = raw.trim_ascii();
        if content.is_empty() {
            return self.enqueue(line);
        }
        let payload = content
            .strip_prefix(b"data:")
            .map_or(content, <[u8]>::trim_ascii_start);
        if payload == b"[DONE]" {
            self.settle(|_| true);
            return self.enqueue(line);
        }
        let Some(json) = std::str::from_utf8(payload).ok().and_then(json::valid) else {
            if let Some(clean) = self.redactor.text(&String::from_utf8_lossy(content)) {
                let start = raw.len() - raw.trim_ascii_start().len();
                line.edits.push((start..start + content.len(), clean));
            }
            if raw.starts_with(b":") {
                self.comments.push(self.first + self.queue.len());
            }
            return self.enqueue(line);
        };
        let base = offset(&raw, json.as_bytes());
        let event = Event::parse(json).unwrap_or_default();
        line.edits = self.scrub_envelope(json, &event);
        for (at, _) in &mut line.edits {
            *at = shift(at, base);
        }
        self.follow(event, base, line);
    }

    fn scrub_envelope(&mut self, json: &str, event: &Event<'_>) -> Vec<Edit> {
        let spans: Vec<_> = event.texts.iter().map(|t| t.span.clone()).collect();
        let ends = spans.iter().map(|s| s.start).chain([json.len()]);
        let starts = [0].into_iter().chain(spans.iter().map(|s| s.end));
        let mut envelope = Vec::with_capacity(self.clean_envelope.len());
        for (start, end) in starts.zip(ends) {
            envelope.extend_from_slice(&json.as_bytes()[start..end]);
        }
        if envelope == self.clean_envelope {
            return Vec::new();
        }
        let edits = json::scrub(&self.redactor, json, &spans);
        if edits.is_empty() {
            self.clean_envelope = envelope;
        }
        edits
    }

    fn follow(&mut self, event: Event<'_>, base: usize, mut line: Line) {
        self.make_room(&event.texts);
        let mut texts = Vec::with_capacity(event.texts.len());
        for text in event.texts {
            let choice = text.channel.0;
            let channel = self.channel(text.channel);
            let fragment = Fragment::new(choice, shift(&text.span, base), true, text.value.len());
            self.follow_fragment(channel, &mut line, fragment);
            texts.push((channel, text.value));
        }
        line.logprobs = event
            .logprobs
            .iter()
            .map(|(choice, at)| (*choice, shift(at, base)))
            .collect();
        if self.queued > SIBLING_WAIT {
            for at in 0..self.channels.len() {
                let same_choice = |c: usize| self.channels[c].id.0 == self.channels[at].id.0;
                if texts.iter().any(|(c, _)| same_choice(*c))
                    && !texts.iter().any(|(c, _)| *c == at)
                {
                    self.flush_channel(at);
                }
            }
        }
        self.enqueue(line);
        for (channel, text) in texts {
            self.extend(channel, &text);
        }
        self.settle(|choice| event.finished.contains(&choice));
        for channel in &mut self.channels {
            channel.finished |= event.finished.contains(&channel.id.0);
        }
    }

    fn make_room(&mut self, texts: &[Text<'_>]) {
        let known = |t: &&Text<'_>| self.channels.iter().any(|c| c.id == t.channel);
        let new = texts.len() - texts.iter().filter(known).count();
        let room = MAX_CHANNELS.saturating_sub(new);
        if self.channels.len() <= room {
            return;
        }
        let idle = |c: &Channel| !texts.iter().any(|t| t.channel == c.id);
        self.forget(room, |c| c.finished && idle(c));
        self.forget(room, |c| c.is_settled() && idle(c));
        if self.channels.len() > room {
            self.flush();
            self.forget(room, Channel::is_settled);
            self.forget(room, |_| true);
        }
    }

    /// Drop the oldest channels until `room` are left. Only channels without
    /// held text can go, since queued fragments wait for the others.
    fn forget(&mut self, room: usize, which: impl Fn(&Channel) -> bool) {
        let mut excess = self.channels.len().saturating_sub(room);
        self.channels.retain(|channel| {
            let gone = excess > 0 && channel.held.is_empty() && which(channel);
            excess -= usize::from(gone);
            !gone
        });
    }

    fn channel(&mut self, id: ChannelId) -> usize {
        if let Some(at) = self.channels.iter().position(|c| c.id == id) {
            return at;
        }
        self.channels.push(Channel {
            id,
            context: String::new(),
            held: String::new(),
            undecided: VecDeque::new(),
            skip: Skip::Nothing,
            key_tail: String::new(),
            literal_rests: Vec::new(),
            or_number: false,
            abroad: false,
            value: Value::default(),
            finished: false,
        });
        self.channels.len() - 1
    }

    fn extend(&mut self, at: usize, text: &str) {
        self.channels[at].held.push_str(text);
        self.channels[at].finished = false;
        loop {
            self.drop_continuation(at);
            let channel = &self.channels[at];
            let releasable = channel.releasable(&self.redactor);
            let forced = releasable == 0 && channel.held.len() > MAX_HELD;
            let len = if forced {
                channel.forced(&self.redactor)
            } else {
                releasable
            };
            if len == 0 {
                return;
            }
            self.decide(at, len);
            if forced && self.channels[at].skip == Skip::Token && !self.channels[at].held.is_empty()
            {
                self.channels[at].skip = Skip::Nothing;
            }
        }
    }

    fn settle(&mut self, choice: impl Fn(u64) -> bool) {
        for at in 0..self.channels.len() {
            if choice(self.channels[at].id.0) {
                self.decide_all(at);
            }
        }
    }

    /// Decide everything while the answer goes on, so half a key may be held.
    fn flush(&mut self) {
        for at in 0..self.channels.len() {
            self.flush_channel(at);
        }
    }

    fn flush_channel(&mut self, at: usize) {
        while let Some(half) = self.channels[at].half_a_secret(&self.redactor) {
            self.decide(at, half.start);
            self.drop_continuation(at);
            self.redact_held(at, half);
        }
        self.decide_all(at);
    }

    fn redact_held(&mut self, at: usize, half: Half) {
        let channel = &mut self.channels[at];
        if channel.held.is_empty() {
            return;
        }
        let len = match half.skip {
            // The space or bracket after a number may be the end of it.
            Skip::Number => channel
                .held
                .trim_end_matches(|c: char| !c.is_ascii_digit())
                .len(),
            Skip::Token => half.value.len_in(&channel.held),
            _ => channel.held.len(),
        };
        let text: String = channel.held.drain(..len).collect();
        channel.context.push_str(MARKER);
        channel.skip = half.skip;
        channel.value = half.value;
        channel.literal_rests = half.literal_rests;
        channel.or_number = half.or_number;
        channel.abroad = half.abroad;
        channel.key_tail = tail(&text, KEY_END_LINE).to_owned();
        let verdict = Verdict {
            cut: 0..text.len(),
            text,
            replacement: MARKER.to_owned(),
        };
        self.apply(at, &verdict);
    }

    fn decide_all(&mut self, at: usize) {
        self.drop_continuation(at);
        self.decide(at, self.channels[at].held.len());
    }

    fn decide(&mut self, at: usize, len: usize) {
        if len > 0 {
            let verdict = self.channels[at].decide(&self.redactor, len);
            self.apply(at, &verdict);
        }
    }

    fn drop_continuation(&mut self, at: usize) {
        let len = self.channels[at].continuation();
        if len > 0 {
            let text: String = self.channels[at].held.drain(..len).collect();
            let verdict = Verdict {
                text,
                cut: 0..len,
                replacement: String::new(),
            };
            self.apply(at, &verdict);
        }
    }

    fn apply(&mut self, channel: usize, verdict: &Verdict) {
        let Verdict {
            text,
            cut,
            replacement,
        } = verdict;
        let mut replacement = Some(replacement.as_str());
        let mut start = 0;
        while start < text.len() {
            let Some(&(line, at)) = self.channels[channel].undecided.front() else {
                break;
            };
            let fragment = &mut self.queue[line - self.first].fragments[at];
            let end = text.len().min(start + fragment.undecided);
            fragment.undecided -= end - start;
            if fragment.undecided == 0 {
                self.channels[channel].undecided.pop_front();
            }
            if start < cut.start {
                fragment.text.push_str(&text[start..end.min(cut.start)]);
            }
            if cut.start < end && start < cut.end {
                fragment.redacted = true;
                fragment.text.push_str(replacement.take().unwrap_or(""));
            }
            if end > cut.end {
                fragment.text.push_str(&text[start.max(cut.end)..end]);
            }
            start = end;
        }
    }
}

impl Line {
    fn plain(raw: Bytes) -> Self {
        Self {
            raw,
            edits: Vec::new(),
            fragments: Vec::new(),
            logprobs: Vec::new(),
        }
    }

    fn is_decided(&self) -> bool {
        self.fragments.iter().all(|f| f.undecided == 0)
    }

    fn is_clean(&self) -> bool {
        self.edits.is_empty()
            && self
                .fragments
                .iter()
                .all(|f| f.undecided == 0 && !f.redacted)
    }

    fn render(self, out: &mut Vec<u8>) {
        let mut edits = self.edits;
        let redacted = |choice| {
            self.fragments
                .iter()
                .any(|f| f.redacted && f.choice == choice)
        };
        for (choice, logprobs) in self.logprobs {
            if redacted(choice) {
                edits.retain(|(at, _)| !logprobs.contains(&at.start));
                edits.push((logprobs, "null".to_owned()));
            }
        }
        for fragment in self.fragments.into_iter().filter(|f| f.redacted) {
            let text = if fragment.json {
                json::encode(&fragment.text)
            } else {
                fragment.text
            };
            edits.push((fragment.span, text));
        }
        splice(&self.raw, edits, out);
    }
}

impl Fragment {
    fn new(choice: u64, span: Range<usize>, json: bool, undecided: usize) -> Self {
        Self {
            choice,
            span,
            json,
            undecided,
            text: String::new(),
            redacted: false,
        }
    }
}

impl Channel {
    fn is_settled(&self) -> bool {
        self.held.is_empty() && self.skip == Skip::Nothing
    }

    fn releasable(&self, redactor: &Redactor) -> usize {
        if self.skip == Skip::PrivateKey {
            return 0;
        }
        let held = self.held.as_str();
        let everything = redactor.policy == Policy::SecretsAndPii;
        let word = word_start(held);
        let context = if word == 0 {
            &self.context[..word_start(&self.context)]
        } else {
            &self.context
        };
        let sent = if word == 0 {
            self.context.len() - context.len()
        } else {
            0
        };
        let length = held.len() - word + sent;
        let before = || held[..word].chars().rev().chain(context.chars().rev());
        let assigned = || {
            before()
                .find(|c| !c.is_whitespace() && !matches!(c, '"' | '\'' | '`'))
                .is_some_and(|c| matches!(c, ':' | '='))
        };
        let authorized = || {
            SCHEMES.iter().any(|scheme| {
                let mut before = before().skip_while(|c| c.is_whitespace());
                scheme
                    .chars()
                    .rev()
                    .all(|c| before.next().is_some_and(|b| b.eq_ignore_ascii_case(&c)))
            })
        };
        let known = || {
            let start = self.context.len() - sent;
            may_start_token_two(&self.context[start..], &held[word..], &PREFIXES)
        };
        let mut end = held.len();
        if length > 0
            && (everything || length >= HOLD_FROM || assigned() || authorized() || known())
        {
            end = word;
        }
        if everything {
            end = number_groups_start(held, end);
        }
        let sent = self.context.len();
        while let Some(start) = redactor
            .literals()
            .filter_map(|literal| literal_across_two(&self.context, held, literal, sent + end))
            .min()
        {
            if start <= sent {
                return 0;
            }
            end = start - sent;
        }
        end
    }

    fn half_a_secret(&self, redactor: &Redactor) -> Option<Half> {
        (self.skip != Skip::PrivateKey)
            .then(|| half_a_secret(redactor, &self.context, &self.held))
            .flatten()
    }

    fn forced(&self, redactor: &Redactor) -> usize {
        let joined = format!("{}{}", self.context, self.held);
        let clean_end = redactor
            .text(&joined)
            .map_or(usize::MAX, |clean| changed(&joined, &clean).1);
        let kept = if clean_end >= OVERLAP {
            OVERLAP
        } else {
            clean_end
        };
        floor(&self.held, self.held.len() - kept)
    }

    fn decide(&mut self, redactor: &Redactor, len: usize) -> Verdict {
        let text: String = self.held.drain(..len).collect();
        let mut sent = self.context.len();
        let mut joined = std::mem::take(&mut self.context);
        joined.push_str(&text);
        let mut cut = 0..0;
        let mut replacement = String::new();
        let mut clean = redactor.text(&joined);
        // What was sent stays sent, even if its start was cut off since then
        // and the rest looks like a secret now.
        if clean.is_some()
            && let Some(context) = redactor.text(&joined[..sent])
        {
            joined.replace_range(..sent, &context);
            sent = context.len();
            clean = redactor.text(&joined);
        }
        if let Some(clean) = clean {
            let (prefix, suffix) = changed(&joined, &clean);
            if suffix < text.len() {
                cut = prefix.saturating_sub(sent)..text.len() - suffix;
                replacement = clean[prefix..clean.len() - suffix].to_owned();
                if suffix == 0 {
                    self.skip = if ends_inside_key(&joined) {
                        let begin = joined.rfind(KEY_BEGIN).unwrap_or(0);
                        self.key_tail = tail(&joined[begin..], KEY_END_LINE).to_owned();
                        Skip::PrivateKey
                    } else {
                        self.value = Value::at(&joined, prefix);
                        self.or_number = false;
                        Skip::Token
                    };
                }
                joined = clean;
            }
        }
        // Keep the tail of `joined` in place instead of copying it out.
        let start = floor(&joined, joined.len().saturating_sub(CONTEXT));
        joined.drain(..start);
        self.context = joined;
        if self.skip != Skip::PrivateKey {
            self.forget_finished_key();
        }
        Verdict {
            text,
            cut,
            replacement,
        }
    }

    /// Without this, the first line of a redacted key would make the text that
    /// comes later look like more of that key.
    fn forget_finished_key(&mut self) {
        if let Some(begin) = self.context.rfind(KEY_BEGIN)
            && let Some(marker) = self.context[begin..].find(MARKER)
        {
            self.context.drain(..begin + marker);
        }
    }

    fn continuation(&mut self) -> usize {
        let held = self.held.as_str();
        match self.skip {
            Skip::Nothing => 0,
            Skip::Token => {
                let len = held.bytes().take_while(|b| is_token_byte(*b)).count();
                self.value.begun |= held[..len].bytes().any(|b| b.is_ascii_alphanumeric());
                self.or_number &= held[..len].chars().all(is_number_char);
                if let Some(next) = held.as_bytes().get(len) {
                    if self.or_number && held[len..].starts_with(is_number_char) {
                        self.skip = Skip::Number;
                        return self.continuation().max(len);
                    }
                    self.skip = Skip::Nothing;
                    // The value is over, so its name says nothing about the
                    // text from here on.
                    if self.value.is_over(*next) {
                        self.context.clear();
                    }
                }
                len
            }
            Skip::Number => {
                let run = held
                    .find(|c| !(is_number_char(c) || self.abroad && c == '/'))
                    .unwrap_or(held.len());
                if run < held.len() {
                    self.skip = Skip::Nothing;
                }
                held[..run]
                    .trim_end_matches(|c: char| !c.is_ascii_digit())
                    .len()
            }
            Skip::Literal => {
                let rests = std::mem::take(&mut self.literal_rests);
                let common = |rest: &String| common_start(rest, held);
                let len = rests.iter().map(common).max().unwrap_or(0);
                let done = rests.iter().any(|rest| common(rest) == rest.len());
                self.or_number &= !done && held[..len].chars().all(is_number_char);
                if len == held.len() {
                    self.literal_rests = rests
                        .iter()
                        .filter(|rest| common(rest) == len && rest.len() > len)
                        .map(|rest| rest[len..].to_owned())
                        .collect();
                }
                if self.literal_rests.is_empty() {
                    self.skip = Skip::Nothing;
                    if self.or_number {
                        self.skip = Skip::Number;
                        return self.continuation().max(len);
                    }
                }
                len
            }
            Skip::PrivateKey => {
                let sent = self.key_tail.len();
                let key = std::mem::take(&mut self.key_tail) + held;
                if let Some(end) = key_end(&key) {
                    self.skip = Skip::Nothing;
                    self.forget_finished_key();
                    return end.saturating_sub(sent);
                }
                self.key_tail = tail(&key, KEY_END_LINE).to_owned();
                held.len()
            }
        }
    }
}

impl<'a> Event<'a> {
    fn parse(json: &'a str) -> Option<Self> {
        let mut event = Self::default();
        for (_, choices) in fields(json)?.into_iter().filter(|(k, _)| k == "choices") {
            let choices: Vec<&'a RawValue> = serde_json::from_str(choices).ok()?;
            for (position, choice) in choices.into_iter().enumerate() {
                let choice = fields(choice.get())?;
                let index = index(&choice).unwrap_or(position as u64);
                for (key, value) in choice {
                    match &*key {
                        "finish_reason" if value != "null" => event.finished.push(index),
                        "logprobs" if value != "null" => {
                            let start = offset(json.as_bytes(), value.as_bytes());
                            event.logprobs.push((index, start..start + value.len()));
                        }
                        "delta" | "message" | "text" => {
                            event.collect(json, value, index, key.into_owned());
                        }
                        _ => (),
                    }
                }
            }
        }
        event.texts.sort_unstable_by_key(|t| t.span.start);
        Some(event)
    }

    fn collect(&mut self, json: &str, value: &'a str, choice: u64, path: String) {
        match value.as_bytes().first() {
            Some(b'"') => {
                let text = json::decode(value);
                if !text.is_empty() {
                    let start = offset(json.as_bytes(), value.as_bytes());
                    self.texts.push(Text {
                        channel: (choice, path),
                        span: start..start + value.len(),
                        value: text,
                    });
                }
            }
            Some(b'{') => {
                for (key, value) in fields(value).unwrap_or_default() {
                    if !(value.starts_with('"') && WHOLE_FIELDS.contains(&&*key)) {
                        self.collect(json, value, choice, format!("{path}.{key}"));
                    }
                }
            }
            Some(b'[') => {
                let items: Vec<&'a RawValue> = serde_json::from_str(value).unwrap_or_default();
                for (position, item) in items.into_iter().enumerate() {
                    let index = fields(item.get())
                        .and_then(|f| index(&f))
                        .unwrap_or(position as u64);
                    self.collect(json, item.get(), choice, format!("{path}[{index}]"));
                }
            }
            _ => (),
        }
    }
}

fn is_half_an_event(line: &[u8]) -> bool {
    line.strip_prefix(b"data:").is_some_and(|payload| {
        payload.trim_ascii_start().starts_with(b"{")
            && std::str::from_utf8(payload)
                .ok()
                .and_then(json::valid)
                .is_none()
    })
}

type Fields<'a> = Vec<(Cow<'a, str>, &'a str)>;

fn fields(json: &str) -> Option<Fields<'_>> {
    #[derive(Deserialize)]
    struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

    struct Members;
    impl<'de> Visitor<'de> for Members {
        type Value = Fields<'de>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut members = Vec::new();
            while let Some((Key(key), value)) = map.next_entry::<Key<'de>, &'de RawValue>()? {
                members.push((key, value.get()));
            }
            Ok(members)
        }
    }
    serde_json::Deserializer::from_str(json)
        .deserialize_map(Members)
        .ok()
}

fn index(fields: &Fields<'_>) -> Option<u64> {
    let (_, value) = fields.iter().find(|(key, _)| key == "index")?;
    value.parse().ok()
}

fn offset(outer: &[u8], inner: &[u8]) -> usize {
    inner.as_ptr() as usize - outer.as_ptr() as usize
}

fn shift(at: &Range<usize>, by: usize) -> Range<usize> {
    at.start + by..at.end + by
}

/// The byte of `head` and `tail` joined at `at`.
fn joined_byte(head: &[u8], tail: &[u8], at: usize) -> u8 {
    match head.get(at) {
        Some(byte) => *byte,
        None => tail[at - head.len()],
    }
}

/// [`may_start_token`] over `head` and `tail` joined, without copying them.
fn may_start_token_two(head: &str, tail: &str, prefixes: &[&str]) -> bool {
    if head.is_empty() {
        return may_start_token(tail, prefixes);
    }
    if tail.is_empty() {
        return may_start_token(head, prefixes);
    }
    let (head, tail) = (head.as_bytes(), tail.as_bytes());
    let total = head.len() + tail.len();
    (0..total)
        .filter(|at| {
            *at == 0
                || matches!(
                    (*at, joined_byte(head, tail, at - 1)),
                    (2.., b'n' | b'r' | b't')
                        if *at >= 2 && joined_byte(head, tail, at - 2) == b'\\'
                )
                || !joined_byte(head, tail, at - 1).is_ascii_alphanumeric()
        })
        .any(|at| {
            let rest = total - at;
            prefixes.iter().any(|prefix| {
                let prefix = prefix.as_bytes();
                let len = rest.min(prefix.len());
                (0..len).all(|i| joined_byte(head, tail, at + i) == prefix[i])
            })
        })
}

/// [`literal_across`] over `head` and `tail` joined, without copying them.
fn literal_across_two(head: &str, tail: &str, literal: &str, end: usize) -> Option<usize> {
    let (head_bytes, tail_bytes) = (head.as_bytes(), tail.as_bytes());
    let boundary = |at: usize| {
        if at <= head.len() {
            head.is_char_boundary(at)
        } else {
            tail.is_char_boundary(at - head.len())
        }
    };
    let literal = literal.as_bytes();
    (end.saturating_sub(literal.len().saturating_sub(1))..end).find(|at| {
        let rest = head_bytes.len() + tail_bytes.len() - at;
        let len = rest.min(literal.len());
        boundary(*at)
            && (0..len).all(|i| {
                joined_byte(head_bytes, tail_bytes, at + i).eq_ignore_ascii_case(&literal[i])
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderMap, HeaderValue};
    use serde_json::{Value, json};

    const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn redactor() -> Redactor {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-api-key",
            HeaderValue::from_static("opaque-client-credential"),
        );
        Redactor::new(
            Policy::Secrets,
            [(
                "APP_PASSWORD".to_owned(),
                "correct horse battery".to_owned(),
            )],
        )
        .unwrap()
        .for_client(&headers)
    }

    fn event(delta: Value) -> Bytes {
        let choice = json!({"index": 0, "delta": delta, "finish_reason": null});
        format!("data: {}\n\n", json!({"id": "c1", "choices": [choice]})).into()
    }

    fn relay(redactor: Redactor, events: impl IntoIterator<Item = Bytes>) -> String {
        let mut stream = Stream::new(redactor);
        let mut out = Vec::new();
        for event in events {
            out.extend_from_slice(&stream.push(&event));
        }
        out.extend_from_slice(&stream.finish());
        String::from_utf8(out).unwrap()
    }

    fn payloads(text: &str) -> Vec<Value> {
        text.lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter(|line| *line != "[DONE]")
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn joined(text: &str, pointer: &str) -> String {
        payloads(text)
            .iter()
            .filter_map(|v| v.pointer(pointer)?.as_str())
            .collect()
    }

    fn pieces(text: &str, size: usize) -> Vec<String> {
        let chars: Vec<char> = text.chars().collect();
        chars.chunks(size).map(|c| c.iter().collect()).collect()
    }

    fn say(redactor: Redactor, text: &str, size: usize) -> String {
        let events = pieces(text, size)
            .into_iter()
            .map(|p| event(json!({"content": p})));
        joined(&relay(redactor, events), "/choices/0/delta/content")
    }

    #[test]
    fn a_secret_split_across_events_is_redacted_at_every_piece_size() {
        let text = format!(
            "use {GHP} or opaque-client-credential, or correct horse battery; password = hunter2secret ok"
        );
        for size in 1..60 {
            let out = say(redactor(), &text, size);
            for secret in ["AAAAAAAA", "opaque", "correct", "horse", "hunter2"] {
                assert!(!out.contains(secret), "size {size}: {secret} in {out}");
            }
            assert_eq!(out.matches(MARKER).count(), 4, "size {size}: {out}");
            assert!(out.starts_with("use ") && out.ends_with(" ok"), "{out}");
        }
    }

    #[test]
    fn a_private_key_split_across_events_is_dropped_and_the_answer_goes_on() {
        let line = "MIICWgIBAAKBgHvacpChvJ0Z/3rmMvH8+qxXOsPGXfi7WEz3LyhJq7G50fMyEi58\n";
        let text = format!(
            "Key:\n-----BEGIN RSA PRIVATE KEY-----\n{}-----END RSA PRIVATE KEY-----\nThat was the key.",
            line.repeat(200)
        );
        for size in [1, 3, 7, 40, 65, 1000, 20_000] {
            let out = say(redactor(), &text, size);
            assert!(!out.contains("fi7WEz3"), "size {size}: {out}");
            assert_eq!(out.matches(MARKER).count(), 1, "size {size}: {out}");
            assert!(out.ends_with("\nThat was the key."), "size {size}: {out}");
        }
    }

    #[test]
    fn every_text_field_and_choice_is_followed_on_its_own() {
        let halves = GHP.split_at(20);
        let cases = [
            (
                "/choices/0/delta/reasoning_content",
                json!({"reasoning_content": halves.0}),
                json!({"reasoning_content": halves.1}),
            ),
            (
                "/choices/0/delta/tool_calls/0/function/arguments",
                json!({"tool_calls": [{"index": 3, "id": "call_1", "function": {"name": "run", "arguments": halves.0}}]}),
                json!({"tool_calls": [{"index": 3, "function": {"arguments": halves.1}}]}),
            ),
            (
                "/choices/0/delta/reasoning_details/0/text",
                json!({"reasoning_details": [{"type": "reasoning.text", "text": halves.0}]}),
                json!({"reasoning_details": [{"type": "reasoning.text", "text": halves.1}]}),
            ),
        ];
        for (pointer, first, second) in cases {
            let text = relay(redactor(), [event(first), event(second)]);
            assert_eq!(joined(&text, pointer), MARKER, "{text}");
        }
        let choice = |index: u64, text: &str| {
            let body = json!({"choices": [{"index": index, "delta": {"content": text}}]});
            Bytes::from(format!("data: {body}\n\n"))
        };
        let text = relay(
            redactor(),
            [
                choice(0, halves.0),
                choice(1, "unrelated words "),
                choice(0, halves.1),
            ],
        );
        assert_eq!(
            joined(&text, "/choices/0/delta/content"),
            format!("{MARKER}unrelated words ")
        );
    }

    #[test]
    fn a_secret_survives_no_interleaving_of_fields() {
        for split in [8, 20, 35] {
            let (first, second) = GHP.split_at(split);
            let text = relay(
                redactor(),
                [
                    event(json!({"content": first})),
                    event(json!({"reasoning_content": "some words here "})),
                    event(json!({"content": second})),
                ],
            );
            assert_eq!(
                joined(&text, "/choices/0/delta/content"),
                MARKER,
                "split {split}: {text}"
            );
            assert_eq!(
                joined(&text, "/choices/0/delta/reasoning_content"),
                "some words here ",
                "split {split}: {text}"
            );
            let call = |index: u64, arguments: Value| json!({"index": index, "id": format!("call_{index}"), "function": {"name": "run", "arguments": arguments}});
            let text = relay(
                redactor(),
                [
                    event(json!({"tool_calls": [call(0, json!(first))]})),
                    event(
                        json!({"tool_calls": [call(0, json!("")), call(1, json!("plain words "))]}),
                    ),
                    event(
                        json!({"tool_calls": [call(0, json!(second)), call(1, json!("more words"))]}),
                    ),
                ],
            );
            assert_eq!(
                joined(&text, "/choices/0/delta/tool_calls/0/function/arguments"),
                MARKER,
                "split {split}: {text}"
            );
            assert_eq!(
                joined(&text, "/choices/0/delta/tool_calls/1/function/arguments"),
                "plain words more words",
                "split {split}: {text}"
            );
        }
    }

    #[test]
    fn a_secret_that_is_interrupted_for_long_is_redacted_and_its_end_is_found() {
        let key = "-----BEGIN PRIVATE KEY-----\nabc";
        for (first, rest, expected) in [
            ("waan e\u{301} ", "x y", "waan e\u{301} x y"),
            (
                "password=Zq81kk",
                "q02 and more",
                "password=**redacted** and more",
            ),
            (
                "apiKey: 'Zq81kk",
                "q02' and more",
                "apiKey: '**redacted**' and more",
            ),
            ("Bearer aB3dE5", "fG7hJ9 and", "Bearer **redacted** and"),
            ("see extraordi", "narily long", "see extraordinarily long"),
            (key, "d\n-----END PRIVATE KEY----- and", " and"),
        ] {
            let event = |field: &str, text: &str| -> Bytes {
                let event = serde_json::json!({"choices": [{"index": 0, "delta": {field: text}}]});
                format!("data: {event}\n\n").into()
            };
            let mut stream = Stream::new(Redactor::new(Policy::Secrets, []).unwrap());
            let mut out = stream.push(&event("content", "e\u{301} ")).to_vec();
            out.extend_from_slice(&stream.push(&event("content", first)));
            for _ in 0..200 {
                out.extend_from_slice(&stream.push(&event("reasoning", "some other words ")));
            }
            out.extend_from_slice(&stream.push(&event("content", rest)));
            out.extend_from_slice(&stream.finish());
            let said: String = String::from_utf8(out)
                .unwrap()
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .filter_map(|json| {
                    let event: serde_json::Value = serde_json::from_str(json).unwrap();
                    Some(event["choices"][0]["delta"]["content"].as_str()?.to_owned())
                })
                .collect();
            assert!(said.ends_with(expected), "{said:?} for {expected:?}");
            assert!(!said.contains("Zq81") && !said.contains("abc"), "{said:?}");
        }
    }

    #[test]
    fn a_number_that_is_cut_in_the_context_does_not_repeat_the_text() {
        let mut stream = Stream::new(Redactor::new(Policy::SecretsAndPii, []).unwrap());
        let said = format!("1234345678/O47Fn {} 6Lg5t32woP", "and so on ".repeat(24));
        let mut out = String::new();
        for end in 0..30 {
            let text = if end == 0 {
                said.clone()
            } else {
                "word ".to_owned()
            };
            let event = serde_json::json!({"choices": [{"index": 0, "delta": {"content": text}}]});
            let sent = stream.push(&format!("data: {event}\n\n").into());
            out.push_str(&String::from_utf8_lossy(&sent));
        }
        out.push_str(&String::from_utf8_lossy(&stream.finish()));
        assert_eq!(out.matches("/O47Fn").count(), 1, "{out}");
    }

    /// A number the engine redacts, or any other, reads the same streamed as
    /// it does in one piece. The truncation that tells a card number from a
    /// date is the one thing the two paths could disagree about.
    #[test]
    fn numbers_read_the_same_streamed_as_in_one_piece() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        let mut reads = Vec::new();
        for digits in [4usize, 7, 8, 9, 10, 11, 12, 13, 15, 16, 17, 19, 20] {
            for separator in ["", " ", "-"] {
                let number: Vec<String> = (0..digits)
                    .map(|at| char::from(b'1' + (at % 9) as u8).to_string())
                    .collect();
                let number = number.join(separator);
                for around in ["", "call ", "id ", "N ", "call me on "] {
                    for after in ["", " now"] {
                        reads.push(format!("{around}{number}{after}"));
                    }
                }
            }
        }
        for text in &reads {
            let whole = r.text(text).unwrap_or_else(|| text.clone());
            for size in [1, 2, 3, 5, 8, 100] {
                assert_eq!(say(r.clone(), text, size), whole, "size {size}: {text}");
            }
        }
    }

    #[test]
    fn sibling_pressure_never_releases_a_partial_phone_or_card() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        let joined_bytes = |bytes: &Bytes| {
            joined(
                std::str::from_utf8(bytes).unwrap(),
                "/choices/0/delta/content",
            )
        };
        for (first, rest, secret) in [
            ("id555-123", "-4567", "5551234567"),
            ("id(555) 123", "-4567", "5551234567"),
            ("id4111-1111-1111", "-1111", "4111111111111111"),
        ] {
            let mut stream = Stream::new(r.clone());
            let mut output = joined_bytes(&stream.push(&event(json!({"content": first}))));
            for _ in 0..400 {
                output.push_str(&joined_bytes(
                    &stream.push(&event(json!({"reasoning_content": "word "}))),
                ));
            }
            output.push_str(&joined_bytes(
                &stream.push(&event(json!({"content": rest}))),
            ));
            output.push_str(&joined_bytes(&stream.finish()));
            assert!(
                !output.contains(secret),
                "{first}{rest} leaked in {output:?}"
            );
        }
    }

    #[test]
    fn sibling_pressure_never_releases_a_half_address_or_a_key_that_starts_with_digits() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        for (first, rest, leaks, expected) in [
            (
                "a 10.41.72",
                ".93 b",
                &["10.41", "93"][..],
                "a **redacted** b",
            ),
            ("a 10.41.", "72.93 b", &["10.41", "72"], "a **redacted**. b"),
            (
                "AccountKey=4232",
                "h3bYWqhhmiTRcsynXZ0Ar1TUdfxzoUYOyxJashp b",
                &["4232", "h3bY"],
                "AccountKey=**redacted** b",
            ),
            (
                "doc (4111 1111",
                " 1111 1111 b",
                &["1111"],
                "doc (**redacted** b",
            ),
            (
                "a ya29",
                ".r3B4kWv8pyOS1mwSJgBQH51ABi3sOGR2OfYh5FIx b",
                &["29", "r3B4"],
                "a **redacted** b",
            ),
            (
                "x https://discord.com/api/webhooks/123",
                "456789012345678/83g46HFxItchnwBKrixe5Jp3aDJlaYcYnTVxN1TIMsB1lWYsjneJ b",
                &["83g4", "g46H"],
                "x https://discord.com/api/webhooks/**redacted**/**redacted** b",
            ),
            (
                "a +44",
                "/20 7946 0958 b",
                &["44", "20", "7946", "0958"],
                "a +**redacted** b",
            ),
            (
                "a +44 20 7946",
                " 0958 b",
                &["44", "20", "7946", "0958"],
                "a +**redacted** b",
            ),
            (
                "a +49 30 1234 56",
                " 78 90 b",
                &["49", "1234", "78"],
                "a +**redacted** b",
            ),
            ("a ya29", "9 555 1234 b", &["29", "555"], "a **redacted** b"),
            (
                "a ya29",
                ".r3B4 555 b",
                &["29", "r3B4"],
                "a **redacted** 555 b",
            ),
            (
                concat!("AC", "a7f37f6c99df41bdb0abdc47bcc8e006 "),
                "b",
                &["ACa7", "006"],
                "**redacted** b",
            ),
        ] {
            let mut stream = Stream::new(r.clone());
            let mut out = stream.push(&event(json!({"content": first}))).to_vec();
            for _ in 0..400 {
                out.extend_from_slice(&stream.push(&event(json!({"reasoning_content": "word "}))));
            }
            out.extend_from_slice(&stream.push(&event(json!({"content": rest}))));
            out.extend_from_slice(&stream.finish());
            let said = joined(
                std::str::from_utf8(&out).unwrap(),
                "/choices/0/delta/content",
            );
            assert_eq!(said, expected);
            assert!(leaks.iter().all(|leak| !said.contains(leak)), "{said:?}");
        }
    }

    #[test]
    fn sibling_pressure_tells_a_literal_from_a_number_once_more_is_said() {
        let r = Redactor::new(
            Policy::SecretsAndPii,
            [(
                "CLIENT_TOKEN".to_owned(),
                "V414ClVgAzEfoU8VUrBZgk0o".to_owned(),
            )],
        )
        .unwrap();
        for (first, rest, leak) in [
            ("a V414", "ClVgAzEfoU8VUrBZgk0o b", "ClVg"),
            ("a V414", "-555-1234 b", "555"),
            ("a V41", "4-555-1234 b", "555"),
        ] {
            let mut stream = Stream::new(r.clone());
            let mut out = stream.push(&event(json!({"content": first}))).to_vec();
            for _ in 0..400 {
                out.extend_from_slice(&stream.push(&event(json!({"reasoning_content": "word "}))));
            }
            out.extend_from_slice(&stream.push(&event(json!({"content": rest}))));
            out.extend_from_slice(&stream.finish());
            let said = joined(
                std::str::from_utf8(&out).unwrap(),
                "/choices/0/delta/content",
            );
            assert!(!said.contains(leak) && !said.contains("41"), "{said:?}");
            assert!(said.starts_with("a ") && said.ends_with(" b"), "{said:?}");
        }
    }

    #[test]
    fn numbers_with_an_extension_or_a_letter_behind_read_the_same_streamed() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        for number in [
            "555-123-4567",
            "555 123 4567",
            "(555) 123 4567",
            "+44 20 7946 0958",
        ] {
            for behind in [
                "x",
                "x89",
                "a9",
                " x89",
                " ext 89",
                " ext. 89",
                " Ext: 89",
                "; extn 89",
                ", extension 89",
                " # 89",
                "#89",
                " extra 89",
                " x",
                " ext",
                ",",
                " and 89",
            ] {
                let text = format!("call {number}{behind} now");
                let whole = r.text(&text).unwrap();
                for size in 1..=text.chars().count() {
                    assert_eq!(say(r.clone(), &text, size), whole, "size {size}: {text:?}");
                }
            }
        }
    }

    #[test]
    fn numbers_split_by_any_space_or_dash_read_the_same_streamed() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        for gap in [
            "\n", "\t", "\r\n", "-\n", "\u{a0}", "\u{2007}", "\u{202f}", "\u{2010}", "\u{2013}",
            "\u{2212}",
        ] {
            for groups in [
                &["555", "123", "4567"][..],
                &["(555)", "123-4567"],
                &["+44", "20", "7946", "0958"],
                &["+44/20", "7946", "0958"],
                &["4111", "1111", "1111", "1111"],
            ] {
                let text = format!("call {} now", groups.join(gap));
                let whole = r.text(&text).unwrap();
                for size in 1..=text.chars().count() {
                    assert_eq!(say(r.clone(), &text, size), whole, "size {size}: {text:?}");
                }
            }
        }
    }

    #[test]
    fn separated_numbers_and_cards_are_redacted_at_every_piece_size() {
        let r = Redactor::new(Policy::SecretsAndPii, []).unwrap();
        for text in [
            "Card 4111 1111 1111 1111",
            "Card 4111-1111-1111-1111",
            "4111 1111 1111 1111",
            "call 555-123-4567 now",
            "call 555 123 4567 now",
            "ring +44 20 7946 0958 today",
            "4111111111111111",
            "378282246310005",
            "4111-1111-1111-1111",
        ] {
            for size in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100] {
                let out = say(r.clone(), text, size);
                for leak in ["4111", "555", "7946", "0958", "123-4567", "378282"] {
                    assert!(!out.contains(leak), "size {size} {text}: {leak} in {out}");
                }
            }
        }
    }

    #[test]
    fn clean_events_keep_their_bytes_and_short_words_are_not_delayed() {
        let first = Bytes::from_static(
            b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}],\"x\":1.50}\r\n\r\n",
        );
        let long = event(json!({"content": " extraordinarily"}));
        let after = event(json!({"content": " long"}));
        let mut stream = Stream::new(redactor());
        assert_eq!(stream.push(&first), first);
        assert_eq!(stream.push(&long), Bytes::new());
        assert_eq!(stream.push(&after), [long, after.clone()].concat());
        assert_eq!(stream.push(&after.slice(..30)), Bytes::new());
        assert_eq!(stream.push(&after.slice(30..)), after);
    }

    #[test]
    fn no_first_letters_of_a_key_are_sent_at_any_piece_size() {
        let body = "aB3dE5fG7hJ9kL2mN4pQ6rS8tU1vW3xY5zA7bC9dE2fG4hJ6";
        let keys = [
            GHP.to_owned(),
            format!("sk-proj-{body}"),
            format!("gsk_{body}"),
            format!("glpat-{body}"),
            format!("shpat_{}", "0f1e2d3c".repeat(4)),
            format!("dapi{}", "0f1e2d3c".repeat(4)),
            "AKIAIOSFODNN7EXAMPLE".to_owned(),
        ];
        let texts = keys
            .iter()
            .flat_map(|key| ["see ", "(", "a-", "x\\n"].map(|before| format!("{before}{key} ok")));
        let schemes =
            ["Bearer", "basic", "BEARER "].map(|scheme| format!("send {scheme} {body} ok"));
        for text in texts.chain(schemes) {
            let whole = redactor().text(&text).unwrap_or_else(|| text.clone());
            for size in 1..12 {
                assert_eq!(say(redactor(), &text, size), whole, "size {size}");
            }
        }
    }

    #[test]
    fn a_word_like_the_start_of_a_key_waits_for_one_event_only() {
        let words = [
            "do", "go", "glad", "AT", "figure", "sbt", "shape", "so", "sky", "key",
        ];
        for word in words {
            let mut stream = Stream::new(redactor());
            stream.push(&event(json!({"content": format!(" {word}")})));
            let next = event(json!({"content": " it"}));
            assert!(stream.push(&next).ends_with(&next), "{word}");
        }
        for word in ["glad", "ATM", "figure", "shape", "done", "sbt", "sky"] {
            let only = event(json!({"content": format!(" {word}")}));
            assert_eq!(Stream::new(redactor()).push(&only), only, "{word}");
        }
    }

    #[test]
    fn held_text_is_sent_when_its_field_the_choice_or_the_stream_ends() {
        let held = event(json!({"content": "extraordinarily"}));
        let choice = json!({"index": 0, "delta": {}, "finish_reason": "stop"});
        let ends = [
            Bytes::from(format!("data: {}\n\n", json!({"choices": [choice]}))),
            Bytes::from_static(b"data: [DONE]\n\n"),
        ];
        for end in ends {
            let mut stream = Stream::new(redactor());
            assert_eq!(stream.push(&held), Bytes::new());
            assert_eq!(stream.push(&end), [held.clone(), end].concat());
        }
        let mut stream = Stream::new(redactor());
        stream.push(&held);
        assert_eq!(stream.finish(), held);
    }

    #[test]
    fn held_text_is_delayed_by_no_more_than_the_sibling_wait() {
        let held = event(json!({"content": "extraordinarily"}));
        let tool = event(json!({"tool_calls": [{"index": 0, "function": {"arguments": "x y "}}]}));
        let mut stream = Stream::new(redactor());
        assert_eq!(stream.push(&held), Bytes::new());
        let mut pushed = held.len();
        let mut received = Vec::new();
        for at in 0..40 {
            let out = stream.push(&tool);
            pushed += tool.len();
            received.extend_from_slice(&out);
            assert!(
                pushed - received.len() <= SIBLING_WAIT + 2 * tool.len(),
                "push {at}: {pushed} pushed, {} received",
                received.len()
            );
            if pushed <= SIBLING_WAIT + tool.len() {
                assert!(
                    received.is_empty(),
                    "push {at}: flushed early at {pushed} bytes: {received:?}"
                );
            }
            if at == 0 {
                assert!(received.is_empty(), "first tool event leaked");
            }
        }
        received.extend_from_slice(&stream.finish());
        let mut expected = held.to_vec();
        for _ in 0..40 {
            expected.extend_from_slice(&tool);
        }
        assert_eq!(received, expected);
    }

    fn at(choice: usize, delta: &Value) -> Bytes {
        let body = json!({"choices": [{"index": choice, "delta": delta}]});
        format!("data: {body}\n\n").into()
    }

    fn pressures() -> [(&'static str, Vec<Bytes>); 4] {
        let sibling = event(json!({"reasoning_content": "words "}));
        let other = at(1, &json!({"content": "words ".repeat(2000)}));
        let line = Bytes::from(format!(": {}\n", "word ".repeat(MAX_LINE / 5 + 1)));
        let many =
            (1..=MAX_CHANNELS).map(|choice| at(choice, &json!({"content": "extraordinarily"})));
        [
            ("sibling", vec![sibling; 60]),
            ("queue", vec![other; MAX_QUEUED / 12_000 + 2]),
            (
                "line",
                vec![line.slice(..line.len() - 1), line.slice(line.len() - 1..)],
            ),
            ("channels", many.collect()),
        ]
    }

    fn pressed(first: &str, pressure: Vec<Bytes>, second: &str) -> String {
        let say = |text: &str| event(json!({"content": text}));
        let events = [say(first)]
            .into_iter()
            .chain(pressure)
            .chain([say(second)]);
        let text = relay(redactor(), events);
        text.lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|v| v["choices"][0]["index"] == 0)
            .filter_map(|v| {
                v["choices"][0]["delta"]["content"]
                    .as_str()
                    .map(str::to_owned)
            })
            .collect()
    }

    #[test]
    fn half_a_key_is_redacted_when_it_cannot_be_held_any_longer() {
        let halves = [
            ("ghp_AAAAAAAA", "AAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
            ("sk-aB3dE5fG7hJ9", "kL2mN4pQ6rS8tU1vW3xY5zA7"),
            ("opaque-client-", "credential"),
        ];
        for (head, tail) in halves {
            for before in ["", "KEY=", "x \"", "is\\n"] {
                for (name, pressure) in pressures() {
                    let out = pressed(&format!("{before}{head}"), pressure, &format!("{tail} ok"));
                    assert_eq!(out, format!("{before}{MARKER} ok"), "{name}");
                }
            }
        }
    }

    #[test]
    fn words_like_the_start_of_a_key_survive_when_they_cannot_be_held() {
        for word in [
            "extraordinarily",
            "key-value-store",
            "sk-learn-pipeline",
            "hf_hub_download",
            "npm_config_registry",
            "ASIAN",
            "xoxoxoxo",
            "https://key-value.example/",
            "ghp_",
        ] {
            for (name, pressure) in pressures() {
                assert_eq!(
                    pressed(word, pressure, " ok"),
                    format!("{word} ok"),
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn half_a_key_at_the_end_of_the_answer_is_kept() {
        assert_eq!(
            say(redactor(), "it starts with ghp_AAAAAAAA", 5),
            "it starts with ghp_AAAAAAAA"
        );
    }

    #[test]
    fn tiny_lines_do_not_pile_up_behind_held_text() {
        let held = event(json!({"content": "extraordinarily"}));
        for chunk in [1, 50_000] {
            let mut stream = Stream::new(redactor());
            let mut out = stream.push(&held).to_vec();
            for _ in 0..50_000 / chunk {
                out.extend_from_slice(&stream.push(&"\n".repeat(chunk).into()));
                assert!(stream.queue.len() <= MAX_QUEUED / LINE_COST + 1);
            }
            out.extend_from_slice(&stream.finish());
            assert!(out == [&held[..], &[b'\n'; 50_000]].concat(), "{chunk}");
        }
    }

    #[test]
    fn comments_overtake_many_held_lines_in_order_and_once() {
        let mut stream = Stream::new(redactor());
        let held = event(json!({"content": "extraordinarily"}));
        let other = at(1, &json!({"content": "ab "}));
        assert_eq!(stream.push(&held), Bytes::new());
        for at in 0..100 {
            assert_eq!(stream.push(&other), Bytes::new());
            let ping = Bytes::from(format!(": ping {at}\n: {GHP}\n"));
            let out = stream.push(&ping);
            assert_eq!(out, format!(": ping {at}\n: {MARKER}\n"));
        }
        assert_eq!(stream.finish(), [held, other.repeat(100).into()].concat());
    }

    #[test]
    fn finished_choices_make_room_without_a_flush() {
        let mut stream = Stream::new(redactor());
        let held = event(json!({"content": "extraordinarily"}));
        stream.push(&held);
        for index in 1..=2 * MAX_CHANNELS {
            let choice =
                json!({"index": index, "delta": {"content": "ab"}, "finish_reason": "stop"});
            let done = format!("data: {}\n\n", json!({"choices": [choice]}));
            assert_eq!(stream.push(&done.into()), Bytes::new(), "{index}");
        }
        assert!(stream.channels.len() <= MAX_CHANNELS);
    }

    #[test]
    fn settled_tool_calls_make_room_without_a_flush() {
        let mut stream = Stream::new(redactor());
        let held = event(json!({"content": "extraordinarily"}));
        stream.push(&held);
        for index in 0..2 * MAX_CHANNELS {
            let call = json!({"index": index, "function": {"arguments": "ab "}});
            let out = stream.push(&at(1, &json!({"tool_calls": [call]})));
            assert_eq!(out, Bytes::new(), "{index}");
        }
        assert!(stream.channels.len() <= MAX_CHANNELS);
    }

    #[test]
    fn a_finished_choice_can_go_on() {
        let (head, tail) = GHP.split_at(20);
        let end = json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]});
        let others = (1..=2 * MAX_CHANNELS).map(|choice| at(choice, &json!({"content": "ab "})));
        let events = [
            format!("data: {end}\n\n").into(),
            event(json!({"content": format!("a {head}")})),
        ];
        let events = events.into_iter().chain(others);
        let out = relay(
            redactor(),
            events.chain([event(json!({"content": format!("{tail} b")}))]),
        );
        assert!(!out.contains("ghp_") && !out.contains("AAAA"), "{out}");
        assert!(out.contains(MARKER) && out.contains(" b\""), "{out}");
    }

    #[test]
    fn a_private_key_ends_even_when_a_flush_cuts_its_last_line() {
        let key = "-----BEGIN RSA PRIVATE KEY-----\nMIICWgIBAAKBgHvacpChvJ0Z/3rmMvH8";
        for (head, tail) in [
            ("\n-----EN", "D RSA PRIVATE KEY-----"),
            ("\n-----END RSA PRIV", "ATE KEY-----"),
            ("\n-----END RSA PRIVATE KEY---", "--"),
        ] {
            for (name, pressure) in pressures() {
                let out = pressed(&format!("{key}{head}"), pressure, &format!("{tail}\nDone."));
                assert!(out.ends_with("\nDone."), "{name} {head}: {out}");
                assert!(!out.contains("MIIC"), "{name}: {out}");
            }
        }
    }

    #[test]
    fn identical_events_are_each_scrubbed() {
        let body = json!({
            "id": "c1",
            "system_fingerprint": GHP,
            "choices": [{"index": 0, "delta": {"content": "hello there"}, "finish_reason": null}]
        });
        let data = Bytes::from(format!("data: {body}\n\n"));
        let out = relay(redactor(), [data.clone(), data]);
        assert!(!out.contains("ghp_"), "{out}");
        assert_eq!(out.matches(MARKER).count(), 2, "{out}");
    }

    #[test]
    fn keepalives_overtake_held_text() {
        let mut stream = Stream::new(redactor());
        let held = event(json!({"content": "extraordinarily"}));
        assert_eq!(stream.push(&held), Bytes::new());
        assert_eq!(stream.push(&Bytes::from_static(b": ping\n\n")), ": ping\n");
        assert!(stream.finish().starts_with(&held));
    }

    #[test]
    fn text_without_spaces_is_released_in_parts_without_exposing_a_secret() {
        for before in (MAX_HELD - 60..MAX_HELD + 10).chain(OVERLAP - 45..OVERLAP + 5) {
            let text = format!(
                "{}\"{GHP}\"{}",
                "ab,".repeat(before / 3),
                "cd,".repeat(5000)
            );
            for size in [100, 5000] {
                let out = say(redactor(), &text, size);
                assert_eq!(out, text.replace(GHP, MARKER), "{before} {size}");
            }
        }
    }

    #[test]
    fn text_joined_to_a_redacted_secret_is_kept() {
        for before in (MAX_HELD - 60..MAX_HELD - 32).chain(OVERLAP - 45..OVERLAP + 5) {
            let text = format!(
                "{}{GHP}/docs/index.html,{}",
                "ab,".repeat(before / 3),
                "cd,".repeat(5000)
            );
            for size in [100, 5000] {
                let out = say(redactor(), &text, size);
                assert_eq!(out, text.replace(GHP, MARKER), "{before} {size}");
            }
        }
    }

    #[test]
    fn long_text_without_a_secret_is_untouched() {
        let text = "QUJD".repeat(6000);
        for size in [100, 5000] {
            let out = say(redactor(), &text, size);
            assert_eq!(out, text, "{size}");
        }
    }

    #[test]
    fn a_token_longer_than_the_hold_is_dropped_whole() {
        let token = format!("sk-ant-api03-{}", "Q".repeat(3 * MAX_HELD));
        let out = say(redactor(), &format!("a {token} b"), 1000);
        assert_eq!(out, format!("a {MARKER} b"));
    }

    #[test]
    fn a_secret_on_the_edge_of_an_overlong_line_is_redacted() {
        for before in [MAX_LINE - 30, MAX_LINE - 10, MAX_LINE + 100] {
            let text = format!("{}{GHP} é end\nnext\n", "word ".repeat(before / 5));
            for size in [1000, MAX_LINE / 2 + 7] {
                let bytes = Bytes::from(text.clone());
                let chunks = (0..bytes.len())
                    .step_by(size)
                    .map(|at| bytes.slice(at..bytes.len().min(at + size)));
                let out = relay(redactor(), chunks);
                assert!(out == text.replace(GHP, MARKER), "{before} {size}");
            }
        }
    }

    #[test]
    fn token_probabilities_do_not_repeat_a_redacted_secret() {
        let with = |text: &str| {
            let logprobs = json!({"content": [{"token": text, "logprob": -0.5}]});
            let choice = json!({"index": 0, "delta": {"content": text}, "logprobs": logprobs});
            Bytes::from(format!("data: {}\n\n", json!({"choices": [choice]})))
        };
        let (head, tail) = GHP.split_at(20);
        let text = relay(redactor(), [with("Hello "), with(head), with(tail)]);
        let events = payloads(&text);
        assert_eq!(
            events[0]["choices"][0]["logprobs"]["content"][0]["token"],
            "Hello "
        );
        assert!(events[1]["choices"][0]["logprobs"].is_null(), "{text}");
        assert!(events[2]["choices"][0]["logprobs"].is_null(), "{text}");
    }

    #[test]
    fn a_redaction_keeps_the_token_probabilities_of_other_choices() {
        let choice = |index: u64, text: &str| {
            let logprobs = json!({"content": [{"token": text, "logprob": -0.5}]});
            json!({"index": index, "delta": {"content": text}, "logprobs": logprobs})
        };
        let with = |first: &str, second: &str| {
            let choices = [choice(0, first), choice(1, second)];
            Bytes::from(format!("data: {}\n\n", json!({"choices": choices})))
        };
        let (head, tail) = GHP.split_at(20);
        let text = relay(redactor(), [with(head, "clean "), with(tail, "words ")]);
        let events = payloads(&text);
        for (event, word) in events.iter().zip(["clean ", "words "]) {
            assert!(event["choices"][0]["logprobs"].is_null(), "{text}");
            assert_eq!(
                event["choices"][1]["logprobs"]["content"][0]["token"], word,
                "{text}"
            );
        }
        assert_eq!(events.len(), 2);
        assert!(!text.contains(head), "{text}");
    }

    #[test]
    fn personal_data_split_across_events_is_redacted_on_request() {
        let text = "mail bob@example.com or pay 4111 1111 1111 1111 today";
        for size in 1..20 {
            assert_eq!(say(redactor(), text, size), text);
            let pii = Redactor::new(Policy::SecretsAndPii, []).unwrap();
            let out = say(pii, text, size);
            assert!(!out.contains("bob") && !out.contains("1111"), "{out}");
            assert!(out.ends_with(" today"), "{out}");
        }
    }

    #[test]
    fn errors_and_unparsable_lines_are_scrubbed() {
        let error = format!(
            "data: {}\n\n",
            json!({"error": {"message": format!("bad {GHP}")}})
        );
        let broken = format!("data: {{\"content\":\"{GHP}\n\nevent: {GHP}\n\n");
        for text in [error, broken] {
            let out = relay(redactor(), [Bytes::from(text)]);
            assert!(!out.contains("ghp_") && out.contains(MARKER), "{out}");
        }
    }
}
