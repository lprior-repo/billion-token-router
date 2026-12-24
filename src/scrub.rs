//! Redaction of credentials and other secrets on every surface that leaves
//! the router: forwarded request bodies, relayed seller replies, failure
//! bodies handed back to clients, stderr log lines and persisted scan
//! snapshots.
//!
//! Detection is the `scrubber` crate's built-in set — API keys for OpenAI,
//! Anthropic, GitHub, GitLab, Hugging Face, npm, PyPI, Stripe, Vault, Slack,
//! AWS, Google, Twilio, Mailgun, Heroku and Firebase; JWTs; PGP/RSA/OpenSSH
//! private keys; URL credentials; credit cards; emails; SSNs — plus the exact
//! values of environment variables whose name looks like a credential
//! (`*token`, `*key`, `*secret`, `*password`), so a key configured for the
//! router never survives into a prompt, a log line or a saved file. A
//! client-supplied bearer is additionally replaced literally in the body, in
//! case the prompt pastes the client's own key back at the seller.

use bytes::Bytes;
use memchr::memmem;
use scrubber::{EnvLoader, Scrubber};
use std::sync::OnceLock;

/// The marker the built-in patterns replace a hit with, kept in step with
/// [`Scrubber::redaction`]'s default so both paths redact alike.
const MARKER: &[u8] = b"**redacted**";

/// The process-wide scrubber, built once. `None` when the pattern set failed
/// to compile, in which case callers pass bytes through unchanged.
pub fn global() -> Option<&'static Scrubber> {
    static SCRUBBER: OnceLock<Option<Scrubber>> = OnceLock::new();
    SCRUBBER
        .get_or_init(|| {
            match Scrubber::builder()
                .with_defaults()
                .with_env(&EnvLoader::default())
                .build()
            {
                Ok(scrubber) => Some(scrubber),
                Err(e) => {
                    eprintln!(
                        "billion-token-router: scrubber unavailable, secrets pass through: {e}"
                    );
                    None
                }
            }
        })
        .as_ref()
}

/// Scrub one log line before it reaches stderr.
pub fn line(message: &str) -> String {
    match global() {
        Some(scrubber) => scrubber.scrub(message),
        None => message.to_owned(),
    }
}

/// Scrub a whole buffered request or failure body, byte for byte.
pub fn bytes(body: Bytes) -> Bytes {
    match global() {
        Some(scrubber) => Bytes::from(scrubber.scrub_bytes(&body)),
        None => body,
    }
}

/// Scrub a whole buffered request, response, or failure body, byte for byte,
/// and also literally replace `bearer` if provided.
pub fn body(body: Bytes, bearer: Option<&[u8]>) -> Bytes {
    let body = bytes(body);
    match bearer {
        Some(token) => literal(body, token),
        None => body,
    }
}

/// Replace every literal occurrence of `token` — the client's own bearer —
/// so a key pasted into a prompt or echoed by a seller does not pass in the
/// clear. Tokens shorter than four bytes are left alone: they match too often
/// to be worth the churn.
pub fn literal(body: Bytes, token: &[u8]) -> Bytes {
    if token.len() < 4 || memmem::find(&body, token).is_none() {
        return body;
    }
    let mut out = Vec::with_capacity(body.len());
    replace_literal(&body, token, &mut out);
    Bytes::from(out)
}

fn replace_literal(mut rest: &[u8], token: &[u8], out: &mut Vec<u8>) {
    while let Some(at) = memmem::find(rest, token) {
        out.extend_from_slice(&rest[..at]);
        out.extend_from_slice(MARKER);
        rest = &rest[at + token.len()..];
    }
    out.extend_from_slice(rest);
}

/// Line-buffered scrubber for relayed reply streams. SSE lines end with
/// `\n`, so a secret split across chunk boundaries is still caught before
/// the line is forwarded; an unterminated tail is flushed by
/// [`Stream::finish`] when the stream ends.
#[derive(Default)]
pub struct Stream {
    pending: Vec<u8>,
    bearer: Option<Vec<u8>>,
}

/// Safety valve: a reply that never sees a newline is scrubbed and forwarded
/// whole rather than buffered without bound.
const MAX_LINE: usize = 512 * 1024;

impl Stream {
    /// Create a stream scrubber that also literally redacts `bearer` (when at
    /// least four bytes long).
    pub fn new(bearer: Option<&[u8]>) -> Self {
        Self {
            pending: Vec::new(),
            bearer: bearer.filter(|t| t.len() >= 4).map(<[u8]>::to_vec),
        }
    }

    /// Scrub the complete lines within `chunk` plus whatever is still
    /// pending, and return them as one frame.
    pub fn push(&mut self, chunk: &[u8]) -> Bytes {
        self.pending.extend_from_slice(chunk);
        let mut out = Vec::new();
        let mut start = 0;
        while let Some(rel) = memchr::memchr(b'\n', &self.pending[start..]) {
            let end = start + rel;
            self.scrub_slice(&self.pending[start..=end], &mut out);
            start = end + 1;
        }
        if start > 0 {
            self.pending.drain(..start);
        }
        if self.pending.len() > MAX_LINE {
            let buf = std::mem::take(&mut self.pending);
            self.scrub_slice(&buf, &mut out);
        }
        Bytes::from(out)
    }

    /// Scrub the unterminated tail when the stream ends.
    pub fn finish(&mut self) -> Bytes {
        if self.pending.is_empty() {
            return Bytes::new();
        }
        let buf = std::mem::take(&mut self.pending);
        let mut out = Vec::with_capacity(buf.len());
        self.scrub_slice(&buf, &mut out);
        Bytes::from(out)
    }

    fn scrub_slice(&self, slice: &[u8], out: &mut Vec<u8>) {
        let scrubbed = scrub_bytes(slice);
        if let Some(token) = self.bearer.as_deref()
            && memmem::find(&scrubbed, token).is_some()
        {
            replace_literal(&scrubbed, token, out);
        } else {
            out.extend_from_slice(&scrubbed);
        }
    }
}

fn scrub_bytes(bytes: &[u8]) -> Vec<u8> {
    match global() {
        Some(scrubber) => scrubber.scrub_bytes(bytes),
        None => bytes.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ghp_` plus exactly 36 alphanumerics, the GitHub PAT shape.
    const GHP: &str = "ghp_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    /// `sk-ant-api03-` plus 20 characters, the Anthropic key shape.
    const ANT: &str = "sk-ant-api03-QQQQQQQQQQQQQQQQQQQQ";

    #[test]
    fn known_patterns_are_redacted_in_json_bytes() {
        let body = format!(
            r#"{{"messages":[{{"role":"user","content":"use {GHP} with {ANT}"}}],"password":"hunter2secret"}}"#
        );
        let text = String::from_utf8(scrub_bytes(body.as_bytes())).unwrap();
        assert!(!text.contains(GHP));
        assert!(!text.contains(ANT));
        assert!(!text.contains("hunter2secret"));
        assert!(text.contains("**redacted**"));
        let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["password"], "**redacted**");
    }

    #[test]
    fn environment_values_are_registered_as_known_secrets() {
        let scrubber = Scrubber::builder()
            .with_defaults()
            .env_values(
                &EnvLoader::default(),
                [(
                    "BTR_TEST_API_KEY".to_string(),
                    "env-value-987654321".to_string(),
                )],
            )
            .build()
            .unwrap();
        let body = r#"{"content":"paste env-value-987654321 here"}"#;
        let text = String::from_utf8(scrubber.scrub_bytes(body.as_bytes())).unwrap();
        assert!(!text.contains("env-value-987654321"));
        assert!(text.contains("**redacted**"));
    }

    #[test]
    fn literal_replaces_every_occurrence_of_the_client_key() {
        let key = b"sk-live-e2e-0123456789abcdef";
        let body = Bytes::from(
            format!(
                r#"{{"a":"{}","b":"x {} y"}}"#,
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(key)
            )
            .into_bytes(),
        );
        let text = String::from_utf8(literal(body.clone(), key).to_vec()).unwrap();
        assert_eq!(text.matches("**redacted**").count(), 2);
        assert!(!text.contains("sk-live-e2e-0123456789abcdef"));
        // Short tokens and absent tokens are left alone.
        assert_eq!(literal(body.clone(), b"ab"), body);
        assert_eq!(literal(body.clone(), b"zzz-no-match-here"), body);
    }

    #[test]
    fn a_secret_split_across_chunks_is_still_redacted() {
        let mut stream = Stream::new(Some(b"opaque-client-bearer-xyz"));
        let mut out = stream
            .push(b"data: {\"content\":\"key ghp_AAAAAAAAAAAAAAAAAAAAAAAA")
            .to_vec();
        out.extend_from_slice(
            &stream.push(b"AAAAAAAAAAAA and opaque-client-bearer-xyz end\"}\n\n"),
        );
        out.extend_from_slice(&stream.finish());
        let text = String::from_utf8(out).unwrap();
        assert!(!text.contains("ghp_AAAA"));
        assert!(!text.contains("opaque-client-bearer-xyz"));
        assert_eq!(text.matches("**redacted**").count(), 2);
    }

    #[test]
    fn clean_stream_bytes_pass_through_unchanged() {
        let clean: &[u8] =
            b"data: {\"choices\":[{\"delta\":{\"content\":\"hello world\"}}]}\n\ndata: [DONE]\n\n";
        let mut stream = Stream::default();
        let mut out = stream.push(&clean[..20]).to_vec();
        out.extend_from_slice(&stream.push(&clean[20..]));
        out.extend_from_slice(&stream.finish());
        assert_eq!(out, clean);
    }
}
