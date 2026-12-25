//! Coding agents send source code all day. Code that holds no secret must
//! reach the model and come back as it is.
//!
//! `SCRUB_SOURCE` names another directory, such as a Cargo registry, to look
//! for false positives in. It prints what would change instead of stopping at
//! the first file.
#![allow(clippy::print_stderr)]

use billion_token_router::scrub::{Policy, Redactor, Stream};
use bytes::Bytes;
use serde_json::json;
use std::{
    env, fs,
    path::{Path, PathBuf},
};

const KINDS: [&str; 16] = [
    "rs", "js", "ts", "py", "go", "c", "h", "cpp", "java", "sh", "toml", "yml", "yaml", "json",
    "md", "html",
];

/// Files of this repository without a made-up key in a test.
const CLEAN: [&str; 12] = [
    "Cargo.toml",
    "Makefile",
    "crates/core/Cargo.toml",
    "crates/core/src",
    "examples",
    "launchd",
    "scripts",
    "src/benchmark.rs",
    "src/markets.rs",
    "src/net.rs",
    "src/scrub/span.rs",
    "systemd",
];

const SNIPPETS: &[&str] = &[
    "let token = self.next_token()?;",
    "const password = await prompt('Password: ');",
    "password: String,",
    "api_key = os.environ[\"OPENAI_API_KEY\"]",
    "apiKey: process.env.OPENAI_API_KEY,",
    "Authorization: Bearer ${TOKEN}",
    "if (user.password !== confirmPassword) throw new Error('mismatch');",
    "SELECT id, password_hash FROM users WHERE token = $1",
    "fn secret(&self) -> Option<&str> { self.secret.as_deref() }",
    "git checkout 0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c",
    "integrity sha512-aB3dE5fG7hJ9kL2mN4pQ6rS8tU1vW3xY5zA7bC9dE2fG4hJ6kM8nP1qR3sT5uV7w==",
    "id = \"01234567-89ab-cdef-0123-456789abcdef\"",
    "postgres://localhost:5432/app",
    "self.password = input;",
    "pub log_passwd: __u32,",
    "pub fPromptForPassword: u32,",
    "if( nToken==0 ) break;",
    "colon2_token: node.colon2_token,",
    "format!(\"{{\\\"token\\\": \\\"{token}\\\"}}\")",
    "password = config.password;",
    "let api_key = load_key(path)?;",
    "token = tokenizer.next()",
    "secret = getpass.getpass()",
    "password: &'a str,",
    "password=password, token=token",
    "arn:aws:secretsmanager:region:account-number:secret:name",
    "export API_KEY=\"$(pass show api)\"",
    "api_key: ${{ secrets.API_KEY }}",
    "max_tokens: 4096, prompt_tokens: 12, token_count = 7",
];

fn files(path: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(path) else {
        return found.push(path.to_owned());
    };
    let mut entries: Vec<_> = entries.flatten().collect();
    entries.sort_by_key(std::fs::DirEntry::path);
    for entry in entries {
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => files(&entry.path(), found),
            Ok(kind) if kind.is_file() => found.push(entry.path()),
            _ => (),
        }
    }
}

fn redactor() -> Redactor {
    Redactor::new(Policy::Secrets, []).unwrap()
}

fn changed_lines(before: &str, after: &str) -> Vec<String> {
    let after: Vec<&str> = after.lines().collect();
    before
        .lines()
        .filter(|line| !after.contains(line))
        .take(3)
        .map(|line| line.chars().take(200).collect())
        .collect()
}

/// The text of a file, whole, in a request and in a stream of small pieces.
fn check(redactor: &Redactor, text: &str) -> Result<(), String> {
    if let Some(out) = redactor.text(text) {
        return Err(format!("text: {:#?}", changed_lines(text, &out)));
    }
    let request = json!({"messages": [{"role": "user", "content": text}]}).to_string();
    if redactor.bytes(request.as_bytes()).is_some() {
        return Err("request".to_owned());
    }
    let mut stream = Stream::new(redactor.clone());
    let (mut sent, mut received) = (Vec::new(), Vec::new());
    let letters: Vec<char> = text.chars().collect();
    for piece in letters.chunks(5) {
        let piece: String = piece.iter().collect();
        let body = json!({"choices": [{"index": 0, "delta": {"content": piece}}]});
        let event = Bytes::from(format!("data: {body}\n\n"));
        sent.extend_from_slice(&event);
        received.extend_from_slice(&stream.push(&event));
    }
    received.extend_from_slice(&stream.finish());
    (sent == received)
        .then_some(())
        .ok_or_else(|| "stream".to_owned())
}

#[test]
fn source_code_without_a_secret_is_left_alone() {
    let redactor = redactor();
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found = Vec::new();
    for name in CLEAN {
        files(&root.join(name), &mut found);
    }
    let mut read = 0;
    let mut changed = Vec::new();
    for file in &found {
        let Ok(text) = fs::read_to_string(file) else {
            continue;
        };
        read += 1;
        if let Err(what) = check(&redactor, &text) {
            changed.push(format!("{}: {what}", file.display()));
        }
    }
    assert!(read > 20, "only {read} files");
    assert!(changed.is_empty(), "{changed:#?}");
}

#[test]
fn code_that_only_names_a_secret_is_left_alone() {
    let redactor = redactor();
    let changed: Vec<_> = SNIPPETS
        .iter()
        .filter_map(|code| Some((code, check(&redactor, code).err()?)))
        .collect();
    assert!(changed.is_empty(), "{changed:#?}");
}

#[test]
fn another_directory_is_searched_on_request() {
    let Some(root) = env::var_os("SCRUB_SOURCE") else {
        return;
    };
    let redactor = redactor();
    let mut found = Vec::new();
    files(Path::new(&root), &mut found);
    found.retain(|file| {
        let kind = file.extension().and_then(|kind| kind.to_str());
        kind.is_some_and(|kind| KINDS.contains(&kind))
    });
    let (mut read, mut bytes, mut changed) = (0, 0, 0);
    for file in &found {
        let Ok(text) = fs::read_to_string(file) else {
            continue;
        };
        read += 1;
        bytes += text.len();
        if let Some(out) = redactor.text(&text) {
            changed += 1;
            for line in changed_lines(&text, &out) {
                eprintln!("{}: {}", file.display(), line.trim());
            }
        }
    }
    eprintln!("{changed} of {read} files changed, {bytes} bytes read");
}
