use std::{env, fs, path::PathBuf};

fn main() {
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let source_path = manifest.join("../../src/observation/policy.rs");
    println!("cargo:rerun-if-changed={}", source_path.display());
    let source = fs::read_to_string(&source_path).unwrap();
    let contracts = [
        (
            "pub(crate) fn expired(at_ms: u64, now: u64) -> bool {",
            "#[flux::sig(fn(at_ms: u64, now: u64) -> bool[now >= at_ms && now - at_ms >= 604_800_000])]\n",
        ),
        (
            "pub(crate) fn fits(used: u64, additional: u64, limit: u64) -> bool {",
            "#[flux::sig(fn(used: u64, additional: u64, limit: u64) -> bool[used <= limit && additional <= limit - used])]\n",
        ),
        (
            "pub(crate) fn supersedes(old_at: u64, old_final: bool, new_at: u64, new_final: bool) -> bool {",
            "#[flux::sig(fn(old_at: u64, old_final: bool, new_at: u64, new_final: bool) -> bool[new_at > old_at || (new_at == old_at && (!old_final || new_final))])]\n",
        ),
    ];
    for (signature, _) in &contracts {
        assert_eq!(
            source.matches(signature).count(),
            1,
            "missing or duplicate signature: {signature}"
        );
    }
    let mut generated = String::new();
    generated.push_str(&source);
    for (signature, contract) in contracts {
        generated = generated.replacen(signature, &format!("{contract}{signature}"), 1);
    }
    let output = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("policy.rs");
    fs::write(output, generated).unwrap();
}
