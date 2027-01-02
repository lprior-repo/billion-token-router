use std::{error::Error, fs};

const SOURCE: &str = "src/observation/policy.rs";
const OUTPUT: &str = "verify/out/history.rs";

fn inject(
    source: &str,
    signature: &str,
    contract: &str,
) -> Result<(String, String), Box<dyn Error>> {
    let count = source.matches(signature).count();
    if count != 1 {
        return Err(format!("expected exactly one signature {signature:?}, found {count}").into());
    }
    let declaration = signature
        .strip_suffix(" {")
        .ok_or("signature must end in ' {'")?;
    let replacement = format!("#[verifier::allow_in_spec]\n{declaration}\n    {contract}\n{{");
    Ok((source.replacen(signature, &replacement, 1), replacement))
}

fn main() -> Result<(), Box<dyn Error>> {
    let production = fs::read_to_string(SOURCE)?;
    let mut source = production.clone();
    let mut edits = Vec::new();

    for (signature, contract) in [
        (
            "pub(crate) fn expired(at_ms: u64, now: u64) -> bool {",
            "returns (now >= at_ms && now - at_ms >= 604_800_000)",
        ),
        (
            "pub(crate) fn fits(used: u64, additional: u64, limit: u64) -> bool {",
            "returns (used <= limit && additional <= limit - used)",
        ),
        (
            "pub(crate) fn supersedes(old_at: u64, old_final: bool, new_at: u64, new_final: bool) -> bool {",
            "returns (new_at > old_at || (new_at == old_at && (!old_final || new_final)))",
        ),
    ] {
        let (next, replacement) = inject(&source, signature, contract)?;
        source = next;
        edits.push((signature, replacement));
    }

    let mut restored = source.clone();
    for (signature, replacement) in edits.iter().rev() {
        let count = restored.matches(replacement).count();
        if count != 1 {
            return Err(format!("expected exactly one injected edit, found {count}").into());
        }
        restored = restored.replacen(replacement, signature, 1);
    }
    if restored != production {
        return Err("production source changed beyond contract injection".into());
    }

    let proofs = r#"
proof fn retention_boundary(at_ms: u64, now: u64)
    ensures
        expired(at_ms, now) ==> now as int >= at_ms as int + 604_800_000,
        now as int >= at_ms as int + 604_800_000 ==> expired(at_ms, now),
        now < at_ms ==> !expired(at_ms, now),
        (now >= at_ms && (now as int - at_ms as int) < 604_800_000) ==> !expired(at_ms, now),
{
}

proof fn budget_safety(used: u64, additional: u64, limit: u64)
    ensures
        fits(used, additional, limit) ==> used <= limit,
        fits(used, additional, limit) ==> used as int + additional as int <= limit as int,
        used as int + additional as int <= limit as int ==> fits(used, additional, limit),
        fits(used, additional, limit) ==> additional as int <= limit as int - used as int,
{
}

proof fn supersedes_preservation(old_at: u64, old_final: bool, new_at: u64, new_final: bool)
    ensures
        supersedes(old_at, old_final, new_at, new_final) ==> new_at >= old_at,
        new_at > old_at ==> supersedes(old_at, old_final, new_at, new_final),
        new_at < old_at ==> !supersedes(old_at, old_final, new_at, new_final),
        (new_at == old_at && old_final && !new_final) ==> !supersedes(old_at, old_final, new_at, new_final),
        (new_at == old_at && (!old_final || new_final)) ==> supersedes(old_at, old_final, new_at, new_final),
{
}
"#;

    fs::create_dir_all("verify/out")?;
    fs::write(
        OUTPUT,
        format!("use vstd::prelude::*;\n\nverus! {{\n{source}{proofs}\n}}\nfn main() {{}}\n"),
    )?;
    Ok(())
}
