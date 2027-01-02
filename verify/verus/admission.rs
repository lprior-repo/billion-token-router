use std::{error::Error, fs};

fn main() -> Result<(), Box<dyn Error>> {
    let mut src = fs::read_to_string("crates/core/src/core/admission.rs")?;
    for (signature, contract) in [
        (
            "pub fn remaining_context(context: u32) -> u32 {",
            "(n: u32) ensures n == if context <= 125952 { 125952 - context as int } else { 0 }",
        ),
        (
            "pub fn reply_budget(context: u32, requested: u32) -> Option<u32> {",
            r#"(r: Option<u32>) ensures
        r.is_some() == (context <= 125952),
        match r {
            Some(n) => n >= 1 && n <= 16384 && n as int + context <= 126976
                && (requested == 0 || n <= requested)
                && (n == 16384 || n as int + context == 126976 || n == requested || (requested == 0 && n == 1)),
            None => context > 125952,
        },"#,
        ),
    ] {
        if src.matches(signature).count() != 1 {
            return Err("admission signature mismatch".into());
        }
        let (head, _) = signature.split_once(" -> ").ok_or("missing return type")?;
        src = src.replace(signature, &format!("{head} -> {contract}\n{{"));
    }
    fs::write(
        "verify/out/admission.rs",
        format!("use vstd::prelude::*;\nverus! {{\n{src}\n}}\nfn main() {{}}\n"),
    )?;
    Ok(())
}
