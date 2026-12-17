use std::path::Path;
use std::process::Command;

fn commit(text: &str) -> Option<String> {
    let text = text.trim();
    (text.len() == 40 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))).then(|| text.to_string())
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-env-changed=WINDLET_NODE_MEMBER_BUILD");
    let given = std::env::var("WINDLET_NODE_MEMBER_BUILD").ok();
    let build = match given.as_deref().map(str::trim).filter(|g| !g.is_empty()) {
        Some(g) => match commit(g) {
            Some(c) => Some(c),
            None => panic!(
                "WINDLET_NODE_MEMBER_BUILD={g:?} is not a commit: write the full lowercase sha the node is built from"
            ),
        },
        None => {
            if let Some(head) = git(&["rev-parse", "--git-path", "HEAD"]) {
                println!("cargo:rerun-if-changed={head}");
                if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
                    if let Some(refs) =
                        git(&["rev-parse", "--git-path", "refs/heads"]).filter(|_| branch.starts_with("refs/heads/"))
                    {
                        println!("cargo:rerun-if-changed={refs}");
                    }
                    if let Some(packed) =
                        git(&["rev-parse", "--git-path", "packed-refs"]).filter(|p| Path::new(p).exists())
                    {
                        println!("cargo:rerun-if-changed={packed}");
                    }
                }
            }
            git(&["rev-parse", "HEAD"]).and_then(|h| commit(&h))
        }
    };
    println!(
        "cargo:rustc-env=WINDLET_NODE_MEMBER_NODE_COMMIT={}",
        build.unwrap_or_default()
    );
}
