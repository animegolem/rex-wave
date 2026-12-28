use std::path::Path;
use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(args)
        .output()
        .ok()?;
    output.status.success().then(|| {
        String::from_utf8_lossy(&output.stdout)
            .trim_end()
            .to_owned()
    })
}

fn watch_git_path(name: &str) {
    if let Some(path) = git(&["rev-parse", "--git-path", name])
        && Path::new(&path).is_file()
    {
        println!("cargo:rerun-if-changed={path}");
    }
}

fn revision() -> Option<String> {
    let mut sha = git(&["rev-parse", "--short=7", "HEAD"])?;
    // Linked worktrees keep HEAD and the index separate from shared refs.
    watch_git_path("HEAD");
    watch_git_path("index");
    if let Some(branch) = git(&["symbolic-ref", "-q", "HEAD"]) {
        watch_git_path(&branch);
        watch_git_path("packed-refs");
    }
    // Unstaged edits need not touch the index. Track repository files
    // individually so build artifacts cannot retrigger the build script.
    if let Some(files) = git(&["ls-files", "-z", "--", ":/"]) {
        for path in files.split_terminator('\0') {
            if !path.contains(['\n', '\r']) {
                println!("cargo:rerun-if-changed={path}");
            }
        }
    }
    if !git(&["status", "--porcelain", "--untracked-files=no"])?.is_empty() {
        sha.push_str("-dirty");
    }
    Some(sha)
}

fn main() {
    let sha = revision().unwrap_or_else(|| "unknown".to_owned());
    let version = env!("CARGO_PKG_VERSION");
    println!("cargo:rustc-env=REX_WAVE_GIT_SHA={sha}");
    println!("cargo:rustc-env=REX_WAVE_VERSION={version} ({sha})");
}
