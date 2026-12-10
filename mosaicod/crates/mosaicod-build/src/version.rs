//! The version of a build, for build scripts: this crate's own, and those of other binaries
//! built on mosaicod.
//!
//! Builds without the git history (e.g. containers) get the commit and the tags from the
//! `GIT_HASH` and `GIT_TAG` environment variables.

use std::{env, process::Command};

/// Describes the build of `version` with [`format()`], e.g. `0.10.0-dev (904d7de5)`. The build is a
/// release if the commit being built has the `v<version>` tag.
///
/// A build script passes `env!("CARGO_PKG_VERSION")`, the version of its own package. This crate
/// can't read it, since it would get its own version.
#[must_use]
pub fn describe(version: &str) -> String {
    println!("cargo::rerun-if-env-changed=GIT_HASH");
    println!("cargo::rerun-if-env-changed=GIT_TAG");

    let commit = env_or_git("GIT_HASH", &["rev-parse", "HEAD"]).unwrap_or_default();
    let release_tag = format!("v{version}");
    let tags = env_or_git("GIT_TAG", &["tag", "--points-at", "HEAD"]).unwrap_or_default();
    let is_release = tags.lines().any(|tag| tag.trim() == release_tag);

    format(version, is_release, &commit)
}

/// Formats a version followed by its commit. Builds that aren't a release (e.g. the nightly or
/// a local build of main) get `-dev`, so they can't be mistaken for the release with the same
/// version.
#[must_use]
pub fn format(version: &str, is_release: bool, commit: &str) -> String {
    let commit = commit.get(..8).unwrap_or("undefined");
    let suffix = if is_release { "" } else { "-dev" };

    format!("{version}{suffix} ({commit})")
}

/// Returns the environment variable `var` if set (even if empty), otherwise the output of
/// `git <args>`. Git errors are printed as cargo warnings, since builds without the git history
/// (e.g. from a source tarball) are still valid.
fn env_or_git(var: &str, args: &[&str]) -> Option<String> {
    if let Ok(value) = env::var(var) {
        return Some(value.trim().to_owned());
    }

    let result = Command::new("git")
        .args(args)
        .output()
        .map_err(|e| e.to_string())
        .and_then(|output| {
            if output.status.success() {
                String::from_utf8(output.stdout).map_err(|e| e.to_string())
            } else {
                Err(String::from_utf8_lossy(&output.stderr).trim().to_owned())
            }
        });

    match result {
        Ok(stdout) => Some(stdout.trim().to_owned()),
        Err(e) => {
            println!("cargo:warning=`git {}` failed: {e}", args.join(" "));
            None
        }
    }
}
