//! Runs the commands of the real `mosaicod` binary and checks what they show from the
//! outside: exit status and output.
//!
//! The commands use the test database named by `MOSAICOD_DB_URL`, `MOSAICOD_DB_USER` and
//! `MOSAICOD_DB_PASSWORD`, like the rest of the test suite. Each one runs in its own
//! temporary directory, with an empty `config.toml`, its own store in that directory and
//! no other environment variable, so the developer's settings can't change the result.

#![allow(unused_crate_dependencies)]

use std::path::PathBuf;
use std::process::{Command, Output};

const INVALID_DB_URL: &str = "not a url";

/// A temporary directory where a command runs, removed on drop.
struct WorkDir(PathBuf);

impl WorkDir {
    /// Creates an empty directory for the test `name`, holding an empty `config.toml`.
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "mosaicod-test-commands-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join("config.toml"), "").unwrap();

        Self(path)
    }

    /// Returns a `mosaicod` command running `args` in this directory, connected to the test
    /// database and to a store inside this directory.
    fn command(&self, args: &[&str]) -> Command {
        let db_url =
            std::env::var("MOSAICOD_DB_URL").expect("MOSAICOD_DB_URL must name the test database");

        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mosaicod"));
        cmd.current_dir(&self.0)
            .env_clear()
            .arg("--config")
            .arg(self.0.join("config.toml"))
            .args(["--log-format", "plain", "--log-level", "info"])
            .args(args)
            .env("MOSAICOD_DB_URL", db_url)
            .env(
                "MOSAICOD_STORE_ENDPOINT",
                format!("file://{}", self.0.display()),
            )
            .env("MOSAICOD_STORE_BUCKET", "store");

        for var in ["MOSAICOD_DB_USER", "MOSAICOD_DB_PASSWORD"] {
            if let Ok(value) = std::env::var(var) {
                cmd.env(var, value);
            }
        }

        cmd
    }
}

impl Drop for WorkDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `cmd` until it exits and returns its exit status and output.
fn run(mut cmd: Command) -> Output {
    cmd.output().expect("failed to run mosaicod")
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot spawn the daemon")]
fn commands_fail_on_an_invalid_database_url() {
    let commands: &[&[&str]] = &[
        &["ps"],
        &["cleanup"],
        &["store-optimizer"],
        &["hook", "list"],
        &["api-key", "list"],
        &["server"],
    ];

    for args in commands {
        let dir = WorkDir::new("invalid-url");
        let mut cmd = dir.command(args);
        cmd.env("MOSAICOD_DB_URL", INVALID_DB_URL);

        let output = run(cmd);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert_eq!(output.status.code(), Some(1), "{args:?}, stderr:\n{stderr}");
        assert!(
            stderr.contains("MOSAICOD_DB_URL") && stderr.contains("unable to parse"),
            "{args:?}, stderr:\n{stderr}"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot spawn the daemon")]
fn cli_commands_read_the_database() {
    // Each command with a line its output always contains, even when the database is empty.
    let commands: &[(&[&str], &str)] = &[
        (&["ps"], "Cleanup:"),
        (&["hook", "list"], "URL"),
        (&["api-key", "list"], "FINGERPRINT"),
    ];

    for (args, expected) in commands {
        let dir = WorkDir::new("read");

        let output = run(dir.command(args));
        let stdout = String::from_utf8_lossy(&output.stdout);

        assert!(
            output.status.success(),
            "{args:?} exited with {}\nstdout:\n{stdout}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(stdout.contains(expected), "{args:?}, stdout:\n{stdout}");
    }
}
