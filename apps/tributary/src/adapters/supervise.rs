// SPDX-License-Identifier: AGPL-3.0-or-later
//! `tributary supervise`: runs the node, restarts it, and reverts a software update that does
//! not start.
//!
//! Theory of operation: the supervisor is the only thing that can notice a new version that dies
//! before it runs any of our code. It runs `<state>/software/current/tributary` (or itself before
//! any update) with the given arguments and decides from the exit what comes next:
//! exit 0 ends supervision (the node was drained on purpose); exit 75 starts it again at once
//! (restart, or the new version after an update); anything else is a crash: if an update is
//! pending, the update is abandoned (`current` goes back to the previous version and the failure
//! is recorded for the next heartbeat) and the previous version starts; with no update pending
//! the node is started again after a backoff that doubles up to 30 s. SIGTERM and SIGINT go to
//! the child and end supervision when it exits.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use tributary_kernel::backoff_ceiling;
use tributary_runtime::{SoftwareStore, EXIT_RESTART};

const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// What to do after the child exited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Next {
    /// Stop supervising and exit with this code.
    Stop(u8),
    /// Start again immediately.
    Restart,
    /// A pending update crashed: revert it, then start the previous version.
    Revert,
    /// Start again after a backoff (a crash with no update pending).
    Backoff,
}

/// Decides from the child's exit code (`None`: killed by a signal) and whether an update is pending.
pub fn decide(code: Option<i32>, pending: bool) -> Next {
    match code {
        Some(0) => Next::Stop(0),
        Some(c) if c == EXIT_RESTART => Next::Restart,
        Some(_) | None if pending => Next::Revert,
        Some(_) | None => Next::Backoff,
    }
}

fn binary(state_dir: &Path) -> std::io::Result<PathBuf> {
    let staged = SoftwareStore::new(state_dir).current_binary();
    if staged.exists() {
        Ok(staged)
    } else {
        std::env::current_exe()
    }
}

/// Runs until the node ends supervision or a signal arrives.
pub async fn run(state_dir: PathBuf, args: Vec<String>) -> ExitCode {
    let software = SoftwareStore::new(&state_dir);
    let mut crashes = 0u32;
    let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    else {
        eprintln!("supervise: cannot install signal handlers");
        return ExitCode::from(1);
    };
    loop {
        let path = match binary(&state_dir) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("supervise: no binary to run: {e}");
                return ExitCode::from(1);
            }
        };
        let mut child = match tokio::process::Command::new(&path).args(&args).spawn() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("supervise: cannot start {}: {e}", path.display());
                // A staged binary that cannot even be executed is a failed update too.
                if matches!(decide(None, software.pending()), Next::Revert) {
                    abandon(&software, "the new version could not be started");
                    continue;
                }
                return ExitCode::from(1);
            }
        };
        let pid = child.id();
        let status = tokio::select! {
            s = child.wait() => s,
            _ = term.recv() => {
                forward_term(pid);
                child.wait().await
            }
            _ = tokio::signal::ctrl_c() => {
                forward_term(pid);
                child.wait().await
            }
        };
        let code = status.ok().and_then(|s| s.code());
        match decide(code, software.pending()) {
            Next::Stop(c) => return ExitCode::from(c),
            Next::Restart => crashes = 0,
            Next::Revert => {
                eprintln!("supervise: the new version failed before confirming; going back");
                abandon(&software, "the new version crashed before it confirmed");
                crashes = 0;
            }
            Next::Backoff => {
                crashes = crashes.saturating_add(1);
                let backoff = backoff_ceiling(Duration::from_secs(1), MAX_BACKOFF, crashes);
                eprintln!("supervise: the node exited ({code:?}); restarting in {backoff:?}");
                tokio::time::sleep(backoff).await;
            }
        }
    }
}

fn abandon(software: &SoftwareStore, detail: &str) {
    if let Err(e) = software.abandon_pending(detail) {
        eprintln!("supervise: cannot revert the update: {e}");
    }
}

fn forward_term(pid: Option<u32>) {
    if let Some(pid) = pid.and_then(|p| i32::try_from(p).ok()) {
        if let Err(e) = nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(pid),
            nix::sys::signal::Signal::SIGTERM,
        ) {
            eprintln!("supervise: cannot signal the node: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clean_exit_ends_supervision_and_75_restarts() {
        assert_eq!(decide(Some(0), false), Next::Stop(0));
        assert_eq!(decide(Some(0), true), Next::Stop(0));
        assert_eq!(decide(Some(75), false), Next::Restart);
        assert_eq!(decide(Some(75), true), Next::Restart);
    }

    #[test]
    fn a_crash_reverts_a_pending_update_and_otherwise_backs_off() {
        for code in [Some(1), Some(101), Some(137), None] {
            assert_eq!(decide(code, true), Next::Revert);
            assert_eq!(decide(code, false), Next::Backoff);
        }
    }
}
