use crate::common;
use agentenv::types::SandboxId;

use agentenv::sandbox::{FirecrackerSandbox, SandboxBackend, SandboxExecutor};
use anyhow::Result;
use tokio::time::Duration;

const TEST_TIMEOUT: Duration = Duration::from_secs(90);

/// Kill envd inside a running sandbox and verify that runsv restarts it
/// automatically, restoring full sandbox operability without a recreate.
///
/// Covers acceptance criterion: "If envd is killed inside a running sandbox,
/// it comes back automatically and /health becomes healthy again."
#[tokio::test]
async fn envd_recovers_after_sigkill() -> Result<()> {
    common::setup().await;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sandbox_config = common::default_sandbox_config()?;
        let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
        sandbox.start().await?;

        // Record the envd PID that runsv is currently supervising.
        let pid_before = sandbox
            .run_command("sh", &["-c", "cat /run/sv/envd/supervise/pid"])
            .await?
            .stdout
            .trim()
            .to_string();
        assert!(!pid_before.is_empty(), "supervise/pid should be non-empty before kill");

        // SIGKILL the specific PID we just read rather than re-reading the
        // supervise file, which closes the race window between recording
        // pid_before and sending SIGKILL. The run_command call will likely
        // return a connection error because the envd gRPC socket closes when
        // the process is killed — that's expected, so the result is discarded.
        let _ = sandbox
            .run_command("sh", &["-c", &format!("kill -9 {pid_before}")])
            .await;

        // runsv restarts envd (enforcing a 1-second minimum between attempts).
        // Use the existing host-side readiness path — the same health-poll +
        // init sequence used during fresh boot and resume — to wait for it.
        SandboxBackend::wait_for_ready(&sandbox).await?;

        // A new envd process should be running under a different PID.
        let pid_after = sandbox
            .run_command("sh", &["-c", "cat /run/sv/envd/supervise/pid"])
            .await?
            .stdout
            .trim()
            .to_string();
        assert_ne!(
            pid_before, pid_after,
            "envd PID should change after SIGKILL + restart (before={pid_before}, after={pid_after})"
        );

        // exec, file I/O, and other sandbox operations must work without
        // recreating the sandbox.
        let out = sandbox.run_command("echo", &["recovered"]).await?;
        assert_eq!(out.exit_code, 0);
        assert!(
            out.stdout.contains("recovered"),
            "expected 'recovered' in stdout after restart, got: {:?}",
            out.stdout
        );

        sandbox.stop().await?;
        Ok(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("test timed out after {:?}", TEST_TIMEOUT))?
}

/// Verify that processes envd spawns do not inherit an ignored SIGINT.
///
/// An ignored SIGINT survives exec, so a PTY Ctrl-C would reach the
/// foreground process and be discarded (issue #36).
#[tokio::test]
#[ignore = "requires a tools drive built with the pivot-init SIGINT fix (newer than 0.1.1)"]
async fn envd_children_do_not_ignore_sigint() -> Result<()> {
    common::setup().await;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let sandbox_config = common::default_sandbox_config()?;
        let mut sandbox = FirecrackerSandbox::new(sandbox_config, SandboxId::new(), None)?;
        sandbox.start().await?;

        let out = sandbox
            .run_command("sh", &["-c", "grep '^SigIgn:' /proc/self/status"])
            .await?;
        sandbox.stop().await?;

        assert_eq!(out.exit_code, 0, "stderr: {}", out.stderr);
        let mask = out
            .stdout
            .trim()
            .strip_prefix("SigIgn:")
            .map(str::trim)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .ok_or_else(|| anyhow::anyhow!("unexpected SigIgn output: {:?}", out.stdout))?;
        let sigint = 1u64 << (libc::SIGINT - 1);
        assert_eq!(
            mask & sigint,
            0,
            "envd children must not ignore SIGINT (SigIgn={mask:#x})"
        );
        Ok(())
    })
    .await
    .map_err(|_| anyhow::anyhow!("test timed out after {:?}", TEST_TIMEOUT))?
}
