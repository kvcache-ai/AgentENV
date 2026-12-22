use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use shell_util::shell_quote;
use tokio::time::Instant;
use tracing::{debug, warn};

use super::build_spec::{TemplateBuildStep, TemplateBuildStepKind};
use super::errors::{command_output_suffix, TemplateBuildFailure};
use super::logs::BuildLogger;
use crate::sandbox::{ProcessHandle, ProcessOpts, SandboxExecutor};
use crate::snapshot::{CommandContext, StartupCommand};

/// Default readiness command when `start_cmd` is provided without `ready_cmd` (matches E2B).
const DEFAULT_READY_WITH_START_CMD: &str = "/agentenv/bin/busybox sleep 20";
const READY_RETRY_INTERVAL: Duration = Duration::from_secs(2);
const READY_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const PROVISION_TIMEOUT: Duration = Duration::from_secs(60);
const PROVISION_MISSING_TOOLING_EXIT: i32 = 66;

#[tracing::instrument(
    skip(sandbox, steps, initial_context, logger),
    fields(step_count = steps.len())
)]
pub(super) async fn execute_steps(
    sandbox: &impl SandboxExecutor,
    steps: &[TemplateBuildStep],
    initial_context: CommandContext,
    logger: &BuildLogger,
) -> Result<CommandContext> {
    let mut context = initial_context;
    debug!("executing template build steps");
    // Official E2B SDKs parse `reason.step` as `"base"` / `"finalize"` or `int(step)`.
    for (index, step) in steps.iter().enumerate() {
        let step_no = step.source_step.unwrap_or(index + 1);
        match &step.kind {
            TemplateBuildStepKind::Env { key, value } => {
                context = context.with_env_var(key.clone(), value.clone());
            }
            TemplateBuildStepKind::Workdir { path } => {
                let resolved = resolve_workdir(&context.workdir, &path.to_string_lossy());
                sandbox.create_dir_all(&resolved).await.with_context(|| {
                    TemplateBuildFailure::with_step(
                        format!("build step failed: WORKDIR {resolved}"),
                        step_no.to_string(),
                    )
                })?;
                context = context.with_workdir(resolved);
            }
            TemplateBuildStepKind::User { value } => {
                context = context.with_user(Some(value.clone()));
            }
            TemplateBuildStepKind::ExposedPort { port } => {
                let mut ports = context.exposed_ports.clone();
                if !ports.contains(port) {
                    ports.push(port.clone());
                }
                context = context.with_exposed_ports(ports);
            }
            TemplateBuildStepKind::Volume { path } => {
                let mut volumes = context.volumes.clone();
                if !volumes.contains(path) {
                    volumes.push(path.clone());
                }
                context = context.with_volumes(volumes);
            }
            TemplateBuildStepKind::Label { key, value } => {
                let mut labels = context.labels.clone();
                labels.insert(key.clone(), value.clone());
                context = context.with_labels(labels);
            }
            TemplateBuildStepKind::Run { cmd } => {
                run_step(
                    sandbox,
                    &context.workdir,
                    &context.env_vars,
                    cmd,
                    step_no,
                    logger,
                )
                .await?;
            }
        }
    }
    debug!("template build steps completed");
    Ok(context)
}

async fn run_step(
    sandbox: &impl SandboxExecutor,
    workdir: &str,
    env: &HashMap<String, String>,
    cmd: &str,
    step_no: usize,
    logger: &BuildLogger,
) -> Result<()> {
    let logger = logger.clone();
    let opts = ProcessOpts {
        envs: env.clone(),
        cwd: Some(workdir.to_string()),
        ..ProcessOpts::default()
    }
    .with_output_callback(move |stderr, bytes| {
        logger.output(Some(&step_no.to_string()), stderr, bytes)
    });

    let output = sandbox
        .run_command_with_opts("/bin/bash", &["-lc", cmd], &opts)
        .await
        .with_context(|| {
            TemplateBuildFailure::with_step(
                format!("build step failed: RUN {cmd}"),
                step_no.to_string(),
            )
        })?;
    if output.exit_code != 0 {
        let message = format!(
            "build step failed: RUN {cmd}: command exited with status {}{}",
            output.exit_code,
            command_output_suffix(&output.stdout, &output.stderr)
        );
        return Err(TemplateBuildFailure::with_step(message, step_no.to_string()).into());
    }
    Ok(())
}

fn resolve_workdir(current: &str, path: &str) -> String {
    let base = if current.is_empty() { "/" } else { current };
    let joined = if Path::new(path).is_absolute() {
        PathBuf::from(path)
    } else {
        Path::new(base).join(path)
    };
    let mut parts = Vec::new();
    for component in joined.components() {
        match component {
            Component::Prefix(_) | Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                parts.pop();
            }
            Component::Normal(part) => parts.push(part.to_os_string()),
        }
    }
    let mut resolved = PathBuf::from("/");
    for part in parts {
        resolved.push(part);
    }
    resolved.to_string_lossy().into_owned()
}

/// Provisions the template's default user/group when missing from the base OCI image
/// so E2B-compatible SDK operations against default `USER user` succeed at runtime.
pub(super) async fn ensure_default_user(
    sandbox: &impl SandboxExecutor,
    build_context: &CommandContext,
) -> Result<()> {
    let Some(user) = build_context.user.as_deref() else {
        return Ok(());
    };
    let (account, group) = match user.split_once(':') {
        Some((account, group)) => (account.trim(), Some(group.trim())),
        None => (user.trim(), None),
    };
    if let Some(group) = group {
        ensure_entity(
            sandbox,
            "group",
            group,
            "getent group",
            "groupadd",
            "addgroup",
        )
        .await?;
    }
    ensure_entity(
        sandbox,
        "user",
        account,
        "id -u",
        "useradd -m",
        "adduser -D",
    )
    .await
}

async fn ensure_entity(
    sandbox: &impl SandboxExecutor,
    kind: &'static str,
    name: &str,
    exists_probe: &'static str,
    create: &'static str,
    create_fallback: &'static str,
) -> Result<()> {
    if name.is_empty() || name == "root" || name.chars().all(|c| c.is_ascii_digit()) {
        return Ok(());
    }
    let mut chars = name.chars();
    let valid_name = matches!(chars.next(), Some(c) if c.is_ascii_alphanumeric() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-');
    if !valid_name {
        warn!(
            entity = name,
            kind, "template default {kind} is not a valid name; leaving it as-is"
        );
        return Ok(());
    }

    let quoted = shell_quote(name);
    let create_bin = create.split_whitespace().next().unwrap_or(create);
    let fallback_bin = create_fallback
        .split_whitespace()
        .next()
        .unwrap_or(create_fallback);
    let script = format!(
        "{exists_probe} {quoted} >/dev/null 2>&1 && exit 0; \
         command -v {create_bin} >/dev/null 2>&1 && exec {create} {quoted}; \
         command -v {fallback_bin} >/dev/null 2>&1 && exec {create_fallback} {quoted}; \
         exit {PROVISION_MISSING_TOOLING_EXIT}"
    );
    let opts = ProcessOpts::default().with_timeout(PROVISION_TIMEOUT);
    match sandbox
        .run_command_with_opts("/bin/sh", &["-c", &script], &opts)
        .await
    {
        Ok(output) if output.exit_code == 0 => Ok(()),
        Ok(output) if output.exit_code == PROVISION_MISSING_TOOLING_EXIT => {
            warn!(
                entity = name,
                kind,
                "image has neither {create_bin} nor {fallback_bin}; template default {kind} left unprovisioned"
            );
            Ok(())
        }
        Ok(output) => bail!(
            "failed to provision template default {kind} {name}: exit status {}{}",
            output.exit_code,
            command_output_suffix(&output.stdout, &output.stderr)
        ),
        Err(error) => Err(error).with_context(|| format!("provision template default {kind}")),
    }
}

pub(super) fn prepare_startup(
    startup: Option<StartupCommand>,
    override_startup: bool,
    build_context: &CommandContext,
) -> Option<StartupCommand> {
    let mut startup = startup?;
    let start_cmd_empty = startup.start_cmd.trim().is_empty();
    let ready_cmd_empty = startup.ready_cmd.trim().is_empty();
    if start_cmd_empty && ready_cmd_empty {
        return None;
    }
    if !start_cmd_empty && ready_cmd_empty {
        startup.ready_cmd = DEFAULT_READY_WITH_START_CMD.to_string();
    }
    if override_startup {
        startup.context = build_context.clone();
    }
    Some(startup)
}

#[tracing::instrument(
    skip(sandbox, startup),
    fields(
        has_start_cmd = startup.is_some_and(|value| !value.start_cmd.trim().is_empty()),
        has_ready_cmd = startup.is_some_and(|value| !value.ready_cmd.trim().is_empty()),
    )
)]
pub(super) async fn run_startup_commands(
    sandbox: &impl SandboxExecutor,
    startup: Option<&StartupCommand>,
    logger: &BuildLogger,
) -> Result<()> {
    let Some(startup) = startup else {
        return Ok(());
    };

    let mut start_handle = if startup.start_cmd.trim().is_empty() {
        None
    } else {
        debug!(command = %startup.start_cmd, "starting startup command");
        let (shell, flag) = startup.shell_command();
        let output_logger = logger.clone();
        let handle = sandbox
            .start_process(
                shell,
                &[flag, startup.start_cmd.as_str()],
                &ProcessOpts {
                    envs: startup.context.env_vars.clone(),
                    cwd: Some(startup.context.workdir.clone()),
                    ..ProcessOpts::default()
                }
                .with_output_callback(move |stderr, bytes| {
                    output_logger.output(Some("finalize"), stderr, bytes)
                }),
            )
            .await
            .with_context(|| {
                TemplateBuildFailure::new(format!(
                    "start command failed: failed to execute '{}'",
                    startup.start_cmd
                ))
            })?;
        debug!(command = %startup.start_cmd, "startup command started");
        Some(handle)
    };

    if !startup.ready_cmd.trim().is_empty() {
        run_ready_command_with_logs(sandbox, startup, &mut start_handle, logger).await?;
    }

    if let Some(handle) = start_handle.as_mut() {
        ensure_start_command_still_running_or_success(handle).await?;
    }

    Ok(())
}

async fn run_ready_command_with_logs(
    sandbox: &impl SandboxExecutor,
    startup: &StartupCommand,
    start_cmd_handle: &mut Option<ProcessHandle>,
    logger: &BuildLogger,
) -> Result<()> {
    let deadline = Instant::now() + READY_TIMEOUT;
    let mut attempt = 0_u64;
    let (shell, flag) = startup.shell_command();

    let output_logger = logger.clone();
    let mut opts = ProcessOpts {
        envs: startup.context.env_vars.clone(),
        cwd: Some(startup.context.workdir.clone()),
        timeout: Some(READY_TIMEOUT),
        ..ProcessOpts::default()
    }
    .with_output_callback(move |stderr, bytes| {
        output_logger.output(Some("finalize"), stderr, bytes)
    });

    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(TemplateBuildFailure::new(format!(
                "ready command timed out after {:?}: cmd='{}'",
                READY_TIMEOUT, startup.ready_cmd
            ))
            .into());
        }
        opts.timeout = Some(deadline - now);
        attempt += 1;
        debug!(attempt, command = %startup.ready_cmd, "running ready command");

        if let Some(handle) = start_cmd_handle.as_mut() {
            if ensure_start_command_still_running_or_success(handle).await? {
                *start_cmd_handle = None;
            }
        }

        match sandbox
            .run_command_with_opts(shell, &[flag, startup.ready_cmd.as_str()], &opts)
            .await
        {
            Ok(output) if output.exit_code == 0 => {
                debug!(attempt, "ready command succeeded");
                return Ok(());
            }
            Ok(output) => {
                if Instant::now() >= deadline {
                    return Err(TemplateBuildFailure::new(format!(
                        "ready command timed out after {:?}: cmd='{}', exit_code={}{}",
                        READY_TIMEOUT,
                        startup.ready_cmd,
                        output.exit_code,
                        command_output_suffix(&output.stdout, &output.stderr)
                    ))
                    .into());
                }
            }
            Err(error) => {
                if Instant::now() >= deadline {
                    return Err(error).with_context(|| {
                        TemplateBuildFailure::new(format!(
                            "ready command timed out after {:?}: cmd='{}'",
                            READY_TIMEOUT, startup.ready_cmd
                        ))
                    });
                }
            }
        }

        tokio::time::sleep_until(std::cmp::min(
            Instant::now() + READY_RETRY_INTERVAL,
            deadline,
        ))
        .await;
    }
}

async fn ensure_start_command_still_running_or_success(handle: &mut ProcessHandle) -> Result<bool> {
    match tokio::time::timeout(Duration::from_millis(1), handle.wait()).await {
        Err(_) => Ok(false),
        Ok(Ok(output)) if output.exit_code == 0 => Ok(true),
        Ok(Ok(output)) => Err(TemplateBuildFailure::new(format!(
            "start command failed: command exited with status {}{}",
            output.exit_code,
            command_output_suffix(&output.stdout, &output.stderr)
        ))
        .into()),
        Ok(Err(error)) => Err(error).context(TemplateBuildFailure::new(
            "start command failed while waiting for command",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::{Executor, ProcessOutput};
    use crate::template::TemplateBuildSpec;
    use anyhow::anyhow;
    use async_trait::async_trait;
    use std::sync::Mutex;

    type RecordedCall = (String, Vec<String>, Option<String>, Option<Duration>);

    struct MockSandbox {
        calls: Mutex<Vec<RecordedCall>>,
        exit_codes: Mutex<Vec<i32>>,
        default_exit: i32,
        fail_mkdir: bool,
        fail_exec: bool,
        advance_on_run: Option<Duration>,
    }

    impl MockSandbox {
        fn new(default_exit: i32) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                exit_codes: Mutex::new(Vec::new()),
                default_exit,
                fail_mkdir: false,
                fail_exec: false,
                advance_on_run: None,
            }
        }
    }

    #[async_trait(?Send)]
    impl SandboxExecutor for MockSandbox {
        fn executor(&self) -> Result<Executor> {
            Err(anyhow!("unused"))
        }

        async fn create_dir_all(&self, path: &str) -> Result<()> {
            self.calls
                .lock()
                .unwrap()
                .push(("mkdir".into(), vec![path.into()], None, None));
            if self.fail_mkdir {
                bail!("permission denied");
            }
            Ok(())
        }

        async fn run_command_with_opts(
            &self,
            cmd: &str,
            args: &[&str],
            opts: &ProcessOpts,
        ) -> Result<ProcessOutput> {
            if let Some(advance) = self.advance_on_run {
                tokio::time::advance(advance).await;
            }
            self.calls.lock().unwrap().push((
                cmd.into(),
                args.iter().map(|s| (*s).to_owned()).collect(),
                opts.cwd.clone(),
                opts.timeout,
            ));
            if self.fail_exec {
                bail!("envd unreachable");
            }
            let mut codes = self.exit_codes.lock().unwrap();
            let code = if codes.is_empty() {
                self.default_exit
            } else {
                codes.remove(0)
            };
            Ok(ProcessOutput {
                exit_code: code,
                stdout: String::new(),
                stderr: if code == 0 {
                    String::new()
                } else {
                    "boom".into()
                },
            })
        }

        async fn start_process(
            &self,
            _cmd: &str,
            _args: &[&str],
            _opts: &ProcessOpts,
        ) -> Result<ProcessHandle> {
            Err(anyhow!("unused"))
        }
    }

    #[tokio::test]
    async fn execute_steps_updates_context_normalizes_workdir_and_numbers_failures() {
        let spec = TemplateBuildSpec::new()
            .env("K", "V")
            .user("alice")
            .exposed_port("8080")
            .exposed_port("8080")
            .volume("/data")
            .volume("/data")
            .label("a", "b")
            .workdir("/srv/app")
            .workdir("sub/../bin/./");
        let sandbox = MockSandbox::new(0);
        let ctx = execute_steps(
            &sandbox,
            &spec.steps,
            CommandContext::default()
                .with_user(Some("root".into()))
                .with_exposed_ports(vec!["80".into()]),
            &BuildLogger::default(),
        )
        .await
        .unwrap();
        assert_eq!(ctx.user.as_deref(), Some("alice"));
        assert_eq!(ctx.env_vars.get("K").map(String::as_str), Some("V"));
        assert_eq!(ctx.exposed_ports, vec!["80", "8080"]);
        assert_eq!(ctx.volumes, vec!["/data"]);
        assert_eq!(ctx.labels.get("a").map(String::as_str), Some("b"));
        assert_eq!(ctx.workdir, "/srv/app/bin");
        let calls = sandbox.calls.lock().unwrap().clone();
        assert_eq!(calls[0].1, vec!["/srv/app"]);
        assert_eq!(calls[1].1, vec!["/srv/app/bin"]);

        // Positional vs expanded `source_step` failure numbering.
        let failing = MockSandbox::new(1);
        let expanded = TemplateBuildSpec::new()
            .with_source_step(1, |s| Ok::<_, ()>(s.env("A", "1").env("B", "2")))
            .unwrap()
            .with_source_step(2, |s| Ok::<_, ()>(s.run("false")))
            .unwrap();
        let err = execute_steps(
            &failing,
            &expanded.steps,
            CommandContext::default(),
            &BuildLogger::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<TemplateBuildFailure>()
                .and_then(|f| f.reason.step.as_deref()),
            Some("2")
        );

        let mut mkdir_fail = MockSandbox::new(0);
        mkdir_fail.fail_mkdir = true;
        let err = execute_steps(
            &mkdir_fail,
            &TemplateBuildSpec::new().workdir("/nope").steps,
            CommandContext::default(),
            &BuildLogger::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.downcast_ref::<TemplateBuildFailure>()
                .and_then(|f| f.reason.step.as_deref()),
            Some("1")
        );
    }

    #[tokio::test]
    async fn default_user_provisioning_handles_accounts_groups_and_missing_tooling() {
        for skipped in [
            None,
            Some("root"),
            Some("1000"),
            Some("1000:1000"),
            Some("-bad:bad/grp"),
        ] {
            let sbx = MockSandbox::new(0);
            ensure_default_user(
                &sbx,
                &CommandContext::default().with_user(skipped.map(Into::into)),
            )
            .await
            .unwrap();
            assert!(sbx.calls.lock().unwrap().is_empty(), "{skipped:?}");
        }

        let sbx = MockSandbox::new(0);
        ensure_default_user(
            &sbx,
            &CommandContext::default().with_user(Some("app:staff".into())),
        )
        .await
        .unwrap();
        let calls = sbx.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].1[1].contains("getent group staff"));
        assert!(calls[1].1[1].contains("id -u app"));
        assert_eq!(calls[0].3, Some(PROVISION_TIMEOUT));

        // Missing userland tooling (exit 66) warns without failing; non-zero tool exit or exec error fails.
        let no_tools = MockSandbox::new(PROVISION_MISSING_TOOLING_EXIT);
        ensure_default_user(
            &no_tools,
            &CommandContext::default().with_user(Some("user".into())),
        )
        .await
        .unwrap();

        let tool_err = MockSandbox::new(1);
        assert!(ensure_default_user(
            &tool_err,
            &CommandContext::default().with_user(Some("user".into())),
        )
        .await
        .is_err());

        let mut dead = MockSandbox::new(0);
        dead.fail_exec = true;
        assert!(ensure_default_user(
            &dead,
            &CommandContext::default().with_user(Some("user".into())),
        )
        .await
        .is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn startup_preparation_and_ready_command_deadline() {
        let ctx = CommandContext::new(HashMap::from([("A".into(), "1".into())]), "/app");
        assert!(prepare_startup(
            Some(StartupCommand {
                shell: None,
                start_cmd: " ".into(),
                ready_cmd: "".into(),
                context: CommandContext::default(),
            }),
            true,
            &ctx,
        )
        .is_none());

        let defaulted = prepare_startup(
            Some(StartupCommand {
                shell: None,
                start_cmd: "serve".into(),
                ready_cmd: "".into(),
                context: CommandContext::default(),
            }),
            true,
            &ctx,
        )
        .unwrap();
        assert_eq!(defaulted.ready_cmd, DEFAULT_READY_WITH_START_CMD);
        assert_eq!(defaulted.context, ctx);

        let inherited = CommandContext::new(HashMap::new(), "/base");
        let kept = prepare_startup(
            Some(StartupCommand {
                shell: None,
                start_cmd: "serve".into(),
                ready_cmd: "true".into(),
                context: inherited.clone(),
            }),
            false,
            &ctx,
        )
        .unwrap();
        assert_eq!(kept.context, inherited);

        let mut sbx = MockSandbox::new(0);
        *sbx.exit_codes.lock().unwrap() = vec![1, 0];
        sbx.advance_on_run = Some(Duration::from_secs(120));
        run_ready_command_with_logs(
            &sbx,
            &StartupCommand {
                shell: None,
                start_cmd: String::new(),
                ready_cmd: "check".into(),
                context: CommandContext::default(),
            },
            &mut None,
            &BuildLogger::default(),
        )
        .await
        .unwrap();
        let calls = sbx.calls.lock().unwrap().clone();
        assert_eq!(calls[0].3, Some(READY_TIMEOUT));
        assert_eq!(
            calls[1].3,
            Some(READY_TIMEOUT - Duration::from_secs(120) - READY_RETRY_INTERVAL)
        );
    }
}
