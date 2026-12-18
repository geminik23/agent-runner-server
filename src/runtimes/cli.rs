//! Restricted, version-gated adapters for trusted local CLI installations.

use std::{
    collections::BTreeMap,
    ffi::OsString,
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::Deserialize;
use serde_json::Value;

use crate::{
    core::{
        Attempt, BackendError, CancellationToken, CleanupState, DispatchStatus, EventSink,
        ExecutionBackend, ExecutionEvent, ExecutionEventKind, ExecutionMetadata, ExecutionOutcome,
        ExecutionRequest, ExecutionResult, ExecutionWarning, Run, SessionDisposition, SessionRef,
        SessionRequest, WarningObservation,
    },
    process::{
        InputCompletion, ObserverError, OutputStream, ProcessLimits, ProcessObserver, ProcessSpec,
        ProcessStartObserver, ProcessSupervisor, StopReason, StopSignal,
    },
};

/// Argument token replaced by the native session ID in `resume_args`, a pre-assigning `new_args` and a session probe.
pub const NATIVE_SESSION_TOKEN: &str = "{native_session_id}";

/// Upper bound for the combined program, argument, cwd and environment bytes of one spec.
const MAX_SPEC_BYTES: usize = 64 * 1024;

/// Exact `--version` output of the helper built from this crate.
const HELPER_VERSION: &str = concat!("agent-runner-cli-helper ", env!("CARGO_PKG_VERSION"));
/// Bounds the observed version copied into a run warning when the profile accepts any version.
const MAX_UNPINNED_VERSION_BYTES: usize = 128;

/// Selects the output protocol adapter; commands, versions and environment come from settings.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CliKind {
    /// Codex `exec --json` JSONL events with `thread.started` identity.
    Codex,
    /// Claude Code `--output-format json` single result object with `session_id`.
    Claude,
    /// OpenCode v2 `run --format json` NDJSON events that each carry `sessionID`.
    #[serde(rename = "opencode")]
    OpenCode,
}

impl CliKind {
    /// Runtime identifier recorded on runs, sessions and profile grants.
    pub fn runtime(self) -> &'static str {
        match self {
            CliKind::Codex => "codex",
            CliKind::Claude => "claude",
            CliKind::OpenCode => "opencode",
        }
    }

    /// The native session ID shape is part of each CLI's output protocol, like its event names.
    fn valid_native_id(self, id: &str) -> bool {
        match self {
            CliKind::Codex | CliKind::Claude => valid_uuid(id),
            CliKind::OpenCode => valid_opencode_id(id),
        }
    }
}

/// Trusted CLI configuration; request bodies cannot modify executable, arguments or environment.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliSettings {
    pub kind: CliKind,
    pub program: PathBuf,
    pub helper_program: PathBuf,
    /// Operator label of the reviewed compatibility record this profile follows.
    pub compatibility: String,
    /// Exact version probe that must succeed before any prompt is sent.
    pub version: CliVersionProbe,
    /// Arguments for a new session; the prompt is always written to stdin.
    pub new_args: Vec<String>,
    /// Arguments for an explicit resume; must contain `NATIVE_SESSION_TOKEN` exactly once.
    pub resume_args: Vec<String>,
    pub environment: CliEnvironment,
    #[serde(default)]
    pub platform: CliPlatform,
    /// Entry names that must not exist in the workspace or its ancestors, except the state directory itself.
    #[serde(default)]
    pub forbidden_workspace_entries: Vec<String>,
    /// Native transcript location used to reject a missing session before launch.
    #[serde(default)]
    pub session_store: Option<CliSessionStore>,
    /// Pre-launch command that decides session presence when the CLI keeps no transcript file per session.
    /// At most one of `session_store` and `session_probe` may be set.
    #[serde(default)]
    pub session_probe: Option<CliSessionProbe>,
    pub max_stdin_bytes: usize,
    pub max_stdout_bytes: usize,
    pub max_stderr_bytes: usize,
    pub max_line_bytes: usize,
    pub timeout_ms: u64,
    pub preflight_timeout_ms: u64,
    pub signal_grace_ms: u64,
    pub kill_grace_ms: u64,
    pub pipe_grace_ms: u64,
}

/// Command and trimmed stdout that identify a reviewed CLI build.
/// Exactly one of `expected_stdout` and `accept_any` must be set.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliVersionProbe {
    pub args: Vec<String>,
    /// Exact trimmed stdout of the reviewed build; every run is refused when the installed CLI differs.
    #[serde(default)]
    pub expected_stdout: Option<String>,
    /// Runs any build whose probe exits successfully and reports the observed version as a run warning.
    #[serde(default)]
    pub accept_any: bool,
}

/// Environment inheritance and native state selection for one CLI.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliEnvironment {
    /// Variables copied from the daemon environment when present; `HOME` and `PATH` are required.
    pub inherit: Vec<String>,
    /// Variable that names the native state directory and is always passed as a canonical path.
    pub state_directory_variable: String,
    /// State directory relative to `HOME` when `state_directory_variable` is unset.
    pub default_state_directory: PathBuf,
    /// Daemon variables whose presence rejects the profile, such as provider credential overrides.
    #[serde(default)]
    pub forbidden_prefixes: Vec<String>,
    #[serde(default)]
    pub forbidden_names: Vec<String>,
    /// Fixed variables passed to the CLI, such as switches that disable workspace configuration.
    /// They cannot name `HOME`, `PATH`, the state variable or an inherited variable.
    #[serde(default)]
    pub set: BTreeMap<String, String>,
    /// Variables passed as an absolute path below the native state directory, such as a dedicated empty
    /// configuration directory that keeps the account's own CLI configuration out of runs.
    #[serde(default)]
    pub state_paths: BTreeMap<String, PathBuf>,
}

/// Optional host requirements for the reviewed compatibility record.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliPlatform {
    /// Required `std::env::consts::ARCH` value.
    #[serde(default)]
    pub architecture: Option<String>,
    /// Case-insensitive substrings that must all appear in the kernel release.
    #[serde(default)]
    pub kernel_release_contains: Vec<String>,
}

/// Bounded search for a native transcript whose file name ends with the session ID and suffix.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CliSessionStore {
    /// Directory relative to the native state directory.
    pub directory: PathBuf,
    pub file_suffix: String,
    /// Maximum path depth below `directory`, counting the transcript file itself.
    pub max_depth: usize,
    /// Maximum directory entries inspected; exceeding it rejects the resume as unverifiable.
    pub max_entries: usize,
}

/// Asks the CLI itself whether a native session exists, without reading its private database.
/// Only the two declared outcomes decide presence; every other result makes the session unverifiable.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CliSessionProbe {
    /// Arguments containing `NATIVE_SESSION_TOKEN` exactly once, possibly inside a larger argument.
    pub args: Vec<String>,
    /// JSON pointer into stdout whose string must equal the session ID when the probe exits with 0.
    pub present_id_pointer: String,
    /// Exit code that, together with `missing_stderr_line`, reports a missing session.
    pub missing_exit_code: i32,
    /// Exact stderr line printed for a missing session.
    pub missing_stderr_line: String,
}

/// Executes one managed CLI invocation without exposing credentials to callers.
pub struct CliBackend {
    kind: CliKind,
    program: PathBuf,
    program_identity: Option<ExecutableIdentity>,
    helper_program: Option<PathBuf>,
    helper_identity: Option<ExecutableIdentity>,
    state_realm: String,
    state_directory: Option<crate::workspace::Directory>,
    state_owner_root: Option<PathBuf>,
    environment: Vec<(OsString, OsString)>,
    new_args: Vec<OsString>,
    resume_args: Vec<OsString>,
    version_args: Vec<OsString>,
    native_result_schema: Option<Value>,
    /// `None` only when the validated profile set `accept_any`.
    expected_version: Option<String>,
    forbidden_workspace_entries: Vec<OsString>,
    session_store: Option<CliSessionStore>,
    session_probe: Option<CliSessionProbe>,
    preflight_timeout: Duration,
    limits: ProcessLimits,
}

impl CliBackend {
    /// Builds a profile from a trusted, operator-reviewed CLI definition.
    pub fn new(settings: CliSettings) -> Result<Self, &'static str> {
        if !cfg!(target_os = "linux") || !settings.platform.matches() {
            return Err("unsupported CLI environment");
        }
        validate_invocation(&settings)?;
        if settings.max_stdin_bytes == 0
            || settings.max_stdout_bytes == 0
            || settings.max_stderr_bytes == 0
            || settings.max_line_bytes == 0
            || settings.max_stdin_bytes > 16 * 1024 * 1024
            || settings.max_stdout_bytes > 16 * 1024 * 1024
            || settings.max_stderr_bytes > 16 * 1024 * 1024
            || settings.max_line_bytes > settings.max_stdout_bytes.max(settings.max_stderr_bytes)
            || [
                settings.timeout_ms,
                settings.preflight_timeout_ms,
                settings.signal_grace_ms,
                settings.kill_grace_ms,
                settings.pipe_grace_ms,
            ]
            .contains(&0)
            || [
                settings.timeout_ms,
                settings.preflight_timeout_ms,
                settings.signal_grace_ms,
                settings.kill_grace_ms,
                settings.pipe_grace_ms,
            ]
            .iter()
            .any(|value| *value > 3_600_000)
        {
            return Err("invalid CLI limits");
        }
        let program =
            std::fs::canonicalize(&settings.program).map_err(|_| "invalid CLI executable")?;
        let metadata = std::fs::metadata(&program).map_err(|_| "invalid CLI executable")?;
        if !program.is_absolute() || !metadata.is_file() {
            return Err("invalid CLI executable");
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o111 == 0 {
                return Err("invalid CLI executable");
            }
        }
        let program_identity =
            ExecutableIdentity::inspect(&program).ok_or("invalid CLI executable")?;
        let helper_program =
            std::fs::canonicalize(&settings.helper_program).map_err(|_| "invalid CLI helper")?;
        let helper_identity =
            ExecutableIdentity::inspect(&helper_program).ok_or("invalid CLI helper")?;
        let env_settings = &settings.environment;
        let forbidden = std::env::vars_os().any(|(key, _)| forbidden_override(env_settings, &key));
        if forbidden {
            return Err("unsupported CLI authentication or provider override");
        }
        let state_key = env_settings.state_directory_variable.as_str();
        let mut names: Vec<&str> = env_settings.inherit.iter().map(String::as_str).collect();
        if !names.contains(&state_key) {
            names.push(state_key);
        }
        let mut environment: Vec<_> = names
            .into_iter()
            .filter_map(|name| std::env::var_os(name).map(|value| (OsString::from(name), value)))
            .collect();
        let value = |name: &str| {
            environment
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.clone())
        };
        let home = PathBuf::from(value("HOME").ok_or("HOME is unavailable")?);
        let path = value("PATH").ok_or("CLI environment is unavailable")?;
        if !home.is_absolute() || !absolute_search_path(&path) {
            return Err("CLI environment is unavailable");
        }
        let home = std::fs::canonicalize(home).map_err(|_| "HOME is unavailable")?;
        let state = value(state_key)
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(&env_settings.default_state_directory));
        let state =
            std::fs::canonicalize(state).map_err(|_| "CLI state directory is unavailable")?;
        if !state.is_dir() {
            return Err("CLI state directory is unavailable");
        }
        let state_directory = crate::workspace::Directory::inspect(&state)
            .map_err(|_| "CLI state directory is unavailable")?;
        if let Some((_, value)) = environment.iter_mut().find(|(key, _)| key == "HOME") {
            *value = home.into_os_string();
        }
        if let Some((_, value)) = environment.iter_mut().find(|(key, _)| key == state_key) {
            *value = state.clone().into_os_string();
        } else {
            environment.push((state_key.into(), state.clone().into_os_string()));
        }
        environment.extend(
            env_settings
                .set
                .iter()
                .map(|(key, value)| (OsString::from(key), OsString::from(value))),
        );
        environment.extend(
            env_settings
                .state_paths
                .iter()
                .map(|(key, path)| (OsString::from(key), state.join(path).into_os_string())),
        );
        let state_realm = native_realm(settings.kind, &state_directory);
        let os_args = |args: &[String]| args.iter().map(OsString::from).collect::<Vec<_>>();
        // The helper wrapper adds its parent watch, a separator and the CLI program before the configured arguments.
        let max_args = 6 + settings
            .new_args
            .len()
            .max(settings.resume_args.len())
            .max(settings.version.args.len())
            .max(
                settings
                    .session_probe
                    .as_ref()
                    .map_or(0, |probe| probe.args.len()),
            );
        let max_env = environment.len();
        Ok(Self {
            kind: settings.kind,
            program,
            program_identity: Some(program_identity),
            helper_program: Some(helper_program),
            native_result_schema: None,
            helper_identity: Some(helper_identity),
            state_realm,
            state_directory: Some(state_directory),
            state_owner_root: Some(account_home().ok_or("account home is unavailable")?),
            environment,
            new_args: os_args(&settings.new_args),
            resume_args: os_args(&settings.resume_args),
            version_args: os_args(&settings.version.args),
            expected_version: settings.version.expected_stdout,
            forbidden_workspace_entries: settings
                .forbidden_workspace_entries
                .iter()
                .map(OsString::from)
                .collect(),
            session_store: settings.session_store,
            session_probe: settings.session_probe,
            preflight_timeout: Duration::from_millis(settings.preflight_timeout_ms),
            limits: ProcessLimits {
                max_args,
                max_env,
                max_spec_bytes: MAX_SPEC_BYTES,
                max_stdin_bytes: settings.max_stdin_bytes,
                max_stdout_bytes: settings.max_stdout_bytes,
                max_stderr_bytes: settings.max_stderr_bytes,
                max_line_bytes: settings.max_line_bytes,
                timeout: Duration::from_millis(settings.timeout_ms),
                signal_grace: Duration::from_millis(settings.signal_grace_ms),
                kill_grace: Duration::from_millis(settings.kill_grace_ms),
                pipe_grace: Duration::from_millis(settings.pipe_grace_ms),
            },
        })
    }

    /// Only an operator-provided schema can become a process argument. Never forward request JSON.
    pub(crate) fn enable_native_schema(&mut self, schema: Value) -> Result<(), &'static str> {
        let compatible = |args: &[OsString]| {
            args.iter().any(|a| a == "-p" || a == "--print")
                && args
                    .windows(2)
                    .any(|a| a[0] == "--output-format" && a[1] == "json")
                && !args
                    .iter()
                    .any(|a| a == "--" || a.to_string_lossy().starts_with("--json-schema"))
        };
        if self.kind != CliKind::Claude
            || self.expected_version.is_none()
            || !compatible(&self.new_args)
            || !compatible(&self.resume_args)
            || schema.get("type").and_then(Value::as_str) != Some("object")
            || !crate::validation::valid_schema(&schema)
        {
            return Err("unsupported native result schema");
        }
        let encoded = OsString::from(schema.to_string());
        if encoded.len() > self.limits.max_spec_bytes {
            return Err("native schema too large");
        }
        for args in [&mut self.new_args, &mut self.resume_args] {
            args.extend([OsString::from("--json-schema"), encoded.clone()]);
        }
        self.limits.max_args += 2;
        self.native_result_schema = Some(schema);
        Ok(())
    }

    /// Returns the minimum time needed for bounded process cleanup.
    pub fn cleanup_budget(&self) -> Option<Duration> {
        self.limits
            .signal_grace
            .checked_add(self.limits.kill_grace)?
            .checked_add(self.limits.pipe_grace)
    }

    async fn program_unchanged(&self, cancellation: CancellationToken) -> bool {
        let target = self
            .program_identity
            .clone()
            .map(|identity| (self.program.clone(), identity));
        let helper = self
            .helper_program
            .clone()
            .zip(self.helper_identity.clone());
        tokio::select! {
            _ = cancellation.cancelled() => false,
            result = tokio::task::spawn_blocking(move || target.into_iter().chain(helper).all(|(path, identity)| ExecutableIdentity::inspect(&path).as_ref() == Some(&identity))) => result.unwrap_or(false),
        }
    }

    fn spec(
        &self,
        args: Vec<OsString>,
        cwd: Option<PathBuf>,
        stdin: Vec<u8>,
        mut limits: ProcessLimits,
    ) -> ProcessSpec {
        if cwd.is_none() {
            limits.timeout = limits.timeout.min(self.preflight_timeout);
        }
        let (program, args) = if let Some(helper) = &self.helper_program {
            // The helper stops the CLI when this daemon exits and escalates after the profile's signal grace,
            // because no supervisor is left to do it.
            let mut wrapped = vec![
                OsString::from("--parent"),
                OsString::from(std::process::id().to_string()),
                OsString::from("--stop-grace-ms"),
                OsString::from(self.limits.signal_grace.as_millis().max(1).to_string()),
                OsString::from("--"),
                self.program.as_os_str().to_owned(),
            ];
            wrapped.extend(args);
            (helper.clone(), wrapped)
        } else {
            (self.program.clone(), args)
        };
        ProcessSpec {
            program,
            args,
            cwd,
            env: self.environment.clone(),
            stdin,
            limits,
            stop_signal: StopSignal::Interrupt,
        }
    }

    fn args(&self, session: &SessionRequest) -> Result<Vec<OsString>, BackendError> {
        match session {
            SessionRequest::New => Ok(self.new_args.clone()),
            SessionRequest::Resume(session)
                if session.runtime == self.metadata().runtime
                    && session.state_realm == self.state_realm
                    && self.kind.valid_native_id(&session.native_id) =>
            {
                Ok(self
                    .resume_args
                    .iter()
                    .map(|arg| {
                        if arg == NATIVE_SESSION_TOKEN {
                            OsString::from(&session.native_id)
                        } else {
                            arg.clone()
                        }
                    })
                    .collect())
            }
            SessionRequest::Resume(_) => Err(BackendError::IncompatibleSession),
        }
    }

    fn result(
        &self,
        request: &ExecutionRequest,
        outcome: ExecutionOutcome,
        session: Option<SessionRef>,
        warnings: Vec<ExecutionWarning>,
        cleanup: CleanupState,
        disposition: SessionDisposition,
    ) -> ExecutionResult {
        let metadata = self.metadata();
        let dispatch = if cleanup == CleanupState::Settled
            && disposition == SessionDisposition::NotApplicable
            && session.is_none()
            && !matches!(&outcome, ExecutionOutcome::Succeeded { .. })
        {
            DispatchStatus::ProvenUnstarted
        } else {
            DispatchStatus::StartedOrUnknown
        };
        ExecutionResult {
            run: Run {
                id: request.run_id.clone(),
                metadata: metadata.clone(),
            },
            attempt: Attempt {
                id: request.attempt_id.clone(),
                run_id: request.run_id.clone(),
                metadata: metadata.clone(),
            },
            metadata,
            session,
            warnings,
            warning_observation: WarningObservation::Partial,
            dispatch,
            cleanup,
            session_disposition: disposition,
            outcome,
        }
    }

    pub(crate) fn unpinned(&self) -> bool {
        self.expected_version.is_none()
    }

    pub(crate) fn workspace_allowed(&self, path: &std::path::Path) -> bool {
        no_forbidden_workspace_entries(
            path,
            self.state_directory.as_ref().map(|s| s.path.as_path()),
            &self.forbidden_workspace_entries,
        )
    }

    /// Always return the actual trimmed output, even when it matched a pin.
    pub(crate) async fn probe(
        &self,
        cancellation: CancellationToken,
    ) -> Result<String, &'static str> {
        if let Some(state) = self.state_directory.clone() {
            let unchanged = tokio::select! {
                _ = cancellation.cancelled() => false,
                result = tokio::task::spawn_blocking(move || state.unchanged()) => result.unwrap_or(false),
            };
            if !unchanged {
                return Err("state_directory_changed");
            }
        }
        if !self.program_unchanged(cancellation.clone()).await {
            return Err("executable_changed");
        }
        if let Some(helper) = &self.helper_program {
            let mut spec = self.spec(Vec::new(), None, vec![], self.limits);
            spec.program = helper.clone();
            spec.args = vec!["--version".into()];
            let report = ProcessSupervisor::run(spec, cancellation.clone())
                .await
                .map_err(|_| "helper_probe_failed")?;
            if report.reason == StopReason::Deadline {
                return Err("helper_probe_timeout");
            }
            if report.reason != StopReason::Exited
                || !report.direct_io_settled()
                || report.input != InputCompletion::Complete
                || !report.exit.is_some_and(|exit| exit.code == Some(0))
            {
                return Err("helper_probe_failed");
            }
            if std::str::from_utf8(&report.stdout.bytes)
                .ok()
                .map(str::trim)
                != Some(HELPER_VERSION)
            {
                return Err("helper_version_mismatch");
            }
        }
        let report = ProcessSupervisor::run(
            self.spec(self.version_args.clone(), None, vec![], self.limits),
            cancellation.clone(),
        )
        .await
        .map_err(|_| "cli_probe_failed")?;
        let observed = std::str::from_utf8(&report.stdout.bytes)
            .ok()
            .map(str::trim)
            .filter(|version| !version.is_empty());
        let accepted = match (&self.expected_version, observed) {
            (Some(expected), Some(observed)) => observed == expected,
            (None, Some(observed)) => {
                observed.len() <= MAX_UNPINNED_VERSION_BYTES
                    && observed
                        .bytes()
                        .all(|byte| byte.is_ascii_graphic() || byte == b' ')
            }
            (_, None) => false,
        };
        if !self.program_unchanged(cancellation).await {
            return Err("executable_changed");
        }
        if report.reason == StopReason::Deadline {
            return Err("cli_probe_timeout");
        }
        if report.reason != StopReason::Exited
            || !report.direct_io_settled()
            || report.input != InputCompletion::Complete
            || !report.exit.is_some_and(|exit| exit.code == Some(0))
        {
            return Err("cli_probe_failed");
        }
        observed
            .filter(|_| accepted)
            .map(str::to_owned)
            .ok_or("cli_version_mismatch")
    }

    /// Decides whether a native session exists before launch through the transcript store or the probe command.
    /// `None` means the run was cancelled; `Err` means presence could not be decided.
    async fn session_exists(
        &self,
        native_id: &str,
        workspace: &crate::core::WorkingDirectory,
        cancellation: &CancellationToken,
    ) -> Option<Result<bool, ()>> {
        if let (Some(store), Some(state)) = (
            self.session_store.clone(),
            self.state_directory
                .as_ref()
                .map(|state| state.path.clone()),
        ) {
            let id = native_id.to_owned();
            return tokio::select! {
                _ = cancellation.cancelled() => None,
                result = tokio::task::spawn_blocking(move || native_session_present(&store, &state, &id)) => Some(result.unwrap_or(Err(()))),
            };
        }
        let Some(probe) = self.session_probe.as_ref() else {
            return Some(Err(()));
        };
        let directory = workspace.clone();
        let opened = tokio::task::spawn_blocking(move || open_pinned_directory(&directory))
            .await
            .ok()
            .and_then(Result::ok);
        if cancellation.is_cancelled() {
            return None;
        }
        let Some(opened) = opened else {
            return Some(Err(()));
        };
        let args = probe
            .args
            .iter()
            .map(|arg| OsString::from(arg.replace(NATIVE_SESSION_TOKEN, native_id)))
            .collect();
        let mut limits = self.limits;
        limits.timeout = limits.timeout.min(self.preflight_timeout);
        let report = ProcessSupervisor::run_with_start_observer(
            self.spec(args, Some(workspace.path.clone()), vec![], limits),
            cancellation.clone(),
            None,
            None,
            Some(opened),
        )
        .await;
        if cancellation.is_cancelled() {
            return None;
        }
        let Ok(report) = report else {
            return Some(Err(()));
        };
        if report.reason != StopReason::Exited
            || !report.direct_io_settled()
            || report.input != InputCompletion::Complete
        {
            return Some(Err(()));
        }
        let code = report.exit.as_ref().and_then(|exit| exit.code);
        if code == Some(0) {
            let reported = crate::validation::parse_unique_json(&report.stdout.bytes)
                .ok()
                .and_then(|value| {
                    value
                        .pointer(&probe.present_id_pointer)
                        .and_then(Value::as_str)
                        .map(|found| found == native_id)
                });
            return Some(if reported == Some(true) {
                Ok(true)
            } else {
                Err(())
            });
        }
        let missing = code == Some(probe.missing_exit_code)
            && report
                .stderr
                .bytes
                .split(|byte| *byte == b'\n')
                .any(|line| line == probe.missing_stderr_line.as_bytes());
        Some(if missing { Ok(false) } else { Err(()) })
    }

    async fn run(
        &self,
        request: ExecutionRequest,
        events: EventSink,
        cancellation: CancellationToken,
        observations: crate::observations::Observations,
    ) -> ExecutionResult {
        let fail = |code: &str, cleanup, disposition, session| {
            self.result(
                &request,
                ExecutionOutcome::Failed(BackendError::ExecutionFailed {
                    code: code.into(),
                    message: "CLI execution did not produce a complete result".into(),
                }),
                session,
                vec![],
                cleanup,
                disposition,
            )
        };
        let Some(directory) = request
            .working_directory
            .clone()
            .filter(|directory| directory.path.is_absolute())
        else {
            return fail(
                "workspace_unavailable",
                CleanupState::Settled,
                SessionDisposition::NotApplicable,
                None,
            );
        };
        let args = match self.args(&request.session) {
            Ok(args) => args,
            Err(error) => {
                return self.result(
                    &request,
                    ExecutionOutcome::Failed(error),
                    None,
                    vec![],
                    CleanupState::Settled,
                    SessionDisposition::NotApplicable,
                );
            }
        };
        if cancellation.is_cancelled() {
            return self.result(
                &request,
                ExecutionOutcome::Cancelled,
                None,
                vec![],
                CleanupState::Settled,
                SessionDisposition::NotApplicable,
            );
        }
        if request.prompt.len() > self.limits.max_stdin_bytes {
            return fail(
                "cli_input_invalid",
                CleanupState::Settled,
                SessionDisposition::NotApplicable,
                None,
            );
        }
        observations.usage(crate::observations::Usage::unavailable());
        let observed_version = match self.probe(cancellation.clone()).await {
            Ok(observed) => {
                observations.cli(&observed, !self.unpinned());
                observed
            }
            Err(_) if cancellation.is_cancelled() => {
                return self.result(
                    &request,
                    ExecutionOutcome::Cancelled,
                    None,
                    vec![],
                    CleanupState::Settled,
                    SessionDisposition::NotApplicable,
                );
            }
            Err(_) => {
                return fail(
                    "backend_compatibility_unavailable",
                    CleanupState::Settled,
                    SessionDisposition::NotApplicable,
                    None,
                );
            }
        };
        let reviewed_mode = self.version_args == ["--version"]
            && super::usage::reviewed_mode(
                self.kind,
                &args,
                matches!(request.session, SessionRequest::Resume(_)),
                self.native_result_schema.is_some(),
            );
        let directory_path = directory.path.clone();
        let workspace = directory.clone();
        // A cancelled select would detach the filesystem task and report settled cleanup too early.
        let opened = tokio::task::spawn_blocking(move || open_pinned_directory(&directory))
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|_| !cancellation.is_cancelled());
        let Some(opened) = opened else {
            return fail(
                "workspace_unavailable",
                CleanupState::Settled,
                SessionDisposition::NotApplicable,
                None,
            );
        };
        if !self.forbidden_workspace_entries.is_empty() {
            let path = directory_path.clone();
            let state = self
                .state_directory
                .as_ref()
                .map(|directory| directory.path.clone());
            let entries = self.forbidden_workspace_entries.clone();
            let safe = tokio::task::spawn_blocking(move || {
                no_forbidden_workspace_entries(&path, state.as_deref(), &entries)
            })
            .await
            .unwrap_or(false)
                && !cancellation.is_cancelled();
            if !safe {
                return fail(
                    "unsupported_workspace_configuration",
                    CleanupState::Settled,
                    SessionDisposition::NotApplicable,
                    None,
                );
            }
        }
        if !self.program_unchanged(cancellation.clone()).await {
            return fail(
                "backend_compatibility_unavailable",
                CleanupState::Settled,
                SessionDisposition::NotApplicable,
                None,
            );
        }
        // A resume never becomes a new conversation: a missing session is rejected before launch.
        if let SessionRequest::Resume(session) = &request.session
            && (self.session_store.is_some() || self.session_probe.is_some())
        {
            match self
                .session_exists(&session.native_id, &workspace, &cancellation)
                .await
            {
                None => {
                    return self.result(
                        &request,
                        ExecutionOutcome::Cancelled,
                        None,
                        vec![],
                        CleanupState::Settled,
                        SessionDisposition::NotApplicable,
                    );
                }
                Some(Ok(true)) => {}
                Some(Ok(false)) => {
                    return fail(
                        "native_session_missing",
                        CleanupState::Settled,
                        SessionDisposition::NotApplicable,
                        None,
                    );
                }
                Some(Err(())) => {
                    return fail(
                        "native_session_unverifiable",
                        CleanupState::Settled,
                        SessionDisposition::NotApplicable,
                        None,
                    );
                }
            }
        }
        let metadata = self.metadata();
        // A profile that names a new session up front lets the service bind it before the CLI starts,
        // so an interrupted new session never becomes an unidentified one.
        let preassigned = if matches!(request.session, SessionRequest::New)
            && self.new_args.iter().any(|arg| arg == NATIVE_SESSION_TOKEN)
        {
            // An existing session with this ID would make the new run continue someone else's conversation.
            // Profile validation requires a store or probe with the token; a backend built without one keeps the ID unchecked.
            let verifiable = self.session_store.is_some() || self.session_probe.is_some();
            let mut chosen = None;
            for _ in 0..3 {
                let Ok(id) = fresh_native_id(self.kind) else {
                    break;
                };
                let exists = if verifiable {
                    self.session_exists(&id, &workspace, &cancellation).await
                } else {
                    Some(Ok(false))
                };
                match exists {
                    None => {
                        return self.result(
                            &request,
                            ExecutionOutcome::Cancelled,
                            None,
                            vec![],
                            CleanupState::Settled,
                            SessionDisposition::NotApplicable,
                        );
                    }
                    Some(Ok(false)) => {
                        chosen = Some(id);
                        break;
                    }
                    Some(Ok(true)) => {}
                    Some(Err(())) => break,
                }
            }
            match chosen {
                Some(id) => Some(id),
                None => {
                    return fail(
                        "native_session_unverifiable",
                        CleanupState::Settled,
                        SessionDisposition::NotApplicable,
                        None,
                    );
                }
            }
        } else {
            None
        };
        let args: Vec<OsString> = match &preassigned {
            Some(id) => args
                .into_iter()
                .map(|arg| {
                    if arg == NATIVE_SESSION_TOKEN {
                        OsString::from(id)
                    } else {
                        arg
                    }
                })
                .collect(),
            None => args,
        };
        let emit = |kind| {
            events(ExecutionEvent {
                run_id: request.run_id.clone(),
                attempt_id: request.attempt_id.clone(),
                metadata: metadata.clone(),
                kind,
            })
        };
        let known = match &request.session {
            SessionRequest::New => preassigned.map(|native_id| SessionRef {
                runtime: metadata.runtime.clone(),
                state_realm: self.state_realm.clone(),
                native_id,
            }),
            SessionRequest::Resume(session) => Some(session.clone()),
        };
        let start_observer: ProcessStartObserver = {
            let events = Arc::clone(&events);
            let metadata = metadata.clone();
            let run_id = request.run_id.clone();
            let attempt_id = request.attempt_id.clone();
            let known = known.clone();
            let cancellation = cancellation.clone();
            Arc::new(move |identity: crate::process::ProcessIdentity| {
                let send = |kind| {
                    events(ExecutionEvent {
                        run_id: run_id.clone(),
                        attempt_id: attempt_id.clone(),
                        metadata: metadata.clone(),
                        kind,
                    })
                };
                // The start token is read while the process is known to run; without it the release relies on the workspace check.
                let process = crate::process::process_start_token(identity.pid).map(|start| {
                    crate::core::ProcessRecord {
                        pid: identity.pid,
                        start,
                    }
                });
                if send(ExecutionEventKind::Started).is_err()
                    || known.as_ref().is_some_and(|session| {
                        send(ExecutionEventKind::SessionObserved(session.clone())).is_err()
                    })
                    || process.is_some_and(|record| {
                        send(ExecutionEventKind::ProcessStarted(record)).is_err()
                    })
                {
                    cancellation.cancel();
                }
            })
        };
        let stream = Arc::new(Mutex::new(StreamSession {
            bytes: Vec::new(),
            stderr_bytes: Vec::new(),
            child_started: false,
            child_exited: false,
            descendants_reaped: false,
            session: known.clone(),
            emitted: known.is_some(),
            thread_seen: false,
            turn_started: false,
            terminal_seen: false,
        }));
        let observer: Option<ProcessObserver> = {
            let observations = observations.clone();
            let stream = Arc::clone(&stream);
            let events = Arc::clone(&events);
            let metadata = metadata.clone();
            let run_id = request.run_id.clone();
            let attempt_id = request.attempt_id.clone();
            let realm = self.state_realm.clone();
            let runtime = metadata.runtime.clone();
            let cli_kind = self.kind;
            let has_helper = self.helper_program.is_some();
            Some(Arc::new(move |kind, bytes| {
                let mut state = stream.lock().map_err(|_| ObserverError)?;
                if kind == OutputStream::Stderr {
                    if !has_helper {
                        return Ok(());
                    }
                    state.stderr_bytes.extend_from_slice(bytes);
                    while let Some(end) = state.stderr_bytes.iter().position(|byte| *byte == b'\n')
                    {
                        let line: Vec<_> = state.stderr_bytes.drain(..=end).collect();
                        let message = if line == b"\x1eagent-runner:child-started\n"
                            && !state.child_started
                        {
                            state.child_started = true;
                            observations.started();
                            Some("cli_child_started")
                        } else if line == b"\x1eagent-runner:child-exited\n"
                            && state.child_started
                            && !state.child_exited
                        {
                            state.child_exited = true;
                            observations.exited();
                            Some("cli_child_exited")
                        } else if line == b"\x1eagent-runner:descendants-reaped\n"
                            && state.child_exited
                            && !state.descendants_reaped
                        {
                            // Recorded without an event: it only becomes cleanup evidence once the helper exits by itself.
                            state.descendants_reaped = true;
                            None
                        } else {
                            None
                        };
                        if let Some(message) = message {
                            events(ExecutionEvent {
                                run_id: run_id.clone(),
                                attempt_id: attempt_id.clone(),
                                metadata: metadata.clone(),
                                kind: ExecutionEventKind::Progress {
                                    message: message.into(),
                                },
                            })
                            .map_err(|_| ObserverError)?;
                        }
                    }
                    return Ok(());
                }
                if cli_kind != CliKind::Codex {
                    return Ok(());
                }
                state.bytes.extend_from_slice(bytes);
                while let Some(end) = state.bytes.iter().position(|byte| *byte == b'\n') {
                    let line: Vec<_> = state.bytes.drain(..=end).collect();
                    if line.iter().all(u8::is_ascii_whitespace) {
                        continue;
                    }
                    let event =
                        crate::validation::parse_unique_json(&line).map_err(|_| ObserverError)?;
                    let event_type = event
                        .get("type")
                        .and_then(Value::as_str)
                        .ok_or(ObserverError)?;
                    if state.terminal_seen {
                        return Err(ObserverError);
                    }
                    if event_type == "thread.started" {
                        if state.thread_seen || state.turn_started {
                            return Err(ObserverError);
                        }
                        state.thread_seen = true;
                        let id = event
                            .get("thread_id")
                            .and_then(Value::as_str)
                            .filter(|id| CliKind::Codex.valid_native_id(id))
                            .ok_or(ObserverError)?;
                        if state
                            .session
                            .as_ref()
                            .is_some_and(|session| session.native_id != id)
                        {
                            return Err(ObserverError);
                        }
                        let session = SessionRef {
                            runtime: runtime.clone(),
                            state_realm: realm.clone(),
                            native_id: id.into(),
                        };
                        state.session = Some(session.clone());
                        if !state.emitted {
                            events(ExecutionEvent {
                                run_id: run_id.clone(),
                                attempt_id: attempt_id.clone(),
                                metadata: metadata.clone(),
                                kind: ExecutionEventKind::SessionObserved(session),
                            })
                            .map_err(|_| ObserverError)?;
                            state.emitted = true;
                        }
                    } else if event_type == "turn.started" {
                        if !state.thread_seen || state.turn_started {
                            return Err(ObserverError);
                        }
                        state.turn_started = true;
                    } else if event_type == "turn.completed" || event_type == "turn.failed" {
                        if !state.turn_started {
                            return Err(ObserverError);
                        }
                        state.terminal_seen = true;
                    }
                }
                Ok(())
            }))
        };
        let report = ProcessSupervisor::run_with_start_observer(
            self.spec(
                args,
                Some(directory_path),
                request.prompt.as_bytes().to_vec(),
                self.limits,
            ),
            cancellation.clone(),
            observer,
            Some(start_observer),
            Some(opened),
        )
        .await;
        let (mut session, reaped) = stream
            .lock()
            .map(|state| (state.session.clone(), state.descendants_reaped))
            .unwrap_or((None, false));
        let report = match report {
            Ok(report) => report,
            Err(_) => {
                return fail(
                    "cli_start_failed",
                    CleanupState::Uncertain,
                    SessionDisposition::Uncertain,
                    session,
                );
            }
        };
        if reaped
            && report.direct_io_settled()
            && report.exit.is_some_and(|exit| exit.signal.is_none())
        {
            observations.settled();
        }
        if let Some(session) = session.as_ref()
            && reviewed_mode
            && self.kind.valid_native_id(&session.native_id)
        {
            observations.usage(super::usage::collect(
                self.kind,
                &observed_version,
                &report.stdout.bytes,
                &session.native_id,
            ));
        }
        let with_version = |mut warnings: Vec<ExecutionWarning>| {
            if self.unpinned() {
                warnings.push(ExecutionWarning {
                    code: "cli_version_unpinned".into(),
                    message: format!(
                        "The profile accepts any CLI version; observed `{observed_version}`"
                    ),
                });
            }
            warnings
        };
        let observed_warnings = with_version(observed_warnings(self.kind, &report.stdout.bytes));
        // The helper exits by itself only after waitpid reports no remaining child, so its own exit after the
        // reaped marker proves that no process from this run's tree is left. This holds after a cancellation too:
        // the helper outlives interrupt and terminate signals, and a forced kill would show as its exit signal.
        let process_cleanup = if reaped
            && report.direct_io_settled()
            && report.exit.is_some_and(|exit| exit.signal.is_none())
        {
            CleanupState::Settled
        } else {
            CleanupState::Uncertain
        };
        let fail_observed = |code: &str, session| {
            self.result(
                &request,
                ExecutionOutcome::Failed(BackendError::ExecutionFailed {
                    code: code.into(),
                    message: "CLI execution did not produce a complete result".into(),
                }),
                session,
                observed_warnings.clone(),
                process_cleanup,
                SessionDisposition::Uncertain,
            )
        };
        if cancellation.is_cancelled() || report.reason == StopReason::Cancelled {
            return self.result(
                &request,
                ExecutionOutcome::Cancelled,
                session,
                observed_warnings,
                process_cleanup,
                SessionDisposition::Uncertain,
            );
        }
        if report.reason != StopReason::Exited
            || !report.direct_io_settled()
            || report.input != InputCompletion::Complete
            || !report.exit.is_some_and(|exit| exit.code == Some(0))
        {
            return fail_observed("cli_execution_failed", session);
        }
        let decoded = match self.kind {
            CliKind::Codex => decode_codex(&report.stdout.bytes),
            CliKind::Claude => {
                decode_claude(&report.stdout.bytes, self.native_result_schema.is_some())
            }
            CliKind::OpenCode => decode_opencode(&report.stdout.bytes),
        };
        let decoded = match decoded {
            Ok(decoded) => decoded,
            Err(code) => {
                return fail_observed(code, session);
            }
        };
        if session
            .as_ref()
            .is_some_and(|existing| existing.native_id != decoded.native_id)
        {
            return fail_observed("session_identity_mismatch", session);
        }
        if session.is_none() {
            let observed = SessionRef {
                runtime: metadata.runtime.clone(),
                state_realm: self.state_realm.clone(),
                native_id: decoded.native_id,
            };
            if emit(ExecutionEventKind::SessionObserved(observed.clone())).is_err() {
                return fail_observed("event_sink_unavailable", None);
            }
            session = Some(observed);
        }
        self.result(
            &request,
            ExecutionOutcome::Succeeded {
                output: decoded.output,
            },
            session,
            with_version(decoded.warnings),
            CleanupState::Settled,
            SessionDisposition::Reusable,
        )
    }
}

impl ExecutionBackend for CliBackend {
    fn metadata(&self) -> ExecutionMetadata {
        ExecutionMetadata {
            runtime: self.kind.runtime().into(),
            synthetic: false,
            scenario: None,
        }
    }
    fn state_realm(&self) -> &str {
        &self.state_realm
    }
    fn state_directory(&self) -> Option<&std::path::Path> {
        self.state_directory
            .as_ref()
            .map(|state| state.path.as_path())
    }
    fn state_owner_root(&self) -> Option<&std::path::Path> {
        self.state_owner_root.as_deref()
    }
    fn independent_new_sessions(&self) -> bool {
        true
    }
    fn requires_workspace(&self) -> bool {
        true
    }
    fn native_result_schema(&self) -> Option<&Value> {
        self.native_result_schema.as_ref()
    }
    fn minimum_events(&self) -> usize {
        6
    }
    fn cleanup_budget(&self) -> Option<Duration> {
        CliBackend::cleanup_budget(self)
    }
    fn preflight<'a>(
        &'a self,
        cancellation: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<(), BackendError>> + Send + 'a>> {
        Box::pin(async move {
            self.probe(cancellation).await.map(|_| ()).map_err(|code| {
                BackendError::ExecutionFailed {
                    code: code.into(),
                    message: "CLI preflight failed".into(),
                }
            })
        })
    }
    fn execute_observed<'a>(
        &'a self,
        request: ExecutionRequest,
        events: EventSink,
        cancellation: CancellationToken,
        observations: crate::observations::Observations,
    ) -> Pin<Box<dyn Future<Output = ExecutionResult> + Send + 'a>> {
        Box::pin(self.run(request, events, cancellation, observations))
    }
    fn execute<'a>(
        &'a self,
        request: ExecutionRequest,
        events: EventSink,
        cancellation: CancellationToken,
    ) -> Pin<Box<dyn Future<Output = ExecutionResult> + Send + 'a>> {
        Box::pin(self.run(request, events, cancellation, Default::default()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExecutableIdentity {
    device: u64,
    inode: u64,
    size: u64,
    modified: i64,
    modified_nsec: i64,
    changed: i64,
    changed_nsec: i64,
}
impl ExecutableIdentity {
    fn inspect(path: &std::path::Path) -> Option<Self> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = path;
            None
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata = std::fs::metadata(path).ok()?;
            if !metadata.is_file() || metadata.mode() & 0o111 == 0 {
                return None;
            }
            Some(Self {
                device: metadata.dev(),
                inode: metadata.ino(),
                size: metadata.size(),
                modified: metadata.mtime(),
                modified_nsec: metadata.mtime_nsec(),
                changed: metadata.ctime(),
                changed_nsec: metadata.ctime_nsec(),
            })
        }
    }
}

struct StreamSession {
    bytes: Vec<u8>,
    stderr_bytes: Vec<u8>,
    child_started: bool,
    child_exited: bool,
    /// The helper reported that no descendant remained in its subreaper tree.
    descendants_reaped: bool,
    session: Option<SessionRef>,
    emitted: bool,
    thread_seen: bool,
    turn_started: bool,
    terminal_seen: bool,
}
struct Decoded {
    native_id: String,
    output: String,
    warnings: Vec<ExecutionWarning>,
}

fn native_realm(kind: CliKind, state: &crate::workspace::Directory) -> String {
    format!("{}:{:x}:{:x}", kind.runtime(), state.device, state.inode)
}

fn account_home() -> Option<PathBuf> {
    #[cfg(target_os = "linux")]
    {
        use std::{ffi::CStr, os::unix::ffi::OsStringExt};
        let mut entry = std::mem::MaybeUninit::<libc::passwd>::zeroed();
        let mut buffer = vec![0_u8; 16 * 1024];
        let mut result = std::ptr::null_mut();
        // SAFETY: The passwd record, result pointer, and backing buffer remain valid during getpwuid_r.
        let status = unsafe {
            libc::getpwuid_r(
                libc::geteuid(),
                entry.as_mut_ptr(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                &mut result,
            )
        };
        if status != 0 || result.is_null() {
            return None;
        }
        // SAFETY: A successful getpwuid_r result points into the live record and backing buffer.
        let directory = unsafe { (*result).pw_dir };
        if directory.is_null() {
            return None;
        }
        // SAFETY: A non-null pw_dir returned by getpwuid_r is NUL-terminated in the backing buffer.
        let raw = unsafe { CStr::from_ptr(directory) }.to_bytes().to_vec();
        let home = PathBuf::from(OsString::from_vec(raw));
        if !home.is_absolute() {
            return None;
        }
        std::fs::canonicalize(home)
            .ok()
            .filter(|path| path.is_dir())
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

impl CliPlatform {
    fn matches(&self) -> bool {
        if self
            .architecture
            .as_deref()
            .is_some_and(|architecture| architecture != std::env::consts::ARCH)
        {
            return false;
        }
        if self.kernel_release_contains.is_empty() {
            return true;
        }
        std::fs::read_to_string("/proc/sys/kernel/osrelease").is_ok_and(|release| {
            let release = release.to_ascii_lowercase();
            self.kernel_release_contains
                .iter()
                .all(|needle| release.contains(&needle.to_ascii_lowercase()))
        })
    }
}

fn validate_invocation(settings: &CliSettings) -> Result<(), &'static str> {
    let valid_arg = |arg: &String| !arg.is_empty() && !arg.contains('\0');
    let token_count = |args: &[String]| {
        args.iter()
            .filter(|arg| *arg == NATIVE_SESSION_TOKEN)
            .count()
    };
    let env = &settings.environment;
    let valid_name =
        |name: &String| !name.is_empty() && !name.contains('=') && !name.contains('\0');
    let label = settings.compatibility.as_str();
    if label.is_empty()
        || label.len() > 128
        || !label.bytes().all(|byte| byte.is_ascii_graphic())
        || settings.version.args.is_empty()
        || match (
            &settings.version.expected_stdout,
            settings.version.accept_any,
        ) {
            (Some(expected), false) => expected.trim().is_empty(),
            (None, true) => false,
            _ => true,
        }
        || !settings.version.args.iter().all(valid_arg)
        || !settings.new_args.iter().all(valid_arg)
        || !settings.resume_args.iter().all(valid_arg)
        || token_count(&settings.new_args) > 1
        || (token_count(&settings.new_args) == 1
            && settings.session_store.is_none()
            && settings.session_probe.is_none())
        || token_count(&settings.version.args) != 0
        || token_count(&settings.resume_args) != 1
    {
        return Err("invalid CLI invocation");
    }
    if !env.inherit.iter().any(|name| name == "HOME")
        || !env.inherit.iter().any(|name| name == "PATH")
        || !env.inherit.iter().all(valid_name)
        || !valid_name(&env.state_directory_variable)
        || env.default_state_directory.as_os_str().is_empty()
        || !relative_without_parent(&env.default_state_directory)
        || !env.forbidden_prefixes.iter().all(valid_name)
        || !env.forbidden_names.iter().all(valid_name)
        || !env.set.iter().all(|(name, value)| {
            valid_name(name)
                && !value.contains('\0')
                && name != "HOME"
                && name != "PATH"
                && *name != env.state_directory_variable
                && !env.inherit.contains(name)
        })
        || !env.state_paths.iter().all(|(name, path)| {
            valid_name(name)
                && name != "HOME"
                && name != "PATH"
                && *name != env.state_directory_variable
                && !env.inherit.contains(name)
                && !env.set.contains_key(name)
                && !path.as_os_str().is_empty()
                && !path.as_os_str().as_encoded_bytes().contains(&0)
                && relative_without_parent(path)
        })
    {
        return Err("invalid CLI environment");
    }
    if !settings
        .forbidden_workspace_entries
        .iter()
        .all(|name| valid_name(name) && !name.contains('/') && name != "." && name != "..")
    {
        return Err("invalid CLI workspace guard");
    }
    if let Some(store) = &settings.session_store
        && (!relative_without_parent(&store.directory)
            || store.file_suffix.is_empty()
            || store.file_suffix.contains('/')
            || store.max_depth == 0
            || store.max_entries == 0)
    {
        return Err("invalid CLI session store");
    }
    if let Some(probe) = &settings.session_probe
        && (settings.session_store.is_some()
            || probe.args.is_empty()
            || !probe.args.iter().all(valid_arg)
            || probe
                .args
                .iter()
                .map(|arg| arg.matches(NATIVE_SESSION_TOKEN).count())
                .sum::<usize>()
                != 1
            || !probe.present_id_pointer.starts_with('/')
            || !(1..=255).contains(&probe.missing_exit_code)
            || probe.missing_stderr_line.is_empty()
            || probe.missing_stderr_line.contains(['\n', '\0']))
    {
        return Err("invalid CLI session probe");
    }
    Ok(())
}

fn relative_without_parent(path: &std::path::Path) -> bool {
    path.components().all(|component| {
        matches!(
            component,
            std::path::Component::Normal(_) | std::path::Component::CurDir
        )
    })
}

fn no_forbidden_workspace_entries(
    workspace: &std::path::Path,
    global_state: Option<&std::path::Path>,
    entries: &[OsString],
) -> bool {
    workspace.ancestors().all(|ancestor| {
        entries.iter().all(|name| {
            let candidate = ancestor.join(name);
            if global_state == Some(candidate.as_path()) {
                return true;
            }
            matches!(std::fs::symlink_metadata(candidate), Err(error) if error.kind() == std::io::ErrorKind::NotFound)
        })
    })
}

/// Searches the native store without following symlinks; `Err` means presence could not be decided.
fn native_session_present(
    store: &CliSessionStore,
    state: &std::path::Path,
    native_id: &str,
) -> Result<bool, ()> {
    let wanted = format!("{native_id}{}", store.file_suffix);
    let root = state.join(&store.directory);
    match std::fs::symlink_metadata(&root) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Err(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(()),
    }
    let mut pending = vec![(root, 1_usize)];
    let mut inspected = 0_usize;
    while let Some((directory, depth)) = pending.pop() {
        for entry in std::fs::read_dir(&directory).map_err(|_| ())? {
            inspected += 1;
            if inspected > store.max_entries {
                return Err(());
            }
            let entry = entry.map_err(|_| ())?;
            let kind = entry.file_type().map_err(|_| ())?;
            let name = entry.file_name();
            if kind.is_file() {
                let Some(name) = name.to_str() else { continue };
                // The ID must be the whole stem or follow a separator, never a longer identifier.
                if let Some(prefix) = name.strip_suffix(wanted.as_str())
                    && (prefix.is_empty() || prefix.ends_with(['-', '_', '.']))
                {
                    return Ok(true);
                }
            } else if kind.is_dir() && depth < store.max_depth {
                pending.push((entry.path(), depth + 1));
            }
        }
    }
    Ok(false)
}

fn absolute_search_path(path: &std::ffi::OsStr) -> bool {
    std::env::split_paths(path).all(|entry| entry.is_absolute())
}

fn forbidden_override(environment: &CliEnvironment, key: &std::ffi::OsStr) -> bool {
    let Some(name) = key.to_str() else {
        return true;
    };
    environment
        .forbidden_prefixes
        .iter()
        .any(|prefix| name.starts_with(prefix.as_str()))
        || environment
            .forbidden_names
            .iter()
            .any(|forbidden| forbidden == name)
}

fn open_pinned_directory(directory: &crate::core::WorkingDirectory) -> Result<std::fs::File, ()> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = directory;
        Err(())
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::{
            fd::AsRawFd,
            unix::fs::{MetadataExt, OpenOptionsExt},
        };
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&directory.path)
            .map_err(|_| ())?;
        let metadata = file.metadata().map_err(|_| ())?;
        if !metadata.is_dir()
            || metadata.dev() != directory.device
            || metadata.ino() != directory.inode
        {
            return Err(());
        }
        if file.as_raw_fd() <= 2 {
            let fd = rustix::io::fcntl_dupfd_cloexec(&file, 3).map_err(|_| ())?;
            Ok(std::fs::File::from(fd))
        } else {
            Ok(file)
        }
    }
}

/// Base62 alphabet of the random part of an OpenCode session ID.
const OPENCODE_ID_ALPHABET: &[u8] =
    b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Generates a random native session ID in the shape `kind` reports; the caller checks that it names no session.
fn fresh_native_id(kind: CliKind) -> Result<String, ()> {
    use std::io::Read;
    let mut bytes = [0_u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| ())?;
    let id = match kind {
        CliKind::Codex | CliKind::Claude => {
            bytes[6] = (bytes[6] & 0x0f) | 0x40;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            let hex: String = bytes[..16]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            format!(
                "{}-{}-{}-{}-{}",
                &hex[0..8],
                &hex[8..12],
                &hex[12..16],
                &hex[16..20],
                &hex[20..32]
            )
        }
        // OpenCode IDs are `ses_`, 12 hex digits and 14 base62 characters.
        CliKind::OpenCode => {
            let hex: String = bytes[..6]
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let tail: String = bytes[6..20]
                .iter()
                .map(|byte| {
                    OPENCODE_ID_ALPHABET[usize::from(*byte) % OPENCODE_ID_ALPHABET.len()] as char
                })
                .collect();
            format!("ses_{hex}{tail}")
        }
    };
    if kind.valid_native_id(&id) {
        Ok(id)
    } else {
        Err(())
    }
}

fn valid_opencode_id(id: &str) -> bool {
    id.len() == 30
        && id
            .strip_prefix("ses_")
            .is_some_and(|rest| rest.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

fn valid_uuid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
}

fn warning(code: &str) -> ExecutionWarning {
    ExecutionWarning {
        code: code.into(),
        message: "A non-fatal CLI warning was observed".into(),
    }
}

fn observed_warnings(kind: CliKind, bytes: &[u8]) -> Vec<ExecutionWarning> {
    let has_warning = match kind {
        CliKind::Codex => bytes
            .split_inclusive(|byte| *byte == b'\n')
            .filter(|line| line.ends_with(b"\n"))
            .filter_map(|line| crate::validation::parse_unique_json(line).ok())
            .filter(|value| value.get("type").and_then(Value::as_str) == Some("item.completed"))
            .filter_map(|value| value.get("item").cloned())
            .any(|item| {
                item.get("status").and_then(Value::as_str) == Some("failed")
                    || item
                        .get("exit_code")
                        .and_then(Value::as_i64)
                        .is_some_and(|code| code != 0)
            }),
        CliKind::Claude => crate::validation::parse_unique_json(bytes)
            .ok()
            .and_then(|value| {
                value
                    .get("permission_denials")
                    .and_then(Value::as_array)
                    .map(|denials| !denials.is_empty())
            })
            .unwrap_or(false),
        CliKind::OpenCode => bytes
            .split_inclusive(|byte| *byte == b'\n')
            .filter(|line| line.ends_with(b"\n"))
            .filter_map(|line| crate::validation::parse_unique_json(line).ok())
            .any(|event| opencode_tool_failed(&event)),
    };
    if has_warning {
        vec![warning(match kind {
            CliKind::Codex | CliKind::OpenCode => "tool_error",
            CliKind::Claude => "permission_denied",
        })]
    } else {
        vec![]
    }
}

fn decode_codex(bytes: &[u8]) -> Result<Decoded, &'static str> {
    let mut native = None;
    let mut started = false;
    let mut completed = false;
    let mut output = None;
    let mut tool_error = false;
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
    {
        let event = crate::validation::parse_unique_json(line).map_err(|_| "invalid_cli_output")?;
        match event
            .get("type")
            .and_then(Value::as_str)
            .ok_or("invalid_cli_output")?
        {
            "thread.started" if !started && native.is_none() => {
                let id = event
                    .get("thread_id")
                    .and_then(Value::as_str)
                    .filter(|id| valid_uuid(id))
                    .ok_or("invalid_cli_output")?;
                native = Some(id.to_owned());
            }
            "turn.started" if native.is_some() && !started && !completed => started = true,
            "turn.completed" if started && !completed => completed = true,
            "turn.failed" => return Err("cli_turn_failed"),
            "item.completed" if started && !completed => {
                let item = event
                    .get("item")
                    .and_then(Value::as_object)
                    .ok_or("invalid_cli_output")?;
                if item.get("type").and_then(Value::as_str) == Some("agent_message") {
                    output = Some(
                        item.get("text")
                            .and_then(Value::as_str)
                            .ok_or("invalid_cli_output")?
                            .to_owned(),
                    );
                }
                if item.get("status").and_then(Value::as_str) == Some("failed")
                    || item
                        .get("exit_code")
                        .and_then(Value::as_i64)
                        .is_some_and(|code| code != 0)
                {
                    tool_error = true;
                }
            }
            "item.started" | "item.updated" if started && !completed => {}
            "error" => return Err("cli_reported_error"),
            _ => return Err("invalid_cli_output"),
        }
    }
    if !started || !completed {
        return Err("incomplete_result");
    }
    Ok(Decoded {
        native_id: native.ok_or("incomplete_result")?,
        output: output.ok_or("incomplete_result")?,
        warnings: if tool_error {
            vec![warning("tool_error")]
        } else {
            vec![]
        },
    })
}

fn decode_claude(bytes: &[u8], native: bool) -> Result<Decoded, &'static str> {
    let value = crate::validation::parse_unique_json(bytes).map_err(|_| "invalid_cli_output")?;
    if value.get("type").and_then(Value::as_str) != Some("result")
        || value.get("subtype").and_then(Value::as_str) != Some("success")
        || value.get("is_error").and_then(Value::as_bool) != Some(false)
    {
        return Err("cli_result_failed");
    }
    let native_id = value
        .get("session_id")
        .and_then(Value::as_str)
        .filter(|id| valid_uuid(id))
        .ok_or("incomplete_result")?
        .to_owned();
    let output = if native {
        value
            .get("structured_output")
            .filter(|v| v.is_object())
            .ok_or("incomplete_result")?
            .to_string()
    } else {
        value
            .get("result")
            .and_then(Value::as_str)
            .ok_or("incomplete_result")?
            .to_owned()
    };
    let warnings = if value
        .get("permission_denials")
        .and_then(Value::as_array)
        .is_some_and(|denials| !denials.is_empty())
    {
        vec![warning("permission_denied")]
    } else {
        vec![]
    };
    Ok(Decoded {
        native_id,
        output,
        warnings,
    })
}

fn opencode_tool_failed(event: &Value) -> bool {
    event.get("type").and_then(Value::as_str) == Some("tool_use")
        && event.pointer("/part/state/status").and_then(Value::as_str) == Some("error")
}

/// OpenCode reports no single terminal event: success is a zero exit (checked by the caller), no `error` event,
/// one session ID on every event and at least one text part. The output is the text of the last assistant message.
fn decode_opencode(bytes: &[u8]) -> Result<Decoded, &'static str> {
    let mut native: Option<String> = None;
    let mut output: Option<(String, String)> = None;
    let mut tool_error = false;
    for line in bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
    {
        let event = crate::validation::parse_unique_json(line).map_err(|_| "invalid_cli_output")?;
        let kind = event
            .get("type")
            .and_then(Value::as_str)
            .ok_or("invalid_cli_output")?;
        if kind == "error" {
            return Err("cli_reported_error");
        }
        let id = event
            .get("sessionID")
            .and_then(Value::as_str)
            .filter(|id| valid_opencode_id(id))
            .ok_or("invalid_cli_output")?;
        if native.as_deref().is_some_and(|known| known != id)
            || event.pointer("/part/sessionID").and_then(Value::as_str) != Some(id)
        {
            return Err("invalid_cli_output");
        }
        native = Some(id.to_owned());
        match kind {
            "step_start" | "step_finish" | "reasoning" => {}
            "text" => {
                let message = event
                    .pointer("/part/messageID")
                    .and_then(Value::as_str)
                    .ok_or("invalid_cli_output")?;
                let text = event
                    .pointer("/part/text")
                    .and_then(Value::as_str)
                    .ok_or("invalid_cli_output")?;
                match &mut output {
                    // Late text of one message is reported as a suffix of what was already printed.
                    Some((current, collected)) if current == message => collected.push_str(text),
                    _ => output = Some((message.to_owned(), text.to_owned())),
                }
            }
            "tool_use" => match event.pointer("/part/state/status").and_then(Value::as_str) {
                Some("completed") => {}
                Some("error") => tool_error = true,
                _ => return Err("invalid_cli_output"),
            },
            _ => return Err("invalid_cli_output"),
        }
    }
    Ok(Decoded {
        native_id: native.ok_or("incomplete_result")?,
        output: output.ok_or("incomplete_result")?.1,
        warnings: if tool_error {
            vec![warning("tool_error")]
        } else {
            vec![]
        },
    })
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{os::unix::fs::PermissionsExt, sync::Mutex};
    use tempfile::TempDir;

    const ID: &str = "12345678-1234-4234-8234-123456789abc";

    fn example(kind: CliKind) -> CliSettings {
        let text = match kind {
            CliKind::Codex => include_str!("../../examples/cli-profiles/codex.json"),
            CliKind::Claude => include_str!("../../examples/cli-profiles/claude.json"),
            CliKind::OpenCode => include_str!("../../examples/cli-profiles/opencode.json"),
        };
        serde_json::from_str(text).unwrap()
    }

    fn fixture(kind: CliKind, version_ok: bool) -> (TempDir, CliBackend) {
        let temp = tempfile::tempdir().unwrap();
        let settings = example(kind);
        validate_invocation(&settings).unwrap();
        let program = temp.path().join("fixture");
        let version = if version_ok {
            settings.version.expected_stdout.clone().unwrap()
        } else {
            "unverified-version".into()
        };
        let output = match kind {
            CliKind::Codex => format!(
                "{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n{{\"type\":\"turn.started\"}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"done\"}}}}\n{{\"type\":\"turn.completed\"}}"
            ),
            // The Claude fixture reports the session ID it was given, like the real CLI does for --session-id and --resume.
            CliKind::Claude => "{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"${sid}\",\"result\":\"done\",\"permission_denials\":[]}".to_owned(),
            // OpenCode reports the session it was given on every event and has no terminal event.
            CliKind::OpenCode => "{\"type\":\"step_start\",\"sessionID\":\"${sid}\",\"part\":{\"sessionID\":\"${sid}\",\"messageID\":\"msg_1\",\"type\":\"step-start\"}}\n{\"type\":\"text\",\"sessionID\":\"${sid}\",\"part\":{\"sessionID\":\"${sid}\",\"messageID\":\"msg_1\",\"type\":\"text\",\"text\":\"done\"}}".to_owned(),
        };
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf '%s\\n' '{version}'; exit 0; fi\nif [ \"$1\" = api ]; then printf x >> '{0}/probes'; id=${{4#sessionID=}}; if [ -f '{0}/probe_broken' ]; then printf '%s\\n' 'HTTP 500 Internal Server Error' >&2; exit 1; fi; if [ -f '{0}/sessions/'\"$id\" ]; then printf '{{\"data\":{{\"id\":\"%s\"}}}}\\n' \"$id\"; exit 0; fi; printf '%s\\n' 'HTTP 404 Not Found' >&2; exit 1; fi\nif [ -f '{0}/missing_session' ]; then printf x >> '{0}/missing_invocations'; cat > '{0}/missing_input'; printf '%s\\n' 'session not found' >&2; exit 1; fi\nsid={ID}; prev=; for arg in \"$@\"; do if [ \"$prev\" = --session-id ] || [ \"$prev\" = --resume ] || [ \"$prev\" = --session ]; then sid=\"$arg\"; fi; prev=\"$arg\"; done\nif [ -f '{0}/report_session' ]; then sid=$(cat '{0}/report_session'); fi\ncat > '{0}/input'\npwd > '{0}/cwd'\nif [ -f '{0}/sleep' ]; then /bin/sleep $(cat '{0}/sleep'); fi\nmkdir -p '{0}/sessions'; : > '{0}/sessions/'\"$sid\"\nprintf '%s\\n' \"$@\" > '{0}/args'\nif [ -f '{0}/exit_code' ]; then code=$(cat '{0}/exit_code'); else code=0; fi\ncat <<RESULT\n{output}\nRESULT\nexit $code\n",
            temp.path().display()
        );
        std::fs::write(&program, script).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let os_args = |args: &[String]| args.iter().map(OsString::from).collect::<Vec<_>>();
        let backend = CliBackend {
            kind,
            program,
            program_identity: None,
            helper_program: None,
            native_result_schema: None,
            helper_identity: None,
            state_realm: format!("{}:fixture", kind.runtime()),
            state_directory: None,
            state_owner_root: None,
            environment: vec![
                ("PATH".into(), "/usr/bin:/bin".into()),
                ("HOME".into(), temp.path().into()),
            ],
            new_args: os_args(&settings.new_args),
            resume_args: os_args(&settings.resume_args),
            version_args: os_args(&settings.version.args),
            expected_version: settings.version.expected_stdout,
            forbidden_workspace_entries: vec![],
            session_store: None,
            session_probe: settings.session_probe,
            preflight_timeout: Duration::from_secs(5),
            limits: ProcessLimits {
                max_args: 32,
                max_env: 8,
                max_spec_bytes: 8192,
                max_stdin_bytes: 4096,
                max_stdout_bytes: 8192,
                max_stderr_bytes: 8192,
                max_line_bytes: 4096,
                timeout: Duration::from_secs(5),
                signal_grace: Duration::from_millis(200),
                kill_grace: Duration::from_millis(200),
                pipe_grace: Duration::from_millis(200),
            },
        };
        (temp, backend)
    }

    fn request(directory: PathBuf) -> ExecutionRequest {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(&directory).unwrap();
        let directory = crate::core::WorkingDirectory {
            path: directory,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        ExecutionRequest {
            run_id: "run-test".into(),
            attempt_id: "attempt-test".into(),
            workspace_id: "workspace".into(),
            working_directory: Some(directory),
            session: SessionRequest::New,
            prompt: "literal prompt\n".into(),
        }
    }

    #[tokio::test]
    async fn cli_fixtures_preserve_input_cwd_identity_and_restricted_arguments() {
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            let (temp, backend) = fixture(kind, true);
            let observed = Arc::new(Mutex::new(Vec::new()));
            let recorded = Arc::clone(&observed);
            let sink: EventSink = Arc::new(move |event| {
                recorded.lock().unwrap().push(event.kind);
                Ok(())
            });
            let mut input = request(temp.path().to_path_buf());
            let first = backend
                .execute(input.clone(), sink.clone(), CancellationToken::new())
                .await;
            assert!(
                matches!(&first.outcome, ExecutionOutcome::Succeeded { output } if output == "done")
            );
            let native = first.session.as_ref().unwrap().native_id.clone();
            match kind {
                CliKind::Codex => assert_eq!(native, ID),
                // Claude's profile pre-assigns a fresh UUID for every new session.
                CliKind::Claude => {
                    assert!(valid_uuid(&native) && native != ID);
                    let args = std::fs::read_to_string(temp.path().join("args")).unwrap();
                    assert!(args.contains(&format!("--session-id\n{native}\n")));
                }
                // OpenCode's profile pre-assigns a fresh `ses_` ID after its probe reports it missing.
                CliKind::OpenCode => {
                    assert!(valid_opencode_id(&native));
                    let args = std::fs::read_to_string(temp.path().join("args")).unwrap();
                    assert!(args.contains(&format!("--session\n{native}\n")));
                    assert_eq!(
                        std::fs::read_to_string(temp.path().join("probes")).unwrap(),
                        "x"
                    );
                }
            }
            assert_eq!(
                std::fs::read_to_string(temp.path().join("input")).unwrap(),
                "literal prompt\n"
            );
            assert_eq!(
                std::fs::read_to_string(temp.path().join("cwd"))
                    .unwrap()
                    .trim(),
                temp.path().to_str().unwrap()
            );
            let args = std::fs::read_to_string(temp.path().join("args")).unwrap();
            match kind {
                CliKind::Codex => assert!(
                    args.contains("--no-daemon\n")
                        && args.contains("--ignore-user-config\n")
                        && args.contains("read-only\n")
                        && !args.contains("--ephemeral\n")
                ),
                CliKind::Claude => assert!(
                    args.contains("--safe-mode\n")
                        && args.contains("--restricted\n")
                        && !args.contains("--bare\n")
                ),
                CliKind::OpenCode => {
                    assert!(args.contains("--standalone\n") && !args.contains("--auto\n"))
                }
            }
            input.session = SessionRequest::Resume(first.session.unwrap());
            let second = backend.execute(input, sink, CancellationToken::new()).await;
            assert!(matches!(second.outcome, ExecutionOutcome::Succeeded { .. }));
            let args = std::fs::read_to_string(temp.path().join("args")).unwrap();
            match kind {
                CliKind::OpenCode => assert!(args.contains(&format!("--session\n{native}\n"))),
                _ => assert!(args.contains("resume\n") || args.contains("--resume\n")),
            }
            assert!(observed.lock().unwrap().iter().any(|kind| matches!(kind, ExecutionEventKind::SessionObserved(session) if session.native_id == native)));
        }
    }

    #[tokio::test]
    async fn adapter_matrix_rejects_empty_output_and_does_not_retry_denied_processes() {
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            for response in [
                "exit 0",
                "echo 'authentication required' >&2; exit 1",
                "printf 'not-json'",
                "exec /bin/sleep 3",
            ] {
                let (temp, mut backend) = fixture(kind, true);
                let script = std::fs::read_to_string(&backend.program).unwrap();
                let (preamble, _) = script.split_once("cat <<RESULT").unwrap();
                std::fs::write(
                    &backend.program,
                    format!(
                        "{preamble}printf x >> '{}/calls'\n{response}\n",
                        temp.path().display()
                    ),
                )
                .unwrap();
                backend.limits.timeout = Duration::from_millis(500);
                let result = backend
                    .execute(
                        request(temp.path().into()),
                        Arc::new(|_| Ok(())),
                        CancellationToken::new(),
                    )
                    .await;
                assert!(
                    matches!(result.outcome, ExecutionOutcome::Failed(_)),
                    "{kind:?}: {response}"
                );
                assert_eq!(result.dispatch, DispatchStatus::StartedOrUnknown);
                assert_eq!(result.session_disposition, SessionDisposition::Uncertain);
                assert_eq!(std::fs::read(temp.path().join("calls")).unwrap(), b"x");
            }
        }
    }

    #[tokio::test]
    async fn oversized_prompt_is_proven_unstarted_for_new_and_resume() {
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            let (temp, mut backend) = fixture(kind, true);
            backend.limits.max_stdin_bytes = 5;
            let sink: EventSink = Arc::new(|_| Ok(()));
            for session in [
                SessionRequest::New,
                SessionRequest::Resume(SessionRef {
                    runtime: backend.metadata().runtime,
                    state_realm: backend.state_realm().to_owned(),
                    native_id: ID.into(),
                }),
            ] {
                let mut input = request(temp.path().to_path_buf());
                input.session = session;
                let result = backend
                    .execute(input, sink.clone(), CancellationToken::new())
                    .await;
                assert!(matches!(result.outcome, ExecutionOutcome::Failed(_)));
                assert_eq!(result.dispatch, DispatchStatus::ProvenUnstarted);
                assert_eq!(result.cleanup, CleanupState::Settled);
                assert_eq!(
                    result.session_disposition,
                    SessionDisposition::NotApplicable
                );
                assert!(result.session.is_none());
                assert!(!temp.path().join("input").exists());
            }
        }
    }

    #[tokio::test]
    async fn mismatched_resumed_session_is_not_reported_as_success() {
        for kind in [CliKind::Codex, CliKind::Claude] {
            let (temp, backend) = fixture(kind, true);
            let mut input = request(temp.path().to_path_buf());
            input.session = SessionRequest::Resume(SessionRef {
                runtime: backend.metadata().runtime,
                state_realm: backend.state_realm().to_owned(),
                native_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".into(),
            });
            // The Claude fixture echoes the requested ID unless told to report another one.
            std::fs::write(temp.path().join("report_session"), ID).unwrap();
            let sink: EventSink = Arc::new(|_| Ok(()));
            let result = backend.execute(input, sink, CancellationToken::new()).await;
            assert!(matches!(result.outcome, ExecutionOutcome::Failed(_)));
            assert_eq!(
                result.dispatch,
                DispatchStatus::StartedOrUnknown,
                "{kind:?}: {:?}",
                result.outcome
            );
            assert_eq!(result.cleanup, CleanupState::Uncertain);
            assert_eq!(result.session_disposition, SessionDisposition::Uncertain);
            assert!(temp.path().join("input").exists());
        }
    }

    #[tokio::test]
    async fn unverified_version_never_receives_the_prompt() {
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            let (temp, backend) = fixture(kind, false);
            let sink: EventSink = Arc::new(|_| Ok(()));
            let result = backend
                .execute(
                    request(temp.path().to_path_buf()),
                    sink,
                    CancellationToken::new(),
                )
                .await;
            assert!(matches!(result.outcome, ExecutionOutcome::Failed(_)));
            assert!(!temp.path().join("input").exists());
        }
    }

    #[tokio::test]
    async fn accept_any_runs_another_version_and_reports_it_as_a_warning() {
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            let (temp, mut backend) = fixture(kind, false);
            backend.expected_version = None;
            let sink: EventSink = Arc::new(|_| Ok(()));
            let result = backend
                .execute(
                    request(temp.path().to_path_buf()),
                    sink,
                    CancellationToken::new(),
                )
                .await;
            assert!(
                matches!(result.outcome, ExecutionOutcome::Succeeded { .. }),
                "{kind:?}: {:?}",
                result.outcome
            );
            assert!(
                result
                    .warnings
                    .iter()
                    .any(|warning| warning.code == "cli_version_unpinned"
                        && warning.message.contains("unverified-version"))
            );
            assert!(temp.path().join("input").exists());
        }
    }

    #[tokio::test]
    async fn pinned_version_reports_no_version_warning() {
        let (temp, backend) = fixture(CliKind::Codex, true);
        let sink: EventSink = Arc::new(|_| Ok(()));
        let result = backend
            .execute(
                request(temp.path().to_path_buf()),
                sink,
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(result.outcome, ExecutionOutcome::Succeeded { .. }));
        assert!(
            !result
                .warnings
                .iter()
                .any(|warning| warning.code == "cli_version_unpinned")
        );
    }

    #[test]
    fn reviewed_usage_modes_match_each_example_and_reject_ambiguous_flags() {
        use crate::runtimes::usage::reviewed_mode;
        for kind in [CliKind::Codex, CliKind::Claude, CliKind::OpenCode] {
            let settings = example(kind);
            for (resume, template) in [(false, settings.new_args), (true, settings.resume_args)] {
                let mut args: Vec<OsString> = template.into_iter().map(Into::into).collect();
                assert!(reviewed_mode(kind, &args, resume, false));
                args.extend(["--model".into(), "test".into()]);
                assert!(reviewed_mode(kind, &args, resume, false));
                args.extend(["--output-format".into(), "text".into()]);
                assert!(!reviewed_mode(kind, &args, resume, false));
            }
        }
        assert!(!reviewed_mode(
            CliKind::Codex,
            &["--prompt".into(), "--json".into()],
            false,
            false
        ));
    }

    #[test]
    fn version_policy_requires_exactly_one_of_a_pinned_version_and_accept_any() {
        let mut settings = example(CliKind::Codex);
        settings.version.accept_any = true;
        assert!(validate_invocation(&settings).is_err());
        settings.version.expected_stdout = None;
        assert!(validate_invocation(&settings).is_ok());
        settings.version.accept_any = false;
        assert!(validate_invocation(&settings).is_err());
        settings.version.expected_stdout = Some(" ".into());
        assert!(validate_invocation(&settings).is_err());
    }

    /// Wraps the fixture in a script that speaks the helper's marker protocol, optionally without the reaped marker.
    fn with_fake_helper(temp: &TempDir, backend: &mut CliBackend, reaped: bool) {
        let helper = temp.path().join("fake-helper");
        let script = format!(
            // Like the real helper, it skips its own options, survives the group's interrupt while the CLI runs and
            // reports the CLI's code; it reports reaped descendants only when asked to.
            "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf '%s\\n' '{HELPER_VERSION}'; exit 0; fi\nwhile [ \"$1\" != -- ]; do shift; done\nshift\ntrap : INT TERM\nprintf '\\036agent-runner:child-started\\n' >&2\n\"$@\"\ncode=$?\nprintf '\\036agent-runner:child-exited\\n' >&2\n{}exit $code\n",
            if reaped {
                "printf '\\036agent-runner:descendants-reaped\\n' >&2\n"
            } else {
                ""
            }
        );
        std::fs::write(&helper, script).unwrap();
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o700)).unwrap();
        backend.helper_program = Some(helper);
    }

    #[tokio::test]
    async fn a_failed_cli_settles_cleanup_only_after_the_helper_reports_reaped_descendants() {
        for (reaped, expected) in [
            (true, CleanupState::Settled),
            (false, CleanupState::Uncertain),
        ] {
            let (temp, mut backend) = fixture(CliKind::Codex, true);
            with_fake_helper(&temp, &mut backend, reaped);
            std::fs::write(temp.path().join("exit_code"), "3").unwrap();
            let sink: EventSink = Arc::new(|_| Ok(()));
            let result = backend
                .execute(
                    request(temp.path().to_path_buf()),
                    sink,
                    CancellationToken::new(),
                )
                .await;
            assert!(
                matches!(result.outcome, ExecutionOutcome::Failed(_)),
                "{:?}",
                result.outcome
            );
            assert_eq!(result.cleanup, expected, "reaped marker {reaped}");
            // Reuse of the native session is still unproven after a failed turn.
            assert_eq!(result.session_disposition, SessionDisposition::Uncertain);
            assert_eq!(result.session.unwrap().native_id, ID);
        }
    }

    #[tokio::test]
    async fn a_cancelled_cli_settles_cleanup_when_the_helper_reaps_every_descendant() {
        for (reaped, expected) in [
            (true, CleanupState::Settled),
            (false, CleanupState::Uncertain),
        ] {
            let (temp, mut backend) = fixture(CliKind::Codex, true);
            with_fake_helper(&temp, &mut backend, reaped);
            std::fs::write(temp.path().join("sleep"), "5").unwrap();
            let sink: EventSink = Arc::new(|_| Ok(()));
            let cancellation = CancellationToken::new();
            // Cancel the running fixture, not its version probes or a queued spawn under load.
            let ready = temp.path().join("cwd");
            let cancel_running = async {
                while !ready.exists() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                cancellation.cancel();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(20), async {
                tokio::join!(
                    backend.execute(
                        request(temp.path().to_path_buf()),
                        sink,
                        cancellation.clone()
                    ),
                    cancel_running
                )
            })
            .await
            .expect("CLI fixture failed to start or settle");
            assert!(
                matches!(result.outcome, ExecutionOutcome::Cancelled),
                "{:?}",
                result.outcome
            );
            assert_eq!(result.cleanup, expected, "reaped marker {reaped}");
            assert_eq!(result.session_disposition, SessionDisposition::Uncertain);
            assert_eq!(result.dispatch, DispatchStatus::StartedOrUnknown);
        }
    }

    #[tokio::test]
    async fn an_interrupted_new_claude_session_keeps_its_pre_assigned_identity() {
        let (temp, mut backend) = fixture(CliKind::Claude, true);
        with_fake_helper(&temp, &mut backend, true);
        std::fs::write(temp.path().join("exit_code"), "1").unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&observed);
        let sink: EventSink = Arc::new(move |event| {
            recorded.lock().unwrap().push(event.kind);
            Ok(())
        });
        let result = backend
            .execute(
                request(temp.path().to_path_buf()),
                sink,
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(result.outcome, ExecutionOutcome::Failed(_)));
        let native = result.session.expect("pre-assigned session").native_id;
        assert!(valid_uuid(&native));
        // The identity is reported when the process starts, before the CLI could print anything.
        let kinds = observed.lock().unwrap();
        let started = kinds
            .iter()
            .position(|kind| matches!(kind, ExecutionEventKind::Started))
            .unwrap();
        let bound = kinds
            .iter()
            .position(|kind| matches!(kind, ExecutionEventKind::SessionObserved(session) if session.native_id == native))
            .unwrap();
        assert_eq!(bound, started + 1);
        assert_eq!(result.cleanup, CleanupState::Settled);
    }

    #[test]
    fn fresh_native_ids_follow_the_shape_of_each_cli() {
        let id = fresh_native_id(CliKind::Claude).unwrap();
        assert!(valid_uuid(&id));
        assert_eq!(&id[14..15], "4");
        assert!(matches!(&id[19..20], "8" | "9" | "a" | "b"));
        assert_ne!(id, fresh_native_id(CliKind::Claude).unwrap());
        let opencode = fresh_native_id(CliKind::OpenCode).unwrap();
        assert!(valid_opencode_id(&opencode) && opencode.starts_with("ses_"));
        assert_ne!(opencode, fresh_native_id(CliKind::OpenCode).unwrap());
        assert!(!valid_opencode_id("ses_short") && !valid_opencode_id(ID));
        assert!(
            !CliKind::OpenCode.valid_native_id(ID) && !CliKind::Claude.valid_native_id(&opencode)
        );
    }

    #[tokio::test]
    async fn replaced_executable_is_rejected_even_when_it_reports_the_same_version() {
        let (temp, mut backend) = fixture(CliKind::Codex, true);
        backend.program_identity = ExecutableIdentity::inspect(&backend.program);
        let bytes = std::fs::read(&backend.program).unwrap();
        std::fs::rename(&backend.program, temp.path().join("old-fixture")).unwrap();
        std::fs::write(&backend.program, bytes).unwrap();
        std::fs::set_permissions(&backend.program, std::fs::Permissions::from_mode(0o700)).unwrap();
        let sink: EventSink = Arc::new(|_| Ok(()));
        let result = backend
            .execute(
                request(temp.path().to_path_buf()),
                sink,
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(result.outcome, ExecutionOutcome::Failed(_)));
        assert!(!temp.path().join("input").exists());
    }

    #[tokio::test]
    async fn both_cli_fixtures_run_and_resume_through_durable_service() {
        use crate::{
            access::{
                AccessLimits, ClientAccessControl, ClientRegistration, CredentialSecret,
                ExecutionProfile, Scope,
            },
            application::{BackendProfile, RunLimits, RunService},
            storage::Namespace,
            workspace::{WorkspaceAccess, WorkspaceConfig, WorkspaceEntry, WorkspaceLocation},
        };
        use serde_json::json;
        for kind in [CliKind::Codex, CliKind::Claude] {
            let (temp, mut backend) = fixture(kind, true);
            backend.limits.max_stdin_bytes = 64;
            for dir in ["owner", "work"] {
                let path = temp.path().join(dir);
                std::fs::create_dir(&path).unwrap();
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            let runtime = backend.metadata().runtime;
            let realm = backend.state_realm().to_owned();
            let access = Arc::new(
                ClientAccessControl::new(
                    [ClientRegistration::new(
                        "credential",
                        CredentialSecret::new([7; 32]),
                        Namespace {
                            owner_id: "owner".into(),
                            client_id: "client".into(),
                        },
                        [Scope::RunStart, Scope::RunRead, Scope::SessionRead],
                        ["profile".into()],
                    )
                    .with_generation("v1")],
                    [ExecutionProfile::for_runtime(
                        "profile",
                        runtime,
                        ["work".into()],
                        4096,
                    )],
                    AccessLimits {
                        max_request_bytes: 8192,
                        max_skill_bytes: 1024,
                        max_identifier_bytes: 128,
                    },
                )
                .unwrap(),
            );
            let client = access.authenticate("credential", &[7; 32]).unwrap();
            let limits = RunLimits {
                max_outstanding: 4,
                max_workers: 1,
                database_queue: 16,
                event_buffer: 16,
                max_events_per_run: 16,
                max_event_bytes: 2048,
                max_result_bytes: 4096,
                max_page_size: 8,
                run_timeout: Duration::from_secs(10),
                cleanup_grace: Duration::from_secs(2),
                poll_interval: Duration::from_millis(5),
            };
            let workspaces = WorkspaceConfig {
                ownership_directory: temp.path().join("owner"),
                entries: vec![WorkspaceEntry {
                    id: "work".into(),
                    revision: "v1".into(),
                    access: WorkspaceAccess::Exclusive,
                    location: WorkspaceLocation::Existing {
                        path: temp.path().join("work"),
                    },
                }],
            };
            let service = RunService::open_with_workspaces(
                temp.path().join("runs.sqlite"),
                access,
                vec![BackendProfile {
                    profile_id: "profile".into(),
                    revision: "v1".into(),
                    state_realm: realm,
                    backend: Arc::new(backend),
                }],
                limits,
                None,
                None,
                Some(workspaces),
            )
            .await
            .unwrap();
            let body = |key: &str, session: Value| {
                serde_json::to_vec(&json!({"profile_id":"profile","workspace_id":"work","idempotency_key":key,"session":session,"input":{"request":"literal prompt"}})).unwrap()
            };
            let oversized = |key: &str, session: Value| {
                serde_json::to_vec(&json!({"profile_id":"profile","workspace_id":"work","idempotency_key":key,"session":session,"input":{"request":"x".repeat(256)}})).unwrap()
            };
            let rejected = service
                .start(&client, &oversized("rejected-new", json!({"mode":"new"})))
                .await
                .unwrap();
            let await_terminal = |id: String| {
                let service = &service;
                let client = &client;
                async move {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            let state = service.get_run(client, &id).await.unwrap().unwrap().state;
                            if [
                                "succeeded",
                                "failed",
                                "cancelled",
                                "timed_out",
                                "interrupted",
                            ]
                            .contains(&state.as_str())
                            {
                                break state;
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    })
                    .await
                    .unwrap()
                }
            };
            assert_eq!(await_terminal(rejected.run_id).await, "failed");
            let first = service
                .start(&client, &body("first", json!({"mode":"new"})))
                .await
                .unwrap();
            let first_state = await_terminal(first.run_id.clone()).await;
            if first_state != "succeeded" {
                let result = service
                    .get_result(&client, &first.run_id)
                    .await
                    .unwrap()
                    .unwrap();
                let data: Value = serde_json::from_slice(&result.payload).unwrap();
                panic!(
                    "{kind:?}: first run {first_state}, outcome {:?}",
                    data["details"]["outcome"]
                );
            }
            let session_id = first.session_id.unwrap();
            let rejected_resume = service
                .start(
                    &client,
                    &oversized(
                        "rejected-resume",
                        json!({"mode":"resume","session_id":session_id}),
                    ),
                )
                .await
                .unwrap();
            assert_eq!(await_terminal(rejected_resume.run_id).await, "failed");
            let second = service
                .start(
                    &client,
                    &body("second", json!({"mode":"resume","session_id":session_id})),
                )
                .await
                .unwrap();
            assert_eq!(await_terminal(second.run_id.clone()).await, "succeeded");
            let result = service
                .get_result(&client, &second.run_id)
                .await
                .unwrap()
                .unwrap();
            let result: Value = serde_json::from_slice(&result.payload).unwrap();
            assert_eq!(result["details"]["outcome"]["output"], "done");

            std::fs::write(temp.path().join("missing_session"), b"missing").unwrap();
            let missing_request = body(
                "missing-resume",
                json!({"mode":"resume","session_id":session_id}),
            );
            let missing = service.start(&client, &missing_request).await.unwrap();
            assert_eq!(await_terminal(missing.run_id.clone()).await, "failed");
            let replay = service.start(&client, &missing_request).await.unwrap();
            assert_eq!(replay.run_id, missing.run_id);
            assert_eq!(
                std::fs::read(temp.path().join("missing_invocations")).unwrap(),
                b"x"
            );
            // The fake CLI observes stdin before reporting a missing native session.
            assert!(
                !std::fs::read(temp.path().join("missing_input"))
                    .unwrap()
                    .is_empty()
            );
            let database = rusqlite::Connection::open(temp.path().join("runs.sqlite")).unwrap();
            let (held, uncertain): (bool, bool) = database
                .query_row(
                    "SELECT held,uncertain FROM run_workspaces WHERE run_id=?1",
                    [&missing.run_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert!(held && uncertain);
            drop(database);
            assert!(matches!(
                service
                    .start(&client, &body("after-missing", json!({"mode":"new"})))
                    .await,
                Err(crate::application::ServiceError::Access(
                    crate::access::AccessError::Storage(crate::storage::StorageError::SessionBusy)
                ))
            ));
            service.shutdown().await.unwrap();
        }
    }

    #[tokio::test]
    async fn pinned_cwd_uses_the_verified_directory_after_a_path_replacement() {
        use std::os::unix::fs::MetadataExt;
        let temp = tempfile::tempdir().unwrap();
        let original = temp.path().join("original");
        let moved = temp.path().join("moved");
        std::fs::create_dir(&original).unwrap();
        let metadata = std::fs::metadata(&original).unwrap();
        let directory = crate::core::WorkingDirectory {
            path: original.clone(),
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        let opened = open_pinned_directory(&directory).unwrap();
        std::fs::rename(&original, &moved).unwrap();
        std::fs::create_dir(&original).unwrap();
        assert!(open_pinned_directory(&directory).is_err());
        let (_fixture, backend) = fixture(CliKind::Codex, true);
        let spec = ProcessSpec {
            program: "/bin/pwd".into(),
            args: vec![],
            cwd: Some(original),
            env: vec![("PATH".into(), "/usr/bin:/bin".into())],
            stdin: vec![],
            limits: backend.limits,
            stop_signal: StopSignal::Interrupt,
        };
        let report = ProcessSupervisor::run_with_start_observer(
            spec,
            CancellationToken::new(),
            None,
            None,
            Some(opened),
        )
        .await
        .unwrap();
        assert_eq!(report.reason, StopReason::Exited);
        assert_eq!(
            std::str::from_utf8(&report.stdout.bytes).unwrap().trim(),
            moved.to_str().unwrap()
        );
    }

    #[test]
    fn forbidden_workspace_entries_are_rejected_without_reading_their_contents() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        let global = temp.path().join(".codex");
        let entries = example(CliKind::Codex).forbidden_workspace_entries;
        let entries: Vec<OsString> = entries.iter().map(OsString::from).collect();
        std::fs::create_dir(&work).unwrap();
        std::fs::create_dir(&global).unwrap();
        assert!(no_forbidden_workspace_entries(
            &work,
            Some(&global),
            &entries
        ));
        // An isolated CODEX_HOME does not exempt a different ancestor's personal configuration.
        let isolated = temp.path().join("isolated").join(".codex");
        std::fs::create_dir_all(&isolated).unwrap();
        assert!(!no_forbidden_workspace_entries(
            &work,
            Some(&isolated),
            &entries
        ));
        std::fs::create_dir(work.join(".codex")).unwrap();
        assert!(!no_forbidden_workspace_entries(
            &work,
            Some(&global),
            &entries
        ));
        assert!(no_forbidden_workspace_entries(&work, Some(&global), &[]));
    }

    #[test]
    fn native_realm_uses_physical_state_identity_not_its_path_alias() {
        let temp = tempfile::tempdir().unwrap();
        let original = temp.path().join("original");
        let parent = temp.path().join("other");
        std::fs::create_dir(&original).unwrap();
        std::fs::create_dir(&parent).unwrap();
        let first = crate::workspace::Directory::inspect(&original).unwrap();
        let moved = parent.join("moved");
        std::fs::rename(original, &moved).unwrap();
        let second = crate::workspace::Directory::inspect(&moved).unwrap();
        assert_eq!(
            native_realm(CliKind::Codex, &first),
            native_realm(CliKind::Codex, &second)
        );
        assert_ne!(
            native_realm(CliKind::Codex, &first),
            native_realm(CliKind::Claude, &second)
        );
    }

    #[test]
    fn relative_search_paths_and_auth_overrides_are_not_silently_inherited() {
        assert!(absolute_search_path(std::ffi::OsStr::new("/usr/bin:/bin")));
        assert!(!absolute_search_path(std::ffi::OsStr::new(
            "/usr/bin:.:/bin"
        )));
        assert!(!absolute_search_path(std::ffi::OsStr::new(
            "/usr/bin::/bin"
        )));
        let codex = example(CliKind::Codex).environment;
        let claude = example(CliKind::Claude).environment;
        assert!(forbidden_override(
            &codex,
            std::ffi::OsStr::new("OPENAI_API_KEY")
        ));
        assert!(forbidden_override(
            &codex,
            std::ffi::OsStr::new("CODEX_API_KEY")
        ));
        assert!(forbidden_override(
            &claude,
            std::ffi::OsStr::new("CLAUDE_CODE_USE_BEDROCK")
        ));
        assert!(!forbidden_override(&claude, std::ffi::OsStr::new("HOME")));
        assert!(!forbidden_override(
            &claude,
            std::ffi::OsStr::new("AWS_ACCESS_KEY")
        ));
    }

    /// Uses an empty directory and a new native session, never a retained daemon database.
    #[tokio::test]
    #[ignore = "sends two Claude provider requests and creates native session history"]
    async fn live_claude_native_output_and_resume() {
        let mut settings = example(CliKind::Claude);
        settings.program = std::env::var_os("AGENT_RUNNER_LIVE_CLAUDE")
            .expect("explicit Claude binary")
            .into();
        settings.helper_program = std::env::var_os("AGENT_RUNNER_LIVE_HELPER")
            .expect("explicit helper binary")
            .into();
        settings.version.expected_stdout = Some(
            std::env::var("AGENT_RUNNER_LIVE_CLAUDE_VERSION").expect("exact Claude version output"),
        );
        let mut backend = CliBackend::new(settings).expect("trusted Claude profile");
        let schema = serde_json::json!({"type":"object","properties":{"label":{"type":"string"}},"required":["label"],"additionalProperties":false});
        backend.enable_native_schema(schema.clone()).unwrap();
        let work = tempfile::tempdir().unwrap();
        let mut run = request(work.path().into());
        let label = fresh_native_id(CliKind::Claude).unwrap();
        let mut first = None;
        for (turn, prompt) in [
            (
                "new",
                format!(
                    "Remember the synthetic label {label}. Return it exactly in the structured output field label. Do not access files or use external tools."
                ),
            ),
            (
                "resume",
                String::from(
                    "Return the exact synthetic label from my previous message in the structured output field label. Do not access files or use external tools.",
                ),
            ),
        ] {
            run.run_id = format!("native-{turn}");
            run.attempt_id = format!("attempt-{turn}");
            run.prompt = prompt;
            let start = std::time::Instant::now();
            let result = backend
                .execute(run.clone(), Arc::new(|_| Ok(())), CancellationToken::new())
                .await;
            println!(
                "{turn}: elapsed={:?}, cleanup={:?}, warnings={} ({:?})",
                start.elapsed(),
                result.cleanup,
                result.warnings.len(),
                result.warning_observation
            );
            let output = match result.outcome {
                ExecutionOutcome::Succeeded { output } => output,
                ExecutionOutcome::Failed(BackendError::ExecutionFailed { code, .. }) => {
                    panic!("{turn}: {code}")
                }
                _ => panic!("{turn}: no completed result"),
            };
            assert_eq!(result.cleanup, CleanupState::Settled);
            assert_eq!(result.session_disposition, SessionDisposition::Reusable);
            let session = result.session.expect("native session");
            assert!(valid_uuid(&session.native_id));
            if let Some(previous) = &first {
                assert!(previous == &session, "resume changed native session");
            }
            let value = crate::validation::parse_unique_json(output.as_bytes()).unwrap();
            assert!(crate::validation::matches_schema(&schema, &value));
            assert!(value["label"] == label, "{turn}: label mismatch");
            first = Some(session.clone());
            run.session = SessionRequest::Resume(session);
        }
    }

    #[test]
    fn native_schema_requires_a_pinned_claude_json_profile() {
        let schema = serde_json::json!({"type":"object"});
        for kind in [CliKind::Codex, CliKind::OpenCode, CliKind::Claude] {
            let (_temp, mut backend) = fixture(kind, true);
            if kind == CliKind::Claude {
                backend.expected_version = None;
            }
            assert!(backend.enable_native_schema(schema.clone()).is_err());
            assert!(backend.native_result_schema().is_none());
        }
        let (_temp, mut backend) = fixture(CliKind::Claude, true);
        assert!(
            backend
                .enable_native_schema(serde_json::json!({"type":"string"}))
                .is_err()
        );
        backend.enable_native_schema(schema.clone()).unwrap();
        for args in [&backend.new_args, &backend.resume_args] {
            assert_eq!(args[args.len() - 2], "--json-schema");
            assert_eq!(args.last().unwrap().to_str().unwrap(), schema.to_string());
        }
        assert!(backend.enable_native_schema(schema).is_err());
    }

    #[test]
    fn decoders_reject_missing_terminals_and_preserve_observed_warnings() {
        let incomplete = format!(
            "{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n{{\"type\":\"turn.started\"}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"done\"}}}}\n"
        );
        assert!(matches!(
            decode_codex(incomplete.as_bytes()),
            Err("incomplete_result")
        ));
        let mixed = format!(
            "{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n{{\"type\":\"turn.started\"}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"command_execution\",\"exit_code\":1}}}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"done\"}}}}\n{{\"type\":\"turn.completed\"}}\n"
        );
        let decoded = decode_codex(mixed.as_bytes()).unwrap();
        assert_eq!(decoded.output, "done");
        assert_eq!(decoded.warnings[0].code, "tool_error");
        assert_eq!(
            observed_warnings(CliKind::Codex, mixed.as_bytes())[0].code,
            "tool_error"
        );
        let late_identity = format!(
            "{{\"type\":\"turn.started\"}}\n{{\"type\":\"item.completed\",\"item\":{{\"type\":\"agent_message\",\"text\":\"done\"}}}}\n{{\"type\":\"turn.completed\"}}\n{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n"
        );
        assert!(decode_codex(late_identity.as_bytes()).is_err());
        let top_level_error = format!(
            "{{\"type\":\"thread.started\",\"thread_id\":\"{ID}\"}}\n{{\"type\":\"turn.started\"}}\n{{\"type\":\"error\"}}\n{{\"type\":\"turn.completed\"}}\n"
        );
        assert!(decode_codex(top_level_error.as_bytes()).is_err());
        let claude = format!(
            "{{\"type\":\"result\",\"subtype\":\"success\",\"is_error\":false,\"session_id\":\"{ID}\",\"result\":\"done\",\"permission_denials\":[{{\"tool_name\":\"Write\"}}]}}"
        );
        assert_eq!(
            decode_claude(claude.as_bytes(), false).unwrap().warnings[0].code,
            "permission_denied"
        );
        assert_eq!(
            observed_warnings(CliKind::Claude, claude.as_bytes())[0].code,
            "permission_denied"
        );
        assert!(decode_claude(br#"{"type":"result","type":"result"}"#, false).is_err());
        assert!(
            decode_claude(
                br#"{"type":"result","subtype":"error","is_error":true}"#,
                false
            )
            .is_err()
        );
        assert!(matches!(
            decode_claude(claude.as_bytes(), true),
            Err("incomplete_result")
        ));
        let mut native: Value = serde_json::from_str(&claude).unwrap();
        native["structured_output"] = serde_json::json!({"message":"ok"});
        let bytes = native.to_string();
        let decoded = decode_claude(bytes.as_bytes(), true).unwrap();
        assert_eq!(decoded.output, r#"{"message":"ok"}"#);
        assert_eq!(decoded.native_id, ID);
        assert_eq!(decoded.warnings[0].code, "permission_denied");
        assert_eq!(
            decode_claude(bytes.as_bytes(), false).unwrap().output,
            "done"
        );
        native["structured_output"] = Value::Null;
        assert!(decode_claude(native.to_string().as_bytes(), true).is_err());
        assert!(
            decode_claude(
                bytes
                    .replace("\"message\":", "\"message\":0,\"message\":")
                    .as_bytes(),
                true
            )
            .is_err()
        );
    }

    #[test]
    fn opencode_decoder_takes_the_last_message_and_rejects_errors_and_foreign_sessions() {
        const SES: &str = "ses_e45070eccffepPl0E3gOma8YhS";
        let event = |kind: &str, part: &str| {
            format!(
                "{{\"type\":\"{kind}\",\"timestamp\":1,\"sessionID\":\"{SES}\",\"part\":{{\"sessionID\":\"{SES}\",{part}}}}}\n"
            )
        };
        let text = |message: &str, text: &str| {
            event(
                "text",
                &format!("\"messageID\":\"{message}\",\"type\":\"text\",\"text\":\"{text}\""),
            )
        };
        let failed_tool = event(
            "tool_use",
            "\"messageID\":\"msg_1\",\"type\":\"tool\",\"state\":{\"status\":\"error\",\"error\":\"denied\"}",
        );
        let output = [
            event(
                "step_start",
                "\"messageID\":\"msg_1\",\"type\":\"step-start\"",
            ),
            text("msg_1", "I will look."),
            failed_tool.clone(),
            event(
                "step_finish",
                "\"messageID\":\"msg_1\",\"type\":\"step-finish\"",
            ),
            event(
                "step_start",
                "\"messageID\":\"msg_2\",\"type\":\"step-start\"",
            ),
            text("msg_2", "final "),
            text("msg_2", "answer"),
        ]
        .concat();
        let decoded = decode_opencode(output.as_bytes()).unwrap();
        assert_eq!(decoded.native_id, SES);
        assert_eq!(decoded.output, "final answer");
        assert_eq!(decoded.warnings[0].code, "tool_error");
        assert_eq!(
            observed_warnings(CliKind::OpenCode, output.as_bytes())[0].code,
            "tool_error"
        );
        let error = format!(
            "{}{{\"type\":\"error\",\"timestamp\":1,\"sessionID\":\"{SES}\",\"error\":{{\"type\":\"provider.free-limit\",\"message\":\"limit\"}}}}\n",
            text("msg_1", "partial")
        );
        assert!(matches!(
            decode_opencode(error.as_bytes()),
            Err("cli_reported_error")
        ));
        assert!(matches!(
            decode_opencode(
                event(
                    "step_start",
                    "\"messageID\":\"msg_1\",\"type\":\"step-start\""
                )
                .as_bytes()
            ),
            Err("incomplete_result")
        ));
        assert!(matches!(decode_opencode(b""), Err("incomplete_result")));
        let foreign = format!(
            "{}{}",
            text("msg_1", "a"),
            text("msg_1", "b").replace(SES, "ses_000000000000AAAAAAAAAAAAAA")
        );
        assert!(matches!(
            decode_opencode(foreign.as_bytes()),
            Err("invalid_cli_output")
        ));
        let unknown = event("session_status", "\"type\":\"status\"");
        assert!(matches!(
            decode_opencode(unknown.as_bytes()),
            Err("invalid_cli_output")
        ));
        let unknown_tool_state =
            failed_tool.replace("\"error\",\"error\"", "\"running\",\"error\"");
        assert!(matches!(
            decode_opencode(unknown_tool_state.as_bytes()),
            Err("invalid_cli_output")
        ));
        assert!(matches!(
            decode_opencode(b"plain text\n"),
            Err("invalid_cli_output")
        ));
    }

    #[test]
    fn native_session_store_matches_whole_ids_within_bounds_without_following_links() {
        let temp = tempfile::tempdir().unwrap();
        let codex = example(CliKind::Codex).session_store.unwrap();
        let claude = example(CliKind::Claude).session_store.unwrap();
        let state = temp.path();
        assert_eq!(native_session_present(&codex, state, ID), Ok(false));
        let nested = state.join("sessions/2026/11/07");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(
            nested.join(format!("rollout-2026-11-07T00-00-00-x{ID}.jsonl")),
            b"",
        )
        .unwrap();
        assert_eq!(native_session_present(&codex, state, ID), Ok(false));
        std::fs::write(
            nested.join(format!("rollout-2026-11-07T00-00-00-{ID}.jsonl")),
            b"",
        )
        .unwrap();
        assert_eq!(native_session_present(&codex, state, ID), Ok(true));
        let shallow = CliSessionStore {
            max_depth: 3,
            ..codex.clone()
        };
        assert_eq!(native_session_present(&shallow, state, ID), Ok(false));
        let tiny = CliSessionStore {
            max_entries: 2,
            ..codex.clone()
        };
        assert_eq!(native_session_present(&tiny, state, ID), Err(()));
        let project = state.join("projects/-work");
        std::fs::create_dir_all(&project).unwrap();
        let elsewhere = temp.path().join("elsewhere");
        std::fs::create_dir(&elsewhere).unwrap();
        std::fs::write(elsewhere.join(format!("{ID}.jsonl")), b"").unwrap();
        std::os::unix::fs::symlink(&elsewhere, project.join("linked")).unwrap();
        std::os::unix::fs::symlink(
            elsewhere.join(format!("{ID}.jsonl")),
            project.join(format!("other-{ID}.jsonl")),
        )
        .unwrap();
        assert_eq!(native_session_present(&claude, state, ID), Ok(false));
        std::fs::write(project.join(format!("{ID}.jsonl")), b"").unwrap();
        assert_eq!(native_session_present(&claude, state, ID), Ok(true));
    }

    #[tokio::test]
    async fn resume_with_missing_native_transcript_is_rejected_before_launch() {
        for kind in [CliKind::Codex, CliKind::Claude] {
            let (temp, mut backend) = fixture(kind, true);
            let state = temp.path().join("state");
            std::fs::create_dir(&state).unwrap();
            let store = example(kind).session_store.unwrap();
            backend.state_directory = Some(crate::workspace::Directory::inspect(&state).unwrap());
            backend.session_store = Some(store.clone());
            let work = temp.path().join("work");
            std::fs::create_dir(&work).unwrap();
            let mut input = request(work);
            input.session = SessionRequest::Resume(SessionRef {
                runtime: backend.metadata().runtime,
                state_realm: backend.state_realm().to_owned(),
                native_id: ID.into(),
            });
            let sink: EventSink = Arc::new(|_| Ok(()));
            let missing = backend
                .execute(input.clone(), sink.clone(), CancellationToken::new())
                .await;
            assert!(
                matches!(&missing.outcome, ExecutionOutcome::Failed(BackendError::ExecutionFailed { code, .. }) if code == "native_session_missing"),
                "{kind:?}: {:?}",
                missing.outcome
            );
            assert_eq!(missing.dispatch, DispatchStatus::ProvenUnstarted);
            assert!(!temp.path().join("input").exists());
            let transcript = state.join(&store.directory).join("fixture");
            std::fs::create_dir_all(&transcript).unwrap();
            std::fs::write(transcript.join(format!("{ID}{}", store.file_suffix)), b"").unwrap();
            let resumed = backend.execute(input, sink, CancellationToken::new()).await;
            assert!(
                matches!(resumed.outcome, ExecutionOutcome::Succeeded { .. }),
                "{kind:?}"
            );
            assert!(temp.path().join("input").exists());
        }
    }

    #[test]
    fn invocation_settings_reject_ambiguous_session_tokens_and_unsafe_paths() {
        assert!(validate_invocation(&example(CliKind::OpenCode)).is_ok());
        for kind in [CliKind::Codex, CliKind::Claude] {
            assert!(validate_invocation(&example(kind)).is_ok());
            let mut settings = example(kind);
            settings
                .resume_args
                .retain(|arg| arg != NATIVE_SESSION_TOKEN);
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.resume_args.push(NATIVE_SESSION_TOKEN.into());
            assert!(validate_invocation(&settings).is_err());
            // One token in the new arguments pre-assigns the session ID; it needs a session store to avoid collisions.
            let mut settings = example(kind);
            settings.new_args.retain(|arg| arg != NATIVE_SESSION_TOKEN);
            settings.new_args.push(NATIVE_SESSION_TOKEN.into());
            assert!(validate_invocation(&settings).is_ok());
            settings.new_args.push(NATIVE_SESSION_TOKEN.into());
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.new_args.retain(|arg| arg != NATIVE_SESSION_TOKEN);
            settings.new_args.push(NATIVE_SESSION_TOKEN.into());
            settings.session_store = None;
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.environment.inherit.retain(|name| name != "HOME");
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.environment.default_state_directory = "/etc".into();
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.session_store.as_mut().unwrap().directory = "../escape".into();
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.forbidden_workspace_entries = vec!["a/b".into()];
            assert!(validate_invocation(&settings).is_err());
            let mut settings = example(kind);
            settings.compatibility = String::new();
            assert!(validate_invocation(&settings).is_err());
        }
    }

    #[test]
    fn session_probes_and_fixed_variables_are_validated() {
        let base = example(CliKind::OpenCode);
        // The probe substitutes the token inside a larger argument; it alone can back a pre-assigned new session.
        assert!(base.session_store.is_none());
        assert!(
            base.session_probe
                .as_ref()
                .unwrap()
                .args
                .iter()
                .any(|arg| arg != NATIVE_SESSION_TOKEN && arg.contains(NATIVE_SESSION_TOKEN))
        );
        let mut settings = base.clone();
        settings.session_probe = None;
        assert!(validate_invocation(&settings).is_err());
        let mut settings = base.clone();
        settings.session_store = example(CliKind::Claude).session_store;
        assert!(validate_invocation(&settings).is_err());
        for edit in [
            |probe: &mut CliSessionProbe| {
                probe.args.retain(|arg| !arg.contains(NATIVE_SESSION_TOKEN))
            },
            |probe: &mut CliSessionProbe| probe.args.push(NATIVE_SESSION_TOKEN.into()),
            |probe: &mut CliSessionProbe| probe.present_id_pointer = "data/id".into(),
            |probe: &mut CliSessionProbe| probe.missing_exit_code = 0,
            |probe: &mut CliSessionProbe| probe.missing_stderr_line = String::new(),
            |probe: &mut CliSessionProbe| probe.missing_stderr_line = "a\nb".into(),
        ] {
            let mut settings = base.clone();
            edit(settings.session_probe.as_mut().unwrap());
            assert!(validate_invocation(&settings).is_err());
        }
        for name in ["HOME", "PATH", "XDG_DATA_HOME", "LANG", "BAD=NAME"] {
            let mut settings = base.clone();
            settings.environment.set.insert(name.into(), "1".into());
            assert!(validate_invocation(&settings).is_err(), "{name}");
        }
        let mut settings = base.clone();
        settings
            .environment
            .set
            .insert("OPENCODE_EXTRA".into(), "a\0b".into());
        assert!(validate_invocation(&settings).is_err());
        // State paths stay below the state directory and never shadow another variable.
        assert!(!base.environment.state_paths.is_empty());
        for (name, path) in [
            ("OPENCODE_CONFIG_DIR", "../escape"),
            ("OPENCODE_CONFIG_DIR", "/absolute"),
            ("OPENCODE_CONFIG_DIR", ""),
            ("OPENCODE_DISABLE_PROJECT_CONFIG", "config"),
            ("XDG_DATA_HOME", "config"),
            ("HOME", "config"),
        ] {
            let mut settings = base.clone();
            settings.environment.state_paths.clear();
            settings
                .environment
                .state_paths
                .insert(name.into(), path.into());
            assert!(validate_invocation(&settings).is_err(), "{name}={path}");
        }
    }

    #[tokio::test]
    async fn opencode_resume_is_refused_before_launch_unless_the_probe_finds_the_session() {
        let (temp, backend) = fixture(CliKind::OpenCode, true);
        let sink: EventSink = Arc::new(|_| Ok(()));
        let missing = SessionRef {
            runtime: backend.metadata().runtime,
            state_realm: backend.state_realm().to_owned(),
            native_id: "ses_000000000000AAAAAAAAAAAAAA".into(),
        };
        let mut input = request(temp.path().to_path_buf());
        input.session = SessionRequest::Resume(missing.clone());
        let result = backend
            .execute(input.clone(), sink.clone(), CancellationToken::new())
            .await;
        assert!(
            matches!(&result.outcome, ExecutionOutcome::Failed(BackendError::ExecutionFailed { code, .. }) if code == "native_session_missing")
        );
        assert_eq!(result.dispatch, DispatchStatus::ProvenUnstarted);
        assert!(!temp.path().join("input").exists());
        // A probe failure other than the declared missing report never counts as absence or presence.
        std::fs::write(temp.path().join("probe_broken"), "").unwrap();
        let result = backend
            .execute(input.clone(), sink.clone(), CancellationToken::new())
            .await;
        assert!(
            matches!(&result.outcome, ExecutionOutcome::Failed(BackendError::ExecutionFailed { code, .. }) if code == "native_session_unverifiable")
        );
        input.session = SessionRequest::New;
        let result = backend.execute(input, sink, CancellationToken::new()).await;
        assert!(
            matches!(&result.outcome, ExecutionOutcome::Failed(BackendError::ExecutionFailed { code, .. }) if code == "native_session_unverifiable")
        );
        assert_eq!(result.dispatch, DispatchStatus::ProvenUnstarted);
        assert!(!temp.path().join("input").exists());
    }
}
