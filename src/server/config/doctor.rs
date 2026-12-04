//! Offline configuration checks. No service, database or workspace ownership is opened here.

use std::path::Path;

use serde::Serialize;
use tokio_util::sync::CancellationToken;

#[cfg(target_os = "linux")]
use super::Common;
use super::load_common;
#[cfg(target_os = "linux")]
use crate::{core::ExecutionBackend, runtimes::cli::CliBackend, workspace::WorkspaceLocation};

#[derive(Serialize)]
struct Check {
    check: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

/// Contains only validated profile IDs and fixed diagnostic labels, never command output.
#[derive(Serialize)]
pub struct Report {
    ok: bool,
    os: &'static str,
    architecture: &'static str,
    checks: Vec<Check>,
}

impl Report {
    pub fn passed(&self) -> bool {
        self.ok
    }

    fn record(
        &mut self,
        check: &'static str,
        profile: Option<&str>,
        status: &'static str,
        reason: Option<&str>,
    ) {
        self.ok &= !matches!(status, "failed" | "unknown");
        self.checks.push(Check {
            check,
            profile: profile.map(str::to_owned),
            status,
            reason: reason.map(str::to_owned),
        });
    }
}

impl std::fmt::Display for Report {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "{} {}", self.os, self.architecture)?;
        for check in &self.checks {
            if let Some(id) = &check.profile {
                write!(f, "[{id}] ")?;
            }
            write!(f, "{}: {}", check.check, check.status)?;
            if let Some(reason) = &check.reason {
                write!(f, " ({reason})")?;
            }
            writeln!(f)?;
        }
        f.write_str(if self.ok {
            "Checks passed"
        } else {
            "Checks failed"
        })
    }
}

#[cfg(target_os = "linux")]
fn accessible(path: &Path, mode: libc::c_int) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: The path is NUL-terminated. This check uses effective IDs and creates no files.
    unsafe { libc::faccessat(libc::AT_FDCWD, path.as_ptr(), mode, libc::AT_EACCESS) == 0 }
}

#[cfg(target_os = "linux")]
fn check_access(
    common: &Common,
    selected: &[String],
    cli: &CliBackend,
) -> Result<(), &'static str> {
    let read = libc::R_OK | libc::X_OK;
    let write = read | libc::W_OK;
    if !cli.state_directory().is_some_and(|p| accessible(p, write)) {
        return Err("state_access_denied");
    }
    let registry = common.workspaces.as_ref().ok_or("workspace_required")?;
    if !accessible(&registry.ownership_directory, write) {
        return Err("ownership_access_denied");
    }
    for entry in &registry.entries {
        if selected.contains(&entry.id) {
            let allowed = match &entry.location {
                WorkspaceLocation::Existing { path } => accessible(path, read),
                WorkspaceLocation::Managed { root, .. } => accessible(root, write),
            };
            if !allowed {
                return Err("workspace_access_denied");
            }
        }
    }
    Ok(())
}

/// Check a trusted local configuration. Only explicit probes may invoke version commands.
pub async fn inspect(path: &Path, selected: Option<&str>, probe: bool) -> Report {
    let mut report = Report {
        ok: true,
        os: std::env::consts::OS,
        architecture: std::env::consts::ARCH,
        checks: Vec::new(),
    };
    let (common, mut profiles) = match load_common(path) {
        Ok(settings) => settings,
        Err(reason) => {
            report.record("configuration", None, "failed", Some(&reason));
            return report;
        }
    };
    // These checks normally happen when starting the service, not during offline maintenance.
    if common.runs.validate().is_err() {
        report.record("configuration", None, "failed", Some("invalid_run_limits"));
        return report;
    }
    if !common.access.supports_service_ids() {
        report.record(
            "configuration",
            None,
            "failed",
            Some("identifier_limit_too_small"),
        );
        return report;
    }
    report.record("configuration", None, "ok", None);
    if let Some(id) = selected {
        profiles.retain(|p| p.profile_id == id);
        if profiles.is_empty() {
            report.record("profile", None, "failed", Some("profile_not_found"));
            return report;
        }
    }
    let supervision = if profiles.iter().any(|p| p.cli.is_some()) {
        match crate::process::diagnose_supervision().await {
            Ok(()) => {
                report.record("supervision", None, "ok", None);
                true
            }
            Err(reason) => {
                let status = match reason {
                    "identity_handshake_failed" | "probe_cleanup_unknown" => "unknown",
                    _ => "failed",
                };
                report.record("supervision", None, status, Some(reason));
                false
            }
        }
    } else {
        report.record("supervision", None, "not_applicable", None);
        false
    };
    let root = path.parent().unwrap_or(Path::new("."));
    for profile in profiles {
        let version_only = profile
            .cli
            .as_ref()
            .is_some_and(|cli| cli.version.args == ["--version"]);
        #[cfg(target_os = "linux")]
        let workspaces = profile.workspaces.clone();
        let id = profile.profile_id.clone();
        let name = Some(id.as_str());
        if profile.revision.is_empty() {
            report.record("profile", name, "failed", Some("invalid_profile_revision"));
            continue;
        }
        let cli = match profile.prepare(root, &common) {
            Ok((_, cli)) => cli,
            Err(reason) => {
                report.record("profile", name, "failed", Some(reason));
                continue;
            }
        };
        #[cfg(target_os = "linux")]
        if let Some(backend) = &cli
            && let Err(reason) = check_access(&common, &workspaces, backend)
        {
            report.record("profile", name, "failed", Some(reason));
            continue;
        }
        report.record("profile", name, "ok", None);
        let Some(cli) = cli else {
            report.record("versions", name, "not_applicable", None);
            continue;
        };
        if !probe || !supervision {
            report.record(
                "versions",
                name,
                "skipped",
                Some(if probe {
                    "supervision_failed"
                } else {
                    "not_requested"
                }),
            );
            continue;
        }
        // A daemon profile can define other version commands. Do not interpret them as safe diagnostics.
        if !version_only {
            report.record("versions", name, "failed", Some("unsupported_probe_args"));
            continue;
        }
        match cli.probe(CancellationToken::new()).await {
            Ok(None) => report.record("versions", name, "ok", None),
            Ok(Some(_)) => report.record("versions", name, "ok", Some("cli_version_unpinned")),
            Err(reason) => report.record("versions", name, "failed", Some(reason)),
        }
    }
    report
}
