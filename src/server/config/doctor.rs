//! Offline checks. Database inspection is opt-in and never claims or reconciles ownership.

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
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace: Option<String>,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

/// Contains only validated identifiers and diagnostic labels, never command output.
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
            workspace: None,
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
            if let Some(id) = &check.workspace {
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
    name: &str,
    report: &mut Report,
) -> Result<bool, &'static str> {
    let read = libc::R_OK | libc::X_OK;
    let write = read | libc::W_OK;
    if !cli.state_directory().is_some_and(|p| accessible(p, write)) {
        return Err("state_access_denied");
    }
    let registry = common.workspaces.as_ref().ok_or("workspace_required")?;
    if !accessible(&registry.ownership_directory, write) {
        return Err("ownership_access_denied");
    }
    let mut passed = true;
    for entry in &registry.entries {
        if !selected.contains(&entry.id) {
            continue;
        }
        let (path, managed, prepared) = match &entry.location {
            WorkspaceLocation::Existing { path } => (path, false, false),
            WorkspaceLocation::Managed { root, .. } => (root, true, false),
            WorkspaceLocation::Prepared { root, .. } => (root, false, true),
        };
        let (status, reason) = if !accessible(path, if managed || prepared { write } else { read })
        {
            ("failed", "workspace_access_denied")
        } else if !path.canonicalize().is_ok_and(|p| {
            (prepared || crate::workspace::prepared::reject_reserved_tree(&p).is_ok())
                && cli.workspace_allowed(&p)
        }) {
            ("failed", "unsupported_workspace_configuration")
        } else if prepared {
            ("skipped", "prepared_child_not_checked")
        } else if managed {
            // Only the root exists before a managed session is materialized.
            ("skipped", "managed_session_not_checked")
        } else {
            continue;
        };
        passed &= status != "failed";
        report.ok &= status != "failed";
        report.checks.push(Check {
            check: "workspace",
            profile: Some(name.to_owned()),
            workspace: Some(entry.id.clone()),
            status,
            reason: Some(reason.to_owned()),
        });
    }
    Ok(passed)
}

/// Check a trusted local configuration. Only explicit probes may invoke version commands.
pub async fn inspect(path: &Path, selected: Option<&str>, probe: bool) -> Report {
    inspect_with_storage(path, selected, probe, false).await
}

/// With storage enabled, the operator must stop all writers before inspecting the snapshot.
pub async fn inspect_with_storage(
    path: &Path,
    selected: Option<&str>,
    probe: bool,
    storage: bool,
) -> Report {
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
            Ok(mode) => {
                report.record("supervision", None, "ok", mode);
                true
            }
            Err(reason) => {
                let status = match reason {
                    "identity_handshake_failed"
                    | "probe_cleanup_unknown"
                    | "cgroup_policy_unknown" => "unknown",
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
    let selected_count = profiles.len();
    let mut backends = Vec::new();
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
            Ok((backend, cli)) => {
                if storage {
                    backends.push(backend);
                }
                cli
            }
            Err(reason) => {
                report.record("profile", name, "failed", Some(reason));
                continue;
            }
        };
        #[cfg(target_os = "linux")]
        if let Some(backend) = &cli {
            match check_access(&common, &workspaces, backend, &id, &mut report) {
                Ok(true) => (),
                Ok(false) => continue,
                Err(reason) => {
                    report.record("profile", name, "failed", Some(reason));
                    continue;
                }
            }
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
            Ok(_) => report.record(
                "versions",
                name,
                "ok",
                cli.unpinned().then_some("cli_version_unpinned"),
            ),
            Err(reason) => report.record("versions", name, "failed", Some(reason)),
        }
    }
    if storage {
        let check = || {
            let registry = common
                .workspaces
                .map(|config| super::WorkspaceRegistry::prepare(config, Path::new(".")))
                .transpose()
                .map_err(|_| "owner_unverified")?;
            let mut store = crate::storage::SqliteStore::diagnostic_snapshot(
                &common.database,
                registry.as_ref(),
            )?;
            store
                .configure_inputs(common.inputs)
                .map_err(|_| "input_policy_unverified")?;
            store
                .verify_capacity(&common.capacity)
                .map_err(|_| "capacity_binding_mismatch")?;
            if let Some(registry) = registry {
                if backends.len() != selected_count {
                    return Err("owner_unverified");
                }
                let states =
                    crate::application::owned_states(&backends).map_err(|_| "owner_unverified")?;
                #[cfg(target_os = "linux")]
                registry
                    .check_paths(&common.database, &states)
                    .map_err(|_| "owner_unverified")?;
                registry.inspect_storage(&common.database, &states, &store)?;
            } else if store
                .has_unsettled_workspace_jobs()
                .map_err(|_| "database_unverified")?
            {
                return Err("workspace_required");
            }
            Ok(())
        };
        match check() {
            Ok(()) => report.record("storage", None, "ok", None),
            Err(reason) => {
                let status = match reason {
                    "database_incompatible"
                    | "owner_mismatch"
                    | "journal_mismatch"
                    | "workspace_in_use"
                    | "capacity_binding_mismatch" => "failed",
                    _ => "unknown",
                };
                report.record("storage", None, status, Some(reason));
            }
        }
    }
    report
}
