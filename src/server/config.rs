//! Trusted JSON configuration and protected local credential supply.

use std::{
    fs::File,
    io::Read,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use serde::Deserialize;
use zeroize::Zeroizing;

pub mod doctor;

use super::{Server, ServerError, ServerLimits, decode_secret};
use crate::{
    access::{
        AccessLimits, ClientAccessControl, ClientRegistration, CredentialSecret, ExecutionProfile,
        Scope,
    },
    application::{BackendProfile, RetentionConfig, RunLimits, RunService},
    core::ExecutionBackend,
    runtimes::{
        cli::{CliBackend, CliSettings},
        dummy::{DummyBackend, DummyScenario},
    },
    storage::Namespace,
    workspace::{WorkspaceConfig, WorkspaceRegistry},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Configuration {
    schema_version: u32,
    listen: SocketAddr,
    database: PathBuf,
    access: AccessSettings,
    run: RunSettings,
    transport: TransportSettings,
    clients: Vec<ClientSettings>,
    profiles: Vec<ProfileSettings>,
    #[serde(default)]
    resource_groups: Vec<ResourceGroup>,
    #[serde(default)]
    delivery: Option<crate::delivery::DeliveryConfig>,
    #[serde(default)]
    retention: Option<RetentionSettings>,
    #[serde(default)]
    workspaces: Option<WorkspaceConfig>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessSettings {
    max_request_bytes: usize,
    max_skill_bytes: usize,
    max_identifier_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResourceGroup {
    id: String,
    max_concurrent: i64,
}

// Omission preserves existing policy; an explicit null must not silently remove a limit.
fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunSettings {
    max_outstanding: usize,
    max_workers: usize,
    database_queue: usize,
    event_buffer: usize,
    max_events_per_run: usize,
    max_event_bytes: usize,
    max_result_bytes: usize,
    max_page_size: usize,
    run_timeout_ms: u64,
    #[serde(default, deserialize_with = "present")]
    queue_timeout_ms: Option<i64>,
    cleanup_grace_ms: u64,
    poll_interval_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransportSettings {
    max_request_bytes: usize,
    max_response_bytes: usize,
    max_header_bytes: usize,
    max_inflight: usize,
    max_connections: usize,
    connection_idle_timeout_ms: u64,
    connection_max_lifetime_ms: u64,
    requests_per_second: u32,
    burst: u32,
    request_timeout_ms: u64,
    shutdown_grace_ms: u64,
    max_mcp_sessions: usize,
    mcp_session_idle_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientSettings {
    credential_id: String,
    generation: String,
    secret_file: PathBuf,
    owner_id: String,
    client_id: String,
    scopes: Vec<Scope>,
    profiles: Vec<String>,
    #[serde(default)]
    managed_workspace_ids: Vec<String>,
    #[serde(default)]
    destinations: Vec<String>,
    #[serde(default)]
    reconciliation_destinations: Vec<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileSettings {
    profile_id: String,
    #[serde(default, deserialize_with = "present")]
    resource_group: Option<String>,
    revision: String,
    workspaces: Vec<String>,
    max_input_bytes: usize,
    #[serde(default)]
    scenario: Option<Scenario>,
    #[serde(default)]
    cli: Option<CliSettings>,
    #[serde(default, deserialize_with = "native_schema")]
    native_result_schema: Option<serde_json::Value>,
}
fn native_schema<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    let schema = serde_json::Value::deserialize(d)?;
    if schema.is_null() {
        return Err(serde::de::Error::custom("expected a native schema"));
    }
    Ok(Some(schema))
}
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Scenario {
    Success,
    DelayedSuccess,
    StructuredSuccess,
    Warning,
    MixedWarnings,
    PartialWarnings,
    Incomplete,
    Failure,
}

/// Checked assembly inputs with separate authentication and optional replay secrets.
pub struct PreparedServer {
    common: Common,
    profiles: Vec<BackendProfile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RetentionSettings {
    result_event_retention_ms: Option<u64>,
    input_retention_ms: Option<u64>,
    request_digest_key_file: Option<PathBuf>,
}
struct Common {
    capacity: crate::storage::capacity::CapacityPolicy,
    inputs: Option<crate::storage::inputs::InputPolicy>,
    listen: SocketAddr,
    database: PathBuf,
    access: Arc<ClientAccessControl>,
    runs: RunLimits,
    transport: ServerLimits,
    delivery: Option<crate::delivery::DeliveryConfig>,
    retention: Option<RetentionConfig>,
    workspaces: Option<WorkspaceConfig>,
}

// Separate structural and shared failures from profile-local installation checks.
fn load_common(path: &Path) -> Result<(Common, Vec<ProfileSettings>), String> {
    let root = path.parent().unwrap_or(Path::new("."));
    if !path.is_file() {
        return Err("config_unavailable".into());
    }
    let file = File::open(path).map_err(|_| "config_unavailable")?;
    let mut bytes = Vec::new();
    file.take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "config_unavailable")?;
    if bytes.len() > 1024 * 1024 {
        return Err("config_too_large".into());
    }
    // Never expose serde messages: they can contain credential values or operator paths.
    let value = crate::validation::parse_unique_json(&bytes)
        .map_err(|e| format!("invalid_json:{}:{}", e.line(), e.column()))?;
    let config: Configuration = serde_json::from_value(value).map_err(|_| {
        match serde_json::from_slice::<Configuration>(&bytes) {
            Err(e) => format!("invalid_field:{}:{}", e.line(), e.column()),
            Ok(_) => "invalid_field".to_owned(),
        }
    })?;
    if config.schema_version != 1
        || !config.listen.ip().is_loopback()
        || config.listen.port() == 0
        || config.database.as_os_str().is_empty()
        || config.clients.is_empty()
        || config.profiles.is_empty()
    {
        return Err("invalid_server_settings".into());
    }
    let mut capacity = crate::storage::capacity::CapacityPolicy::default();
    if let Some(timeout) = config.run.queue_timeout_ms {
        let now = crate::storage::service::wall_clock_ms().map_err(|_| "clock_unavailable")?;
        if timeout <= 0 || now.checked_add(timeout).is_none() {
            return Err("invalid_queue_timeout".into());
        }
        capacity.queue_timeout_ms = Some(timeout);
    }
    for group in config.resource_groups {
        if !crate::access::valid_identifier(&group.id)
            || group.id.len() > config.access.max_identifier_bytes
            || group.max_concurrent <= 0
            || capacity
                .groups
                .insert(group.id, group.max_concurrent)
                .is_some()
        {
            return Err("invalid_resource_group".into());
        }
    }
    for profile in &config.profiles {
        if let Some(id) = &profile.resource_group {
            if !capacity.groups.contains_key(id) {
                return Err("unknown_resource_group".into());
            }
            capacity
                .profiles
                .insert(profile.profile_id.clone(), id.clone());
        }
    }
    let mut retention = None;
    let mut inputs = None;
    if let Some(settings) = config.retention {
        retention = settings
            .result_event_retention_ms
            .map(|result_event_retention_ms| RetentionConfig {
                result_event_retention_ms,
            });
        if retention
            .as_ref()
            .is_some_and(|r| r.milliseconds().is_err())
        {
            return Err("invalid_retention".into());
        }
        if let Some(file) = settings.request_digest_key_file {
            let key = read_secret(&root.join(file))?;
            let retention_ms = settings
                .input_retention_ms
                .map(|ms| {
                    RetentionConfig {
                        result_event_retention_ms: ms,
                    }
                    .milliseconds()
                })
                .transpose()
                .map_err(|_| "invalid_retention")?;
            inputs = Some(crate::storage::inputs::InputPolicy { key, retention_ms });
        } else if settings.input_retention_ms.is_some() || retention.is_none() {
            return Err("invalid_retention".into());
        }
    }
    if config.delivery.as_ref().is_some_and(|delivery| {
        !delivery.validate(
            config.access.max_identifier_bytes,
            config.run.max_event_bytes,
        )
    }) || config.clients.iter().any(|client| {
        client.destinations.iter().any(|id| {
            config.delivery.as_ref().is_none_or(|delivery| {
                !delivery
                    .destinations
                    .iter()
                    .any(|destination| destination.id == *id)
            })
        })
    }) {
        return Err("invalid_delivery".into());
    }
    let mut workspaces = config.workspaces;
    if let Some(workspaces) = &mut workspaces {
        workspaces.resolve_relative(root);
        WorkspaceRegistry::prepare(workspaces.clone(), Path::new("."))
            .map_err(|_| "invalid_workspace")?;
    }
    let r = config.run;
    let runs = RunLimits {
        max_outstanding: r.max_outstanding,
        max_workers: r.max_workers,
        database_queue: r.database_queue,
        event_buffer: r.event_buffer,
        max_events_per_run: r.max_events_per_run,
        max_event_bytes: r.max_event_bytes,
        max_result_bytes: r.max_result_bytes,
        max_page_size: r.max_page_size,
        run_timeout: Duration::from_millis(r.run_timeout_ms),
        cleanup_grace: Duration::from_millis(r.cleanup_grace_ms),
        poll_interval: Duration::from_millis(r.poll_interval_ms),
    };

    let t = config.transport;
    let transport = ServerLimits {
        max_request_bytes: t.max_request_bytes,
        max_response_bytes: t.max_response_bytes,
        max_header_bytes: t.max_header_bytes,
        max_inflight: t.max_inflight,
        max_connections: t.max_connections,
        connection_idle_timeout: Duration::from_millis(t.connection_idle_timeout_ms),
        connection_max_lifetime: Duration::from_millis(t.connection_max_lifetime_ms),
        requests_per_second: t.requests_per_second,
        burst: t.burst,
        request_timeout: Duration::from_millis(t.request_timeout_ms),
        shutdown_grace: Duration::from_millis(t.shutdown_grace_ms),
        max_mcp_sessions: t.max_mcp_sessions,
        mcp_session_idle: Duration::from_millis(t.mcp_session_idle_ms),
    };
    let response_min = r
        .max_event_bytes
        .checked_mul(r.max_page_size)
        .map(|n| n.max(r.max_result_bytes))
        .map(|n| {
            n.max(
                config
                    .delivery
                    .as_ref()
                    .map_or(0, |delivery| delivery.max_payload_bytes),
            )
        })
        .and_then(|n| n.checked_mul(16))
        .and_then(|n| n.checked_add(8192))
        .ok_or("response_limit_overflow")?;
    if !transport.validate()
        || transport.max_request_bytes < config.access.max_request_bytes.saturating_add(4096)
        || transport.max_response_bytes < response_min
    {
        return Err("invalid_transport_limits".into());
    }
    let grants = config.profiles.iter().map(|p| {
        ExecutionProfile::for_runtime(
            p.profile_id.clone(),
            p.cli.as_ref().map_or("dummy", |cli| cli.kind.runtime()),
            p.workspaces.clone(),
            p.max_input_bytes,
        )
    });
    let registrations = config
        .clients
        .into_iter()
        .map(|c| {
            #[cfg(target_os = "linux")]
            for id in &c.managed_workspace_ids {
                let policy = workspaces
                    .as_ref()
                    .and_then(|cfg| cfg.entries.iter().find(|entry| entry.id == *id));
                if !matches!(policy.map(|entry| &entry.location),
                    Some(crate::workspace::WorkspaceLocation::Prepared {owner_id,client_id,..})
                    if *owner_id == c.owner_id && *client_id == c.client_id)
                {
                    return Err("invalid_workspace_grant");
                }
            }
            let secret = read_secret(&root.join(c.secret_file))?;
            if inputs.as_ref().is_some_and(|p| {
                bool::from(subtle::ConstantTimeEq::ct_eq(
                    p.key.as_slice(),
                    secret.as_slice(),
                ))
            }) {
                return Err("shared_digest_key");
            }
            Ok(ClientRegistration::new(
                c.credential_id,
                CredentialSecret::new(*secret),
                Namespace {
                    owner_id: c.owner_id,
                    client_id: c.client_id,
                },
                c.scopes,
                c.profiles,
            )
            .with_generation(c.generation)
            .with_managed_workspace_ids(c.managed_workspace_ids)
            .with_destinations(c.destinations)
            .with_reconciliation_destinations(c.reconciliation_destinations))
        })
        .collect::<Result<Vec<_>, &'static str>>()?;
    let a = config.access;
    let access = Arc::new(
        ClientAccessControl::new(
            registrations,
            grants,
            AccessLimits {
                max_request_bytes: a.max_request_bytes,
                max_skill_bytes: a.max_skill_bytes,
                max_identifier_bytes: a.max_identifier_bytes,
            },
        )
        .map_err(|_| "invalid_access_settings")?,
    );

    Ok((
        Common {
            capacity,
            listen: config.listen,
            database: root.join(config.database),
            access,
            runs,
            transport,
            delivery: config.delivery,
            retention,
            inputs,
            workspaces,
        },
        config.profiles,
    ))
}

impl ProfileSettings {
    fn prepare(
        self,
        root: &Path,
        common: &Common,
    ) -> Result<(BackendProfile, Option<Arc<CliBackend>>), &'static str> {
        let mut cli_backend = None;
        let backend: Arc<dyn ExecutionBackend> = match (self.scenario, self.cli) {
            (Some(scenario), None) if self.native_result_schema.is_none() => {
                let scenario = match scenario {
                    Scenario::Success => DummyScenario::Success,
                    Scenario::DelayedSuccess => DummyScenario::DelayedSuccess,
                    Scenario::StructuredSuccess => DummyScenario::StructuredSuccess,
                    Scenario::Warning => DummyScenario::Warning,
                    Scenario::MixedWarnings => DummyScenario::MixedWarnings,
                    Scenario::PartialWarnings => DummyScenario::PartialWarnings,
                    Scenario::Incomplete => DummyScenario::Incomplete,
                    Scenario::Failure => DummyScenario::Failure,
                };
                Arc::new(DummyBackend::new(scenario, 0))
            }
            (None, Some(mut cli)) => {
                cli.program = root.join(cli.program);
                cli.helper_program = root.join(cli.helper_program);
                let mut backend = CliBackend::new(cli)?;
                if let Some(schema) = self.native_result_schema {
                    if common.runs.max_result_bytes < crate::validation::MIN_VALIDATED_RESULT_BYTES
                    {
                        return Err("result_limit_too_small");
                    }
                    backend.enable_native_schema(schema)?;
                }
                let backend = Arc::new(backend);
                cli_backend = Some(backend.clone());
                backend
            }
            _ => return Err("invalid_backend_choice"),
        };
        if backend
            .cleanup_budget()
            .is_some_and(|budget| budget >= common.runs.cleanup_grace)
        {
            return Err("cleanup_grace_too_short");
        }
        if common.runs.max_events_per_run < backend.minimum_events() {
            return Err("event_limit_too_small");
        }
        if backend.requires_workspace() && common.workspaces.is_none() {
            return Err("workspace_required");
        }
        if let Some(workspaces) = &common.workspaces {
            for id in &self.workspaces {
                let entry = workspaces.entries.iter().find(|entry| entry.id == *id);
                if (backend.requires_workspace() && entry.is_none())
                    || entry.is_some_and(|entry| {
                        entry.access == crate::workspace::WorkspaceAccess::SharedRead
                            && !backend.supports_shared_read()
                    })
                {
                    return Err("invalid_profile_workspace");
                }
            }
        }
        Ok((
            BackendProfile {
                profile_id: self.profile_id,
                revision: self.revision,
                state_realm: backend.state_realm().to_owned(),
                backend,
            },
            cli_backend,
        ))
    }
}

impl PreparedServer {
    /// Loads paths relative to the configuration file, never relative to a client request.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ServerError> {
        let path = path.as_ref();
        let root = path.parent().unwrap_or(Path::new("."));
        let (common, settings) =
            load_common(path).map_err(|_| ServerError::InvalidConfiguration)?;
        let profiles = settings
            .into_iter()
            .map(|p| {
                p.prepare(root, &common)
                    .map(|(profile, _)| profile)
                    .map_err(|_| ServerError::InvalidConfiguration)
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { common, profiles })
    }
    /// Upgrades a stopped, previously initialized database after checking its configured owner and keys.
    pub fn migrate_to_v2(self) -> Result<(), ServerError> {
        self.migrate_stopped().map_err(ServerError::Service)
    }

    fn migrate_stopped(self) -> Result<(), crate::application::ServiceError> {
        use crate::{
            application::{ServiceError, lock_database_file, owned_states},
            storage::SqliteStore,
        };
        let (guard, path) = lock_database_file(&self.common.database, false)?;
        let registry = self
            .common
            .workspaces
            .map(|config| WorkspaceRegistry::prepare(config, Path::new(".")))
            .transpose()?;
        let mut store = SqliteStore::open_read_only(&path, registry.as_ref())?;
        store.configure_inputs(self.common.inputs)?;
        store.verify_capacity(&self.common.capacity)?;
        if let Some(registry) = registry {
            let states = owned_states(&self.profiles)?;
            #[cfg(target_os = "linux")]
            registry.check_paths(&path, &states)?;
            registry
                .inspect_storage(&path, &states, &store)
                .map_err(|_| ServiceError::InvalidConfiguration)?;
        } else if store.has_unsettled_workspace_jobs()? {
            return Err(ServiceError::InvalidConfiguration);
        }
        drop(store);
        SqliteStore::migrate_v2(&path)?;
        guard.release()?;
        Ok(())
    }

    /// Opens offline maintenance over the configured database with the daemon's exclusive locks.
    pub fn maintenance(self) -> Result<crate::maintenance::Maintenance, ServerError> {
        crate::maintenance::Maintenance::open(
            &self.common.database,
            &self.profiles,
            self.common.workspaces,
        )
        .map_err(ServerError::Service)
    }
    pub async fn start(self) -> Result<Server, ServerError> {
        // load_common already validated the address, transport limits and response budget.
        // Keep the actual socket, not a racy availability probe, before enrolling any roots.
        if super::unsafe_sdk_logging_enabled() {
            return Err(ServerError::InvalidConfiguration);
        }
        let listener = tokio::net::TcpListener::bind(self.common.listen)
            .await
            .map_err(|_| ServerError::Bind)?;
        let service = RunService::open_with_policies(
            self.common.database,
            self.common.access,
            self.profiles,
            self.common.runs,
            self.common.delivery,
            crate::application::ServicePolicies {
                retention: self.common.retention,
                inputs: self.common.inputs,
                capacity: self.common.capacity,
            },
            self.common.workspaces,
        )
        .await
        .map_err(ServerError::Service)?;
        Server::from_listener(listener, service, self.common.transport)
    }
}
fn read_secret(path: &Path) -> Result<Zeroizing<[u8; 32]>, &'static str> {
    let meta = std::fs::symlink_metadata(path).map_err(|_| "secret_unavailable")?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err("invalid_secret_file");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err("secret_permissions");
        }
    }
    let mut bytes = Zeroizing::new(Vec::new());
    File::open(path)
        .map_err(|_| "secret_unavailable")?
        .take(67)
        .read_to_end(&mut bytes)
        .map_err(|_| "secret_unavailable")?;
    let text = std::str::from_utf8(&bytes).map_err(|_| "secret_encoding")?;
    let text = text.strip_suffix('\n').unwrap_or(text);
    let text = text.strip_suffix('\r').unwrap_or(text);
    decode_secret(text).ok_or("secret_encoding")
}
