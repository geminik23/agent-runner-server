CREATE TABLE namespaces (
    owner_id TEXT NOT NULL CHECK (length(owner_id) > 0),
    client_id TEXT NOT NULL CHECK (length(client_id) > 0),
    PRIMARY KEY (owner_id, client_id)
) WITHOUT ROWID;

CREATE TABLE skill_versions (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    skill_id TEXT NOT NULL CHECK (length(skill_id) > 0),
    version TEXT NOT NULL CHECK (length(version) > 0),
    markdown TEXT NOT NULL CHECK (typeof(markdown) = 'text'),
    PRIMARY KEY (owner_id, client_id, skill_id, version),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id)
) WITHOUT ROWID;

CREATE TRIGGER skill_versions_immutable
BEFORE UPDATE ON skill_versions
BEGIN
    SELECT RAISE(ABORT, 'skill versions are immutable');
END;

CREATE TRIGGER skill_versions_no_replacement
BEFORE INSERT ON skill_versions
WHEN EXISTS (
    SELECT 1 FROM skill_versions
    WHERE owner_id = NEW.owner_id AND client_id = NEW.client_id
      AND skill_id = NEW.skill_id AND version = NEW.version
      AND CAST(markdown AS BLOB) <> CAST(NEW.markdown AS BLOB)
)
BEGIN
    SELECT RAISE(ABORT, 'skill versions are immutable');
END;

CREATE TRIGGER skill_versions_no_delete
BEFORE DELETE ON skill_versions
BEGIN
    SELECT RAISE(ABORT, 'skill versions are retained');
END;

CREATE TABLE sessions (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    session_id TEXT NOT NULL CHECK (length(session_id) > 0),
    runtime TEXT NOT NULL CHECK (length(runtime) > 0),
    state_realm TEXT NOT NULL CHECK (length(state_realm) > 0),
    native_id TEXT CHECK (native_id IS NULL OR length(native_id) > 0),
    reserved_run_id TEXT,
    cleanup TEXT CHECK (cleanup IS NULL OR cleanup IN ('settled', 'uncertain')),
    disposition TEXT CHECK (disposition IS NULL OR disposition IN ('reusable', 'uncertain', 'not_started')),
    PRIMARY KEY (owner_id, client_id, session_id),
    UNIQUE (runtime, state_realm, native_id),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id),
    FOREIGN KEY (owner_id, client_id, reserved_run_id)
        REFERENCES runs (owner_id, client_id, run_id) DEFERRABLE INITIALLY DEFERRED
) WITHOUT ROWID;

CREATE TABLE runs (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL CHECK (length(run_id) > 0),
    session_id TEXT,
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) > 0),
    normalized_request BLOB NOT NULL,
    manifest BLOB NOT NULL,
    runtime TEXT NOT NULL CHECK (length(runtime) > 0),
    synthetic INTEGER NOT NULL CHECK (synthetic IN (0, 1)),
    scenario TEXT,
    state TEXT NOT NULL CHECK (state IN ('queued', 'preparing', 'running', 'validating', 'succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')),
    PRIMARY KEY (owner_id, client_id, run_id),
    UNIQUE (owner_id, client_id, idempotency_key),
    CHECK (synthetic = 0 OR (scenario IS NOT NULL AND length(scenario) > 0)),
    CHECK (runtime <> 'dummy' OR synthetic = 1),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id),
    FOREIGN KEY (owner_id, client_id, session_id) REFERENCES sessions (owner_id, client_id, session_id)
) WITHOUT ROWID;

CREATE TABLE attempts (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL CHECK (length(attempt_id) > 0),
    state TEXT NOT NULL CHECK (state IN ('queued', 'preparing', 'running', 'validating', 'succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')),
    spawn_intent INTEGER NOT NULL DEFAULT 0 CHECK (spawn_intent IN (0, 1)),
    cleanup TEXT CHECK (cleanup IS NULL OR cleanup IN ('settled', 'uncertain')),
    disposition TEXT CHECK (disposition IS NULL OR disposition IN ('not_applicable', 'reusable', 'uncertain')),
    process_pid INTEGER CHECK (process_pid IS NULL OR process_pid > 1),
    process_start TEXT CHECK ((process_pid IS NULL) = (process_start IS NULL)),
    PRIMARY KEY (owner_id, client_id, run_id, attempt_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE TABLE run_skills (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    skill_id TEXT NOT NULL,
    version TEXT NOT NULL,
    position INTEGER NOT NULL DEFAULT 0 CHECK (position >= 0),
    PRIMARY KEY (owner_id, client_id, run_id, skill_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, skill_id, version) REFERENCES skill_versions (owner_id, client_id, skill_id, version)
) WITHOUT ROWID;

CREATE TABLE hook_bindings (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    binding_id TEXT NOT NULL CHECK (length(binding_id) > 0),
    hook_revision TEXT NOT NULL CHECK (length(hook_revision) > 0),
    destination_revision TEXT NOT NULL CHECK (length(destination_revision) > 0),
    projection BLOB NOT NULL,
    PRIMARY KEY (owner_id, client_id, run_id, binding_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE TABLE events (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    event_id TEXT NOT NULL CHECK (length(event_id) > 0),
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    kind TEXT NOT NULL CHECK (length(kind) > 0),
    payload BLOB NOT NULL,
    PRIMARY KEY (owner_id, client_id, event_id),
    UNIQUE (owner_id, client_id, run_id, event_id),
    UNIQUE (owner_id, client_id, run_id, sequence),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE UNIQUE INDEX one_terminal_event_per_run
ON events (owner_id, client_id, run_id) WHERE kind = 'run.finished';

CREATE TABLE results (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    revision TEXT NOT NULL CHECK (length(revision) > 0),
    payload BLOB NOT NULL,
    evidence BLOB
    CHECK (evidence IS NULL OR (typeof(evidence) = 'blob' AND length(evidence) <= 2048)),
    PRIMARY KEY (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE TABLE delivery_intents (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL CHECK (length(delivery_id) > 0),
    run_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    payload BLOB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'leased', 'retry_pending', 'succeeded', 'failed', 'uncertain', 'skipped')),
    PRIMARY KEY (owner_id, client_id, delivery_id),
    UNIQUE (owner_id, client_id, event_id, binding_id),
    FOREIGN KEY (owner_id, client_id, run_id, event_id) REFERENCES events (owner_id, client_id, run_id, event_id),
    FOREIGN KEY (owner_id, client_id, run_id, binding_id) REFERENCES hook_bindings (owner_id, client_id, run_id, binding_id)
) WITHOUT ROWID;

CREATE TABLE inbox_items (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    inbox_id TEXT NOT NULL CHECK (length(inbox_id) > 0),
    run_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    payload BLOB NOT NULL,
    PRIMARY KEY (owner_id, client_id, inbox_id),
    UNIQUE (owner_id, client_id, run_id, event_id),
    FOREIGN KEY (owner_id, client_id, run_id, event_id) REFERENCES events (owner_id, client_id, run_id, event_id)
) WITHOUT ROWID;

-- Durable service admission and claims.
CREATE TABLE service_sessions (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    profile_revision TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    PRIMARY KEY (owner_id, client_id, session_id),
    FOREIGN KEY (owner_id, client_id, session_id)
        REFERENCES sessions (owner_id, client_id, session_id)
) WITHOUT ROWID;

CREATE TABLE service_jobs (
    queue_id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    credential_id TEXT NOT NULL,
    credential_generation TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    state_realm TEXT NOT NULL,
    deadline_ms INTEGER NOT NULL,
    -- Cleared on the first claim, even if recovery later returns the job to the queue.
    queue_deadline_ms INTEGER CHECK (queue_deadline_ms IS NULL OR (queue_deadline_ms <= deadline_ms AND claim_token IS NULL)),
    resource_group TEXT CHECK (resource_group IS NULL OR (length(resource_group) BETWEEN 1 AND 128 AND resource_group NOT GLOB '*[^a-zA-Z0-9_-]*')),
    claim_token TEXT,
    stop_cause TEXT CHECK (stop_cause IS NULL OR stop_cause IN ('cancelled', 'timed_out', 'interrupted')),
    independent_new_sessions INTEGER NOT NULL DEFAULT 0 CHECK (independent_new_sessions IN (0, 1)),
    UNIQUE (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id, attempt_id)
        REFERENCES attempts (owner_id, client_id, run_id, attempt_id)
);

CREATE INDEX service_jobs_queue ON service_jobs (queue_id, claim_token);
CREATE INDEX sessions_reserved_run ON sessions (owner_id, client_id, reserved_run_id) WHERE reserved_run_id IS NOT NULL;

-- The existing reservation is released atomically by settlement or offline maintenance.
-- A settled process with only its session quarantined no longer consumes execution capacity.
CREATE VIEW capacity_reservations AS
SELECT j.profile_id, j.resource_group, r.state = 'queued' AS queued,
       r.state NOT IN ('queued','preparing','running','validating') AS quarantined
FROM sessions s
JOIN service_jobs j ON j.owner_id=s.owner_id AND j.client_id=s.client_id AND j.run_id=s.reserved_run_id
JOIN runs r ON r.owner_id=j.owner_id AND r.client_id=j.client_id AND r.run_id=j.run_id
WHERE s.reserved_run_id IS NOT NULL
  AND (r.state IN ('queued','preparing','running','validating') OR s.cleanup IS NOT 'settled');

-- Skill selection and immutable prompt snapshots.
CREATE TABLE skills (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    skill_id TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, skill_id),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id)
) WITHOUT ROWID;

CREATE TABLE skill_policies (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    skill_id TEXT NOT NULL,
    version TEXT NOT NULL,
    required_capabilities TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, skill_id, version),
    FOREIGN KEY (owner_id, client_id, skill_id, version)
        REFERENCES skill_versions (owner_id, client_id, skill_id, version)
) WITHOUT ROWID;

CREATE TRIGGER skill_policy_capabilities_immutable
BEFORE UPDATE OF required_capabilities ON skill_policies
BEGIN
    SELECT RAISE(ABORT, 'skill capabilities are immutable');
END;

CREATE TABLE skill_defaults (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    skill_id TEXT NOT NULL,
    version TEXT NOT NULL,
    PRIMARY KEY (owner_id, client_id, position),
    UNIQUE (owner_id, client_id, skill_id),
    FOREIGN KEY (owner_id, client_id, skill_id, version)
        REFERENCES skill_versions (owner_id, client_id, skill_id, version)
) WITHOUT ROWID;

CREATE TABLE session_skills (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    skill_id TEXT NOT NULL,
    version TEXT NOT NULL,
    PRIMARY KEY (owner_id, client_id, session_id, position),
    UNIQUE (owner_id, client_id, session_id, skill_id),
    FOREIGN KEY (owner_id, client_id, session_id)
        REFERENCES sessions (owner_id, client_id, session_id),
    FOREIGN KEY (owner_id, client_id, skill_id, version)
        REFERENCES skill_versions (owner_id, client_id, skill_id, version)
) WITHOUT ROWID;

CREATE TABLE attempt_prompt_snapshots (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    compiler_revision TEXT NOT NULL,
    context BLOB NOT NULL,
    prompt BLOB NOT NULL,
    PRIMARY KEY (owner_id, client_id, run_id, attempt_id),
    FOREIGN KEY (owner_id, client_id, run_id, attempt_id)
        REFERENCES attempts (owner_id, client_id, run_id, attempt_id)
) WITHOUT ROWID;

CREATE TRIGGER attempt_prompt_snapshots_immutable
BEFORE UPDATE ON attempt_prompt_snapshots
BEGIN
    SELECT RAISE(ABORT, 'prompt snapshots are immutable');
END;

-- Completion subscriptions and delivery.
CREATE TABLE completion_hook_versions (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    hook_id TEXT NOT NULL CHECK (length(hook_id) > 0),
    version TEXT NOT NULL CHECK (length(version) > 0),
    destination_id TEXT NOT NULL CHECK (length(destination_id) > 0),
    destination_revision TEXT NOT NULL CHECK (length(destination_revision) > 0),
    destination_snapshot BLOB NOT NULL,
    events TEXT NOT NULL,
    projection TEXT NOT NULL CHECK (projection = 'metadata'),
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, hook_id, version),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id)
) WITHOUT ROWID;

CREATE TRIGGER completion_hook_version_immutable
BEFORE UPDATE OF destination_id, destination_revision, destination_snapshot, events, projection ON completion_hook_versions
BEGIN
    SELECT RAISE(ABORT, 'hook versions are immutable');
END;

CREATE TRIGGER completion_hook_version_no_replacement
BEFORE INSERT ON completion_hook_versions
WHEN EXISTS (
    SELECT 1 FROM completion_hook_versions
    WHERE owner_id = NEW.owner_id AND client_id = NEW.client_id
      AND hook_id = NEW.hook_id AND version = NEW.version
      AND (destination_id <> NEW.destination_id OR destination_revision <> NEW.destination_revision
        OR destination_snapshot <> NEW.destination_snapshot OR events <> NEW.events
        OR projection <> NEW.projection)
)
BEGIN
    SELECT RAISE(ABORT, 'hook versions are immutable');
END;

CREATE TRIGGER completion_hook_version_no_delete
BEFORE DELETE ON completion_hook_versions
BEGIN
    SELECT RAISE(ABORT, 'hook versions are retained');
END;

CREATE TABLE completion_hook_defaults (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    hook_id TEXT NOT NULL,
    version TEXT NOT NULL,
    PRIMARY KEY (owner_id, client_id, position),
    UNIQUE (owner_id, client_id, hook_id),
    FOREIGN KEY (owner_id, client_id, hook_id, version)
        REFERENCES completion_hook_versions (owner_id, client_id, hook_id, version)
) WITHOUT ROWID;

CREATE TABLE completion_bindings (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    hook_id TEXT NOT NULL,
    hook_version TEXT NOT NULL,
    destination_id TEXT NOT NULL,
    destination_revision TEXT NOT NULL,
    destination_snapshot BLOB NOT NULL,
    connector TEXT NOT NULL CHECK (connector IN ('inbox', 'webhook_test', 'notion_mock')),
    events TEXT NOT NULL,
    projection TEXT NOT NULL CHECK (projection = 'metadata'),
    max_payload_bytes INTEGER NOT NULL CHECK (max_payload_bytes > 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    delivery_ttl_ms INTEGER NOT NULL CHECK (delivery_ttl_ms > 0),
    retention_ms INTEGER NOT NULL CHECK (retention_ms > 0),
    charged INTEGER NOT NULL DEFAULT 1 CHECK (charged IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, run_id, binding_id),
    FOREIGN KEY (owner_id, client_id, run_id, binding_id)
        REFERENCES hook_bindings (owner_id, client_id, run_id, binding_id),
    FOREIGN KEY (owner_id, client_id, hook_id, hook_version)
        REFERENCES completion_hook_versions (owner_id, client_id, hook_id, version)
) WITHOUT ROWID;

CREATE TABLE completion_delivery_jobs (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    lease_owner TEXT,
    lease_generation INTEGER NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    lease_until_ms INTEGER,
    dispatch_started INTEGER NOT NULL DEFAULT 0 CHECK (dispatch_started IN (0, 1)),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_ms INTEGER NOT NULL,
    expires_ms INTEGER NOT NULL,
    settled_ms INTEGER,
    reconciled_ms INTEGER,
    reconciled_by TEXT,
    reconciled_generation TEXT,
    reconcile_outcome TEXT CHECK (reconcile_outcome IS NULL OR reconcile_outcome IN ('confirmed_delivered', 'confirmed_not_delivered')),
    payload_purged INTEGER NOT NULL DEFAULT 0 CHECK (payload_purged IN (0, 1)),
    last_reason TEXT,
    PRIMARY KEY (owner_id, client_id, delivery_id),
    FOREIGN KEY (owner_id, client_id, delivery_id)
        REFERENCES delivery_intents (owner_id, client_id, delivery_id)
) WITHOUT ROWID;

CREATE INDEX completion_delivery_ready ON completion_delivery_jobs (next_attempt_ms, expires_ms);

CREATE TABLE completion_delivery_attempts (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    lease_generation INTEGER NOT NULL,
    started_ms INTEGER NOT NULL,
    observed_ms INTEGER,
    observation TEXT,
    PRIMARY KEY (owner_id, client_id, delivery_id, lease_generation),
    FOREIGN KEY (owner_id, client_id, delivery_id)
        REFERENCES completion_delivery_jobs (owner_id, client_id, delivery_id)
) WITHOUT ROWID;

CREATE TABLE completion_delivery_observations (
    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    delivery_id TEXT NOT NULL,
    lease_generation INTEGER NOT NULL,
    observed_ms INTEGER NOT NULL,
    observation TEXT NOT NULL,
    FOREIGN KEY (owner_id, client_id, delivery_id, lease_generation)
        REFERENCES completion_delivery_attempts (owner_id, client_id, delivery_id, lease_generation)
);

CREATE TABLE completion_inbox (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    inbox_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    expires_ms INTEGER NOT NULL,
    acknowledged_ms INTEGER,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'available', 'skipped')),
    reason TEXT,
    payload_purged INTEGER NOT NULL DEFAULT 0 CHECK (payload_purged IN (0, 1)),
    UNIQUE (owner_id, client_id, inbox_id),
    FOREIGN KEY (owner_id, client_id, inbox_id)
        REFERENCES inbox_items (owner_id, client_id, inbox_id),
    FOREIGN KEY (owner_id, client_id, run_id, binding_id)
        REFERENCES completion_bindings (owner_id, client_id, run_id, binding_id)
);

CREATE INDEX completion_inbox_page ON completion_inbox (owner_id, client_id, sequence);

-- Result and event expiration.
CREATE TABLE run_retention (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    retention_ms INTEGER NOT NULL CHECK (retention_ms > 0),
    expires_ms INTEGER,
    expired INTEGER NOT NULL DEFAULT 0 CHECK (expired IN (0, 1)),
    purged INTEGER NOT NULL DEFAULT 0 CHECK (purged IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id),
    CHECK (expired = 0 OR expires_ms IS NOT NULL),
    CHECK (purged = 0 OR expired = 1)
) WITHOUT ROWID;

CREATE INDEX run_retention_due ON run_retention (expired, expires_ms);

-- Workspace reservations and journal settlement.
CREATE TABLE session_workspaces (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    plan BLOB NOT NULL,
    managed_root TEXT,
    materialization_intent INTEGER NOT NULL DEFAULT 0 CHECK (materialization_intent IN (0, 1)),
    directory BLOB,
    PRIMARY KEY (owner_id, client_id, session_id),
    FOREIGN KEY (owner_id, client_id, session_id) REFERENCES sessions (owner_id, client_id, session_id)
) WITHOUT ROWID;

CREATE INDEX managed_workspace_capacity ON session_workspaces (managed_root);

CREATE TABLE run_workspaces (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    resource_path TEXT NOT NULL CHECK (length(resource_path) > 0),
    access TEXT NOT NULL CHECK (access IN ('shared_read', 'exclusive')),
    held INTEGER NOT NULL DEFAULT 0 CHECK (held IN (0, 1)),
    uncertain INTEGER NOT NULL DEFAULT 0 CHECK (uncertain IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES runs (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE INDEX active_workspace_reservations ON run_workspaces (held, resource_path);

CREATE TABLE workspace_ancestors (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    device TEXT NOT NULL,
    inode TEXT NOT NULL,
    is_target INTEGER NOT NULL CHECK (is_target IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, run_id, device, inode),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES run_workspaces (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE INDEX workspace_identity_lookup ON workspace_ancestors (device, inode, is_target);

CREATE TABLE workspace_settlements (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    PRIMARY KEY (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES run_workspaces (owner_id, client_id, run_id)
) WITHOUT ROWID;

CREATE TABLE workspace_journal_epochs (
    owner_identity TEXT PRIMARY KEY,
    epoch INTEGER NOT NULL CHECK (epoch > 0)
) WITHOUT ROWID;

-- Bounded attempt observations survive result expiration.
CREATE TABLE run_observations (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    profile_revision TEXT,
    workspace_revision TEXT,
    terminal BLOB CHECK (terminal IS NULL OR (typeof(terminal)='blob' AND length(terminal)<=16384)),
    PRIMARY KEY (owner_id,client_id,run_id,attempt_id),
    FOREIGN KEY (owner_id,client_id,run_id,attempt_id) REFERENCES attempts(owner_id,client_id,run_id,attempt_id)
) WITHOUT ROWID;

-- Only explicitly enrolled runs acquire a digest. The key never enters SQLite.
CREATE TABLE input_retention (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    retention_ms INTEGER NOT NULL CHECK(retention_ms>0),
    normalization INTEGER NOT NULL,
    key_id BLOB NOT NULL CHECK(typeof(key_id)='blob' AND length(key_id)=32),
    digest BLOB NOT NULL CHECK(typeof(digest)='blob' AND length(digest)=32),
    expires_ms INTEGER,
    purged INTEGER NOT NULL DEFAULT 0 CHECK(purged IN (0,1)),
    PRIMARY KEY(owner_id,client_id,run_id),
    FOREIGN KEY(owner_id,client_id,run_id) REFERENCES runs(owner_id,client_id,run_id)
) WITHOUT ROWID;

CREATE INDEX input_due ON input_retention(expires_ms) WHERE purged=0;

CREATE INDEX input_keys ON input_retention(key_id,normalization);
