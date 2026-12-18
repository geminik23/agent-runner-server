-- The external witness changes on registration and release, even without a run.
CREATE TABLE prepared_roots (
    workspace_id TEXT PRIMARY KEY,
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    identity BLOB NOT NULL,
    witness TEXT NOT NULL CHECK (length(witness) = 32),
    UNIQUE (workspace_id, owner_id, client_id),
    FOREIGN KEY (owner_id, client_id) REFERENCES namespaces (owner_id, client_id)
) WITHOUT ROWID;

-- Keep the original key, name and revision for replay after handback. NULL drops the live binding.
CREATE TABLE prepared_workspaces (
    workspace_ref TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    registration_key TEXT NOT NULL,
    directory TEXT NOT NULL,
    preparation_revision TEXT,
    binding BLOB,
    physical_id TEXT UNIQUE,
    CHECK ((binding IS NULL) = (physical_id IS NULL)),
    UNIQUE (owner_id, client_id, registration_key),
    UNIQUE (workspace_id, directory),
    UNIQUE (owner_id, client_id, workspace_ref),
    FOREIGN KEY (workspace_id, owner_id, client_id) REFERENCES prepared_roots (workspace_id, owner_id, client_id)
) WITHOUT ROWID;

CREATE INDEX prepared_active ON prepared_workspaces (workspace_id) WHERE binding IS NOT NULL;

-- A committed admission already blocks release, before claim and through final journal settlement.
CREATE TABLE prepared_runs (
    owner_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    workspace_ref TEXT NOT NULL,
    settled INTEGER NOT NULL DEFAULT 0 CHECK (settled IN (0, 1)),
    PRIMARY KEY (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, run_id) REFERENCES run_workspaces (owner_id, client_id, run_id),
    FOREIGN KEY (owner_id, client_id, workspace_ref) REFERENCES prepared_workspaces (owner_id, client_id, workspace_ref)
) WITHOUT ROWID;

CREATE INDEX prepared_usage ON prepared_runs (workspace_ref, settled);
