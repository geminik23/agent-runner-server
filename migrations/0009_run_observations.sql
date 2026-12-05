-- Missing rows are legacy runs, not observations reconstructed from current profiles.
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
