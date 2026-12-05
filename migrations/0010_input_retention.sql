-- Only explicitly enrolled service runs acquire a digest. The key never enters SQLite.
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
