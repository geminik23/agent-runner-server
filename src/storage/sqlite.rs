use std::{path::Path, time::Duration};

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};

use crate::core::SessionRef;

use super::{
    queries::{load_session, load_skill, session_from_row},
    types::{
        Namespace, NewSession, SkillRef, SkillVersion, SkillWrite, StorageError, StoredSession,
    },
};

// The earlier development lineage also used user_version 1. Never infer identity from that number alone.
const APPLICATION_ID: i64 = 0x41525331;
pub(super) const SCHEMA_VERSION: i64 = 2;
const PREPARED_SCHEMA: &str = include_str!("../../migrations/0002_prepared_workspaces.sql");
const INITIAL_SCHEMA: &str = include_str!("../../migrations/0001_initial.sql");

#[derive(PartialEq)]
enum Schema {
    Empty,
    V1,
    Current,
}

// A missing trigger or partial index can silently weaken the contract even when all tables exist.
// Compare stored DDL, excluding SQLite's internal statistics and automatic indexes.
fn definitions(db: &Connection) -> Result<Vec<String>, StorageError> {
    let mut statement = db.prepare(
        "SELECT sql FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*' ORDER BY type,name",
    )?;
    let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
    rows.collect::<Result<_, _>>().map_err(Into::into)
}

fn schema(db: &Connection) -> Result<Schema, StorageError> {
    let id: i64 = db.pragma_query_value(None, "application_id", |row| row.get(0))?;
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match (id, version) {
        (0, 0) => {
            let empty: bool = db.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM main.sqlite_schema)",
                [],
                |r| r.get(0),
            )?;
            if empty {
                Ok(Schema::Empty)
            } else {
                Err(StorageError::InvalidDatabase)
            }
        }
        (APPLICATION_ID, 1 | SCHEMA_VERSION) => {
            // Keep both exact catalogs: a normal open must never upgrade an existing installation.
            static V1: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
            static V2: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
            let (expected, kind) = if version == 1 {
                (&V1, Schema::V1)
            } else {
                (&V2, Schema::Current)
            };
            if expected.get().is_none() {
                let reference = Connection::open_in_memory()?;
                reference.execute_batch(&INITIAL_SCHEMA.replace("\r\n", "\n"))?;
                if version == SCHEMA_VERSION {
                    reference.execute_batch(&PREPARED_SCHEMA.replace("\r\n", "\n"))?;
                }
                let _ = expected.set(definitions(&reference)?);
            }
            if expected.get() != Some(&definitions(db)?) {
                return Err(StorageError::InvalidDatabase);
            }
            Ok(kind)
        }
        (APPLICATION_ID, other) => Err(StorageError::UnsupportedSchema(other)),
        _ => Err(StorageError::InvalidDatabase),
    }
}

fn initialize_schema(connection: &mut Connection) -> Result<(), StorageError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if schema(&tx)? == Schema::Empty {
        tx.execute_batch(&INITIAL_SCHEMA.replace("\r\n", "\n"))?;
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
        install_v2(&tx)?;
    }
    tx.commit()?;
    Ok(())
}

fn install_v2(tx: &rusqlite::Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(&PREPARED_SCHEMA.replace("\r\n", "\n"))?;
    tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    if schema(tx)? != Schema::Current {
        return Err(StorageError::InvalidDatabase);
    }
    Ok(())
}

/// Owns a synchronous SQLite connection; async callers must avoid blocking their runtime.
pub struct SqliteStore {
    pub(crate) capacity: super::capacity::CapacityPolicy,
    pub(super) input_policy: Option<super::inputs::InputPolicy>,
    pub(super) connection: Connection,
    #[cfg(target_os = "linux")]
    pub(super) prepared: std::collections::HashMap<String, super::prepared::Root>,
}

impl SqliteStore {
    /// Initializes an empty store atomically or verifies the existing schema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Self::initialize(Connection::open(path)?)
    }

    /// Called only while holding the service database lock. Do not create a missing database.
    pub(crate) fn migrate_v2(path: &Path) -> Result<(), StorageError> {
        let mut connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        connection.pragma_update(None, "foreign_keys", true)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Exclusive)?;
        match schema(&tx)? {
            Schema::V1 => install_v2(&tx)?,
            Schema::Current => (),
            Schema::Empty => return Err(StorageError::InvalidDatabase),
        }
        if tx.prepare("PRAGMA foreign_key_check")?.exists([])? {
            return Err(StorageError::InvalidDatabase);
        }
        tx.commit()?;
        Ok(())
    }

    /// Checks an existing database without initializing it, including for read-only diagnostic clients.
    pub fn verify_schema(connection: &Connection) -> Result<(), StorageError> {
        let tx = connection.unchecked_transaction()?;
        if schema(&tx)? == Schema::Empty {
            return Err(StorageError::InvalidDatabase);
        }
        tx.commit()?;
        Ok(())
    }

    /// Only for an offline diagnostic. Immutable SQLite connections ignore hot journals and WAL.
    pub(crate) fn diagnostic_snapshot(
        path: &Path,
        registry: Option<&crate::workspace::WorkspaceRegistry>,
    ) -> Result<Self, &'static str> {
        use std::fmt::Write;
        let path = path.canonicalize().map_err(|_| "database_unavailable")?;
        let metadata = std::fs::metadata(&path).map_err(|_| "database_unavailable")?;
        if !metadata.is_file() || metadata.len() == 0 {
            return Err("database_unavailable");
        }
        for suffix in ["-wal", "-shm", "-journal"] {
            let mut sidecar = path.as_os_str().to_owned();
            sidecar.push(suffix);
            if !matches!(std::fs::symlink_metadata(sidecar), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            {
                return Err("database_sidecar_unverified");
            }
        }
        // Encode query delimiters too: a configured filename must not provide SQLite options.
        let mut uri = String::from("file:");
        for byte in path.to_str().ok_or("database_unavailable")?.bytes() {
            if byte == b'/' || byte.is_ascii_alphanumeric() {
                uri.push(byte as char);
            } else {
                write!(uri, "%{byte:02X}").expect("writing to string");
            }
        }
        uri.push_str("?mode=ro&immutable=1");
        let connection = Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(|_| "database_unavailable")?;
        Self::verify_schema(&connection).map_err(|e| match e {
            StorageError::InvalidDatabase | StorageError::UnsupportedSchema(_) => {
                "database_incompatible"
            }
            _ => "database_unverified",
        })?;
        Self::check_roots(&connection, registry, true).map_err(|error| match error {
            StorageError::WorkspaceInUse => "workspace_in_use",
            _ => "owner_unverified",
        })?;
        Ok(Self::from_connection(connection))
    }

    // An installation without configured roots cannot recover or claim their jobs.
    fn check_roots(
        db: &Connection,
        registry: Option<&crate::workspace::WorkspaceRegistry>,
        diagnostic: bool,
    ) -> Result<(), StorageError> {
        let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version != SCHEMA_VERSION {
            #[cfg(target_os = "linux")]
            if version == 1 && registry.is_some_and(|r| !r.prepared.is_empty()) {
                return Err(StorageError::UnsupportedSchema(1));
            }
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        if let Some(registry) = registry {
            for (id, (_, root)) in &registry.prepared {
                if !db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM prepared_roots WHERE workspace_id=?1)",
                    [id],
                    |r| r.get::<_, bool>(0),
                )? {
                    super::prepared::check_transition(db, root)?;
                    if diagnostic && crate::workspace::prepared::Anchor::has_evidence(root) {
                        return Err(StorageError::InvalidState);
                    }
                }
            }
        }
        let mut stmt = db.prepare("SELECT workspace_id,identity,witness FROM prepared_roots")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: String = row.get(0)?;
            let registry = registry
                .filter(|r| r.is_prepared(&id))
                .ok_or(StorageError::InvalidState)?;
            #[cfg(target_os = "linux")]
            if diagnostic {
                let (policy, root) = &registry.prepared[&id];
                crate::workspace::prepared::Anchor::inspect(
                    root,
                    Path::new(db.path().ok_or(StorageError::InvalidDatabase)?),
                    &registry.ownership_directory,
                    &id,
                    &policy.namespace,
                    &row.get::<_, Vec<u8>>(1)?,
                    &row.get::<_, String>(2)?,
                )
                .map_err(|_| StorageError::InvalidState)?;
            }
        }
        Ok(())
    }

    /// Reject incompatible databases before owner acquisition or journal recovery.
    /// A fresh service may have only created the empty file for its exclusive lock.
    pub(crate) fn open_read_only(
        path: &Path,
        registry: Option<&crate::workspace::WorkspaceRegistry>,
    ) -> Result<Self, StorageError> {
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let tx = connection.unchecked_transaction()?;
        schema(&tx)?;
        Self::check_roots(&tx, registry, false)?;
        tx.commit()?;
        Ok(Self::from_connection(connection))
    }

    /// Opens an isolated in-memory store.
    pub fn open_in_memory() -> Result<Self, StorageError> {
        Self::initialize(Connection::open_in_memory()?)
    }

    fn initialize(mut connection: Connection) -> Result<Self, StorageError> {
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.busy_timeout(Duration::from_secs(5))?;
        initialize_schema(&mut connection)?;
        connection.execute_batch("CREATE TEMP TABLE attempt_clock(attempt TEXT PRIMARY KEY, admitted INTEGER NOT NULL, claimed INTEGER) WITHOUT ROWID;
            CREATE TEMP TABLE group_limits(id TEXT PRIMARY KEY, max_concurrent INTEGER NOT NULL CHECK(max_concurrent > 0)) WITHOUT ROWID;")?;
        Ok(Self::from_connection(connection))
    }

    fn from_connection(connection: Connection) -> Self {
        Self {
            connection,
            capacity: Default::default(),
            input_policy: None,
            #[cfg(target_os = "linux")]
            prepared: Default::default(),
        }
    }

    /// Creates a storage namespace without granting credentials or permissions.
    pub fn create_namespace(&self, namespace: &Namespace) -> Result<(), StorageError> {
        validate_namespace(namespace)?;
        self.connection.execute(
            "INSERT INTO namespaces (owner_id, client_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING",
            params![namespace.owner_id, namespace.client_id],
        )?;
        Ok(())
    }

    /// Inserts an immutable skill version or accepts identical stored text.
    pub fn put_skill_version(
        &mut self,
        namespace: &Namespace,
        reference: &SkillRef,
        markdown: &str,
    ) -> Result<SkillWrite, StorageError> {
        validate_namespace(namespace)?;
        validate_skill(reference)?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = load_skill(&transaction, namespace, reference)? {
            if existing.markdown.as_bytes() != markdown.as_bytes() {
                return Err(StorageError::SkillVersionConflict);
            }
            transaction.commit()?;
            return Ok(SkillWrite::Unchanged);
        }
        transaction.execute(
            "INSERT INTO skill_versions (owner_id, client_id, skill_id, version, markdown) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![namespace.owner_id, namespace.client_id, reference.skill_id, reference.version, markdown],
        )?;
        transaction.commit()?;
        Ok(SkillWrite::Inserted)
    }

    /// Retrieves a skill version only from the requested namespace.
    pub fn get_skill_version(
        &self,
        namespace: &Namespace,
        reference: &SkillRef,
    ) -> Result<Option<SkillVersion>, StorageError> {
        validate_namespace(namespace)?;
        validate_skill(reference)?;
        load_skill(&self.connection, namespace, reference)
    }

    /// Registers a session; native identities cannot belong to multiple sessions.
    pub fn create_session(
        &mut self,
        namespace: &Namespace,
        session: &NewSession,
    ) -> Result<(), StorageError> {
        validate_namespace(namespace)?;
        nonempty(&session.session_id, "session_id")?;
        nonempty(&session.runtime, "runtime")?;
        nonempty(&session.state_realm, "state_realm")?;
        if let Some(native_id) = &session.native_id {
            nonempty(native_id, "native_id")?;
        }
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if session.native_id.is_some() {
            let blocked: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE runtime = ?1 AND state_realm = ?2 AND native_id IS NULL AND reserved_run_id IS NOT NULL)",
                params![session.runtime, session.state_realm],
                |row| row.get(0),
            )?;
            if blocked {
                return Err(StorageError::SessionBusy);
            }
        }
        transaction.execute(
            "INSERT INTO sessions (owner_id, client_id, session_id, runtime, state_realm, native_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![namespace.owner_id, namespace.client_id, session.session_id, session.runtime, session.state_realm, session.native_id],
        )?;
        transaction.commit()?;
        Ok(())
    }

    /// Resolves a server session ID inside a namespace.
    pub fn get_session(
        &self,
        namespace: &Namespace,
        session_id: &str,
    ) -> Result<Option<StoredSession>, StorageError> {
        validate_namespace(namespace)?;
        nonempty(session_id, "session_id")?;
        load_session(&self.connection, namespace, session_id)
    }

    /// Resolves a canonical native identity without crossing namespaces.
    pub fn get_session_by_native(
        &self,
        namespace: &Namespace,
        native: &SessionRef,
    ) -> Result<Option<StoredSession>, StorageError> {
        validate_namespace(namespace)?;
        nonempty(&native.runtime, "runtime")?;
        nonempty(&native.state_realm, "state_realm")?;
        nonempty(&native.native_id, "native_id")?;
        self.connection
            .query_row(
                "SELECT session_id, runtime, state_realm, native_id, reserved_run_id, cleanup, disposition FROM sessions WHERE owner_id = ?1 AND client_id = ?2 AND runtime = ?3 AND state_realm = ?4 AND native_id = ?5",
                params![namespace.owner_id, namespace.client_id, native.runtime, native.state_realm, native.native_id],
                session_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Binds an observed native identity without replacing an existing one.
    pub fn bind_native_session(
        &mut self,
        namespace: &Namespace,
        session_id: &str,
        native: &SessionRef,
    ) -> Result<(), StorageError> {
        validate_namespace(namespace)?;
        nonempty(session_id, "session_id")?;
        nonempty(&native.native_id, "native_id")?;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current =
            load_session(&transaction, namespace, session_id)?.ok_or(StorageError::NotFound)?;
        if current.session.runtime != native.runtime
            || current.session.state_realm != native.state_realm
        {
            return Err(StorageError::InvalidInput("native session realm"));
        }
        match current.session.native_id {
            Some(existing) if existing != native.native_id => {
                return Err(StorageError::InvalidState);
            }
            Some(_) => {}
            None => {
                let blocked: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sessions s LEFT JOIN service_jobs j ON j.owner_id = s.owner_id AND j.client_id = s.client_id AND j.run_id = s.reserved_run_id LEFT JOIN attempts a ON a.owner_id = j.owner_id AND a.client_id = j.client_id AND a.run_id = j.run_id AND a.attempt_id = j.attempt_id WHERE s.runtime = ?1 AND s.state_realm = ?2 AND s.native_id IS NULL AND s.reserved_run_id IS NOT NULL AND NOT (s.owner_id = ?3 AND s.client_id = ?4 AND s.session_id = ?5) AND (j.queue_id IS NULL OR a.spawn_intent = 1))",
                    params![native.runtime, native.state_realm, namespace.owner_id, namespace.client_id, session_id],
                    |row| row.get(0),
                )?;
                if blocked {
                    return Err(StorageError::SessionBusy);
                }
                transaction.execute(
                    "UPDATE sessions SET native_id = ?1 WHERE owner_id = ?2 AND client_id = ?3 AND session_id = ?4 AND native_id IS NULL",
                    params![native.native_id, namespace.owner_id, namespace.client_id, session_id],
                )?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Binds all independently launched, unidentified terminal sessions in one realm without releasing reservations.
    /// The trusted caller must stop the service and independently verify every run-to-native-ID mapping and cleanup before using this method.
    /// A missing or unverifiable mapping must remain quarantined; database state alone is not proof of external execution or cleanup.
    pub fn bind_independent_sessions_for_settlement(
        &mut self,
        bindings: &[(Namespace, String, SessionRef)],
    ) -> Result<(), StorageError> {
        let (_, _, first) = bindings
            .first()
            .ok_or(StorageError::InvalidInput("session bindings"))?;
        nonempty(&first.runtime, "runtime")?;
        nonempty(&first.state_realm, "state_realm")?;
        for (index, (namespace, session_id, native)) in bindings.iter().enumerate() {
            validate_namespace(namespace)?;
            nonempty(session_id, "session_id")?;
            nonempty(&native.native_id, "native_id")?;
            if native.runtime != first.runtime || native.state_realm != first.state_realm {
                return Err(StorageError::InvalidInput("native session realm"));
            }
            if bindings[..index]
                .iter()
                .any(|(other_namespace, other_session, other_native)| {
                    (other_namespace == namespace && other_session == session_id)
                        || other_native.native_id == native.native_id
                })
            {
                return Err(StorageError::InvalidInput("duplicate session binding"));
            }
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let active: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM service_jobs j JOIN runs r USING(owner_id,client_id,run_id) WHERE r.runtime=?1 AND j.state_realm=?2 AND r.state IN ('preparing','running','validating'))",
            params![first.runtime, first.state_realm],
            |row| row.get(0),
        )?;
        if active {
            return Err(StorageError::SessionBusy);
        }
        let unresolved: i64 = tx.query_row(
            "SELECT COUNT(*) FROM sessions s LEFT JOIN service_jobs j ON j.owner_id=s.owner_id AND j.client_id=s.client_id AND j.run_id=s.reserved_run_id LEFT JOIN attempts a ON a.owner_id=j.owner_id AND a.client_id=j.client_id AND a.run_id=j.run_id AND a.attempt_id=j.attempt_id LEFT JOIN runs r ON r.owner_id=s.owner_id AND r.client_id=s.client_id AND r.run_id=s.reserved_run_id WHERE s.runtime=?1 AND s.state_realm=?2 AND s.native_id IS NULL AND s.reserved_run_id IS NOT NULL AND (j.queue_id IS NULL OR j.claim_token IS NOT NULL OR a.spawn_intent=1 OR (s.cleanup='uncertain' AND r.state IN ('succeeded','failed','cancelled','timed_out','interrupted')))",
            params![first.runtime, first.state_realm],
            |row| row.get(0),
        )?;
        if usize::try_from(unresolved).ok() != Some(bindings.len()) {
            return Err(StorageError::SessionBusy);
        }
        for (namespace, session_id, native) in bindings {
            let eligible: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions s JOIN service_jobs j ON j.owner_id=s.owner_id AND j.client_id=s.client_id AND j.run_id=s.reserved_run_id JOIN attempts a ON a.owner_id=j.owner_id AND a.client_id=j.client_id AND a.run_id=j.run_id AND a.attempt_id=j.attempt_id JOIN runs r ON r.owner_id=s.owner_id AND r.client_id=s.client_id AND r.run_id=s.reserved_run_id WHERE s.owner_id=?1 AND s.client_id=?2 AND s.session_id=?3 AND s.runtime=?4 AND s.state_realm=?5 AND s.native_id IS NULL AND s.cleanup IN ('settled','uncertain') AND s.disposition='uncertain' AND j.independent_new_sessions=1 AND a.spawn_intent=1 AND r.state IN ('succeeded','failed','cancelled','timed_out','interrupted'))",
                params![namespace.owner_id, namespace.client_id, session_id, native.runtime, native.state_realm],
                |row| row.get(0),
            )?;
            if !eligible {
                return Err(StorageError::InvalidState);
            }
            let duplicate: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE runtime=?1 AND state_realm=?2 AND native_id=?3)",
                params![native.runtime, native.state_realm, native.native_id],
                |row| row.get(0),
            )?;
            if duplicate {
                return Err(StorageError::InvalidState);
            }
            if tx.execute(
                "UPDATE sessions SET native_id=?1 WHERE owner_id=?2 AND client_id=?3 AND session_id=?4 AND native_id IS NULL AND reserved_run_id IS NOT NULL",
                params![native.native_id, namespace.owner_id, namespace.client_id, session_id],
            )? != 1 {
                return Err(StorageError::InvalidState);
            }
        }
        tx.commit()?;
        Ok(())
    }
}

pub(super) fn nonempty(value: &str, field: &'static str) -> Result<(), StorageError> {
    if value.is_empty() {
        Err(StorageError::InvalidInput(field))
    } else {
        Ok(())
    }
}

pub(super) fn validate_namespace(namespace: &Namespace) -> Result<(), StorageError> {
    nonempty(&namespace.owner_id, "owner_id")?;
    nonempty(&namespace.client_id, "client_id")
}

pub(super) fn validate_skill(reference: &SkillRef) -> Result<(), StorageError> {
    nonempty(&reference.skill_id, "skill_id")?;
    nonempty(&reference.version, "skill version")
}

#[cfg(test)]
mod schema_tests {
    use super::*;
    #[test]
    fn migration_interruption_preserves_exact_v1_until_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        let mut db = Connection::open(&path).unwrap();
        db.execute_batch(&INITIAL_SCHEMA.replace("\r\n", "\n"))
            .unwrap();
        db.pragma_update(None, "application_id", APPLICATION_ID)
            .unwrap();
        db.pragma_update(None, "user_version", 1).unwrap();
        let tx = db.transaction().unwrap();
        install_v2(&tx).unwrap();
        drop(tx);
        assert!(schema(&db).unwrap() == Schema::V1);
        db.execute_batch("DROP INDEX managed_workspace_capacity")
            .unwrap();
        drop(db);
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            SqliteStore::migrate_v2(&path),
            Err(StorageError::InvalidDatabase)
        ));
        assert_eq!(std::fs::read(path).unwrap(), before);
    }

    #[test]
    fn schema_initialization_is_atomic_even_when_storage_fills() {
        let mut db = Connection::open_in_memory().unwrap();
        db.pragma_update(None, "max_page_count", 3).unwrap();
        assert!(matches!(
            initialize_schema(&mut db),
            Err(StorageError::Database(_))
        ));
        assert!(schema(&db).unwrap() == Schema::Empty);
        db.pragma_update(None, "max_page_count", 1000).unwrap();
        initialize_schema(&mut db).unwrap();
        SqliteStore::verify_schema(&db).unwrap();
    }
}
