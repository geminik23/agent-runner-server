//! Storage boundary for trusted, already authorized prepared workspace operations.
use super::{Namespace, SqliteStore, StorageError, service::ServiceAdmission};
use crate::workspace::{
    Directory, Location, WorkspaceAccess, WorkspacePlan, prepared::Anchor, valid_id,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{collections::HashMap, path::Path};

#[derive(Clone)]
pub(crate) struct Policy {
    pub id: String,
    pub revision: String,
    pub namespace: Namespace,
    pub max_active: u32,
    pub max_history: u32,
}

pub(super) struct Root {
    policy: Policy,
    anchor: Anchor,
    healthy: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Registration {
    pub reference: String,
    pub released: bool,
}

fn unavailable<T>(_: T) -> StorageError {
    StorageError::WorkspaceUnverified
}

impl Root {
    fn verify(&self, db: &Connection, ns: &Namespace) -> Result<(), StorageError> {
        if &self.policy.namespace != ns {
            return Err(StorageError::NotFound);
        }
        if !self.healthy {
            return Err(StorageError::WorkspaceUnverified);
        }
        let token: String = db.query_row(
            "SELECT witness FROM prepared_roots WHERE workspace_id=?1 AND identity=?2",
            params![self.policy.id, self.anchor.identity],
            |r| r.get(0),
        )?;
        self.anchor.check(&token).map_err(unavailable)
    }

    // Any failure after staging requires reopening under the root lock. A lost reply
    // cannot publish a different generation while recovery evidence is outstanding.
    fn commit(&mut self, tx: Transaction<'_>) -> Result<(), StorageError> {
        let token: String = tx.query_row(
            "UPDATE prepared_roots SET witness=lower(hex(randomblob(16))) WHERE workspace_id=?1 RETURNING witness",
            [&self.policy.id],
            |r| r.get(0),
        )?;
        self.healthy = false;
        self.anchor.stage(&token).map_err(unavailable)?;
        #[cfg(test)]
        if self.anchor.interrupt == 1 {
            return Err(StorageError::InvalidState);
        }
        tx.commit()?;
        #[cfg(test)]
        if self.anchor.interrupt == 2 {
            return Err(StorageError::InvalidState);
        }
        self.anchor.publish().map_err(unavailable)?;
        self.healthy = true;
        Ok(())
    }

    fn plan(
        &self,
        db: &Connection,
        reference: &str,
        for_execution: bool,
    ) -> Result<WorkspacePlan, StorageError> {
        let (name, binding): (String, Option<Vec<u8>>) = db.query_row(
            "SELECT directory,binding FROM prepared_workspaces WHERE workspace_id=?1 AND workspace_ref=?2",
            params![self.policy.id, reference],
            |r| Ok((r.get(0)?, r.get(1)?)),
        ).optional()?.ok_or(StorageError::NotFound)?;
        let binding = binding.ok_or(StorageError::WorkspaceReleased)?;
        let (revision, directory): (String, Directory) =
            serde_json::from_slice(&binding).map_err(unavailable)?;
        if for_execution && revision != self.policy.revision {
            return Err(StorageError::SessionIncompatible);
        }
        if self.anchor.child(&name).map_err(unavailable)? != directory {
            return Err(StorageError::WorkspaceUnverified);
        }
        Ok(WorkspacePlan {
            prepared_ref: Some(reference.into()),
            id: self.policy.id.clone(),
            revision,
            access: WorkspaceAccess::Exclusive,
            location: Location::Existing { directory },
        })
    }
}

impl SqliteStore {
    pub(crate) fn attach_prepared(
        &mut self,
        policy: Policy,
        root: Directory,
        ownership: &Directory,
    ) -> Result<(), StorageError> {
        let ns = &policy.namespace;
        super::sqlite::validate_namespace(ns)?;
        if !valid_id(&policy.id)
            || !valid_id(&policy.revision)
            || !(1..=1_000_000).contains(&policy.max_history)
            || !(1..=policy.max_history).contains(&policy.max_active)
            || self.prepared.contains_key(&policy.id)
        {
            return Err(StorageError::InvalidInput("prepared policy"));
        }
        let database = self
            .connection
            .path()
            .filter(|p| !p.is_empty())
            .ok_or(StorageError::InvalidDatabase)?
            .to_owned();
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let stored: Option<(Vec<u8>, String)> = tx
            .query_row(
                "SELECT identity,witness FROM prepared_roots WHERE workspace_id=?1",
                [&policy.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let anchor = Anchor::acquire(
            root,
            Path::new(&database),
            ownership,
            &policy.id,
            ns,
            stored.is_none(),
        )
        .map_err(unavailable)?;
        if let Some((identity, witness)) = stored {
            if identity != anchor.identity {
                return Err(StorageError::InvalidState);
            }
            anchor.recover(Some(&witness)).map_err(unavailable)?;
        } else {
            anchor.recover(None).map_err(unavailable)?;
            tx.execute(
                "INSERT OR IGNORE INTO namespaces(owner_id,client_id) VALUES (?1,?2)",
                params![ns.owner_id, ns.client_id],
            )?;
            tx.execute(
                "INSERT INTO prepared_roots(workspace_id,owner_id,client_id,identity,witness)
                 VALUES (?1,?2,?3,?4,lower(hex(zeroblob(16))))",
                params![policy.id, ns.owner_id, ns.client_id, anchor.identity],
            )?;
        }
        tx.commit()?;
        self.prepared.insert(
            policy.id.clone(),
            Root {
                policy,
                anchor,
                healthy: true,
            },
        );
        Ok(())
    }

    pub(crate) fn register_prepared(
        &mut self,
        ns: &Namespace,
        id: &str,
        key: &str,
        name: &str,
        revision: Option<&str>,
    ) -> Result<Registration, StorageError> {
        if !valid_id(key) || !valid_id(name) || revision.is_some_and(|v| !valid_id(v)) {
            return Err(StorageError::InvalidInput("prepared registration"));
        }
        let root = self.prepared.get_mut(id).ok_or(StorageError::NotFound)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        root.verify(&tx, ns)?;
        // Replay precedes capacity and path checks: a released child may no longer exist.
        let replay = tx.query_row(
            "SELECT workspace_ref,binding IS NULL,workspace_id=?4 AND directory=?5 AND preparation_revision IS ?6
             FROM prepared_workspaces WHERE owner_id=?1 AND client_id=?2 AND registration_key=?3",
            params![ns.owner_id, ns.client_id, key, id, name, revision],
            |r| Ok((Registration { reference: r.get(0)?, released: r.get(1)? }, r.get::<_, bool>(2)?)),
        ).optional()?;
        if let Some((entry, same)) = replay {
            return same
                .then_some(entry)
                .ok_or(StorageError::IdempotencyConflict);
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM prepared_workspaces WHERE workspace_id=?1 AND directory=?2)",
            params![id, name],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::IdempotencyConflict);
        }
        let (total, active): (u32, u32) = tx.query_row(
            "SELECT (SELECT count(*) FROM prepared_workspaces WHERE workspace_id=?1),
                    (SELECT count(*) FROM prepared_workspaces WHERE workspace_id=?1 AND binding IS NOT NULL)",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if total >= root.policy.max_history {
            return Err(StorageError::WorkspaceHistoryCapacity);
        }
        if active >= root.policy.max_active {
            return Err(StorageError::WorkspaceCapacity);
        }
        let child = root.anchor.child(name).map_err(unavailable)?;
        let identity = format!("{:x}:{:x}", child.device, child.inode);
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM prepared_workspaces WHERE physical_id=?1)",
            [&identity],
            |r| r.get::<_, bool>(0),
        )? {
            return Err(StorageError::IdempotencyConflict);
        }
        let binding = serde_json::to_vec(&(&root.policy.revision, &child)).map_err(unavailable)?;
        let reference: String = tx.query_row(
            "INSERT INTO prepared_workspaces(workspace_ref,workspace_id,owner_id,client_id,registration_key,directory,preparation_revision,binding,physical_id)
             VALUES ('ws_'||lower(hex(randomblob(16))),?1,?2,?3,?4,?5,?6,?7,?8) RETURNING workspace_ref",
            params![id, ns.owner_id, ns.client_id, key, name, revision, binding, identity],
            |r| r.get(0),
        )?;
        root.commit(tx)?;
        Ok(Registration {
            reference,
            released: false,
        })
    }

    pub(crate) fn resolve_prepared(
        &self,
        ns: &Namespace,
        id: &str,
        reference: &str,
    ) -> Result<WorkspacePlan, StorageError> {
        let root = self.prepared.get(id).ok_or(StorageError::NotFound)?;
        root.verify(&self.connection, ns)?;
        root.plan(&self.connection, reference, true)
    }

    pub(crate) fn prepared_policy(
        &self,
        ns: &Namespace,
        reference: &str,
    ) -> Result<String, StorageError> {
        if self.prepared.is_empty() {
            return Err(StorageError::NotFound);
        }
        self.connection.query_row(
            "SELECT workspace_id FROM prepared_workspaces WHERE owner_id=?1 AND client_id=?2 AND workspace_ref=?3",
            params![ns.owner_id, ns.client_id, reference],
            |r| r.get(0),
        ).optional()?.ok_or(StorageError::NotFound)
    }

    pub(crate) fn prepared_run_plan(
        &self,
        ns: &Namespace,
        run: &str,
        id: &str,
        execute: bool,
    ) -> Result<WorkspacePlan, StorageError> {
        let root = self.prepared.get(id).ok_or(StorageError::NotFound)?;
        root.verify(&self.connection, ns)?;
        let reference: String = self.connection.query_row(
            "SELECT workspace_ref FROM prepared_runs WHERE owner_id=?1 AND client_id=?2 AND run_id=?3",
            params![ns.owner_id,ns.client_id,run],
            |r|r.get(0),
        ).optional()?.ok_or(StorageError::NotFound)?;
        root.plan(&self.connection, &reference, execute)
    }

    pub(crate) fn prepared_status(
        &self,
        ns: &Namespace,
        id: &str,
        reference: &str,
    ) -> Result<(Registration, Vec<String>), StorageError> {
        let root = self.prepared.get(id).ok_or(StorageError::NotFound)?;
        let tx = self.connection.unchecked_transaction()?;
        root.verify(&tx, ns)?;
        let (entry, mut reasons) = status(&tx, id, reference)?;
        if !entry.released && root.plan(&tx, reference, false).is_err() {
            reasons.push("identity_unverified".into());
        }
        Ok((entry, reasons))
    }

    pub(crate) fn release_prepared(
        &mut self,
        ns: &Namespace,
        id: &str,
        reference: &str,
        confirm_end_sessions: bool,
    ) -> Result<Registration, StorageError> {
        if !confirm_end_sessions {
            return Err(StorageError::InvalidInput("confirm_end_sessions"));
        }
        let root = self.prepared.get_mut(id).ok_or(StorageError::NotFound)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        root.verify(&tx, ns)?;
        let (mut entry, busy) = status(&tx, id, reference)?;
        if entry.released {
            return Ok(entry);
        }
        if !busy.is_empty() {
            return Err(StorageError::WorkspaceInUse);
        }
        root.plan(&tx, reference, false)?;
        if tx.execute(
            "UPDATE prepared_workspaces SET binding=NULL,physical_id=NULL WHERE workspace_ref=?1 AND binding IS NOT NULL",
            [reference],
        )? != 1 {
            return Err(StorageError::InvalidState);
        }
        root.commit(tx)?;
        entry.released = true;
        Ok(entry)
    }

    /// Only after exclusive recovery or offline maintenance has reconciled the journals.
    pub(crate) fn reconcile_prepared_uses(&mut self) -> Result<(), StorageError> {
        if !self.prepared.is_empty() {
            self.connection.execute("UPDATE prepared_runs AS p SET settled=1 WHERE settled=0 AND EXISTS (
                SELECT 1 FROM workspace_settlements z JOIN run_workspaces w USING(owner_id,client_id,run_id)
                JOIN runs r USING(owner_id,client_id,run_id)
                WHERE z.owner_id=p.owner_id AND z.client_id=p.client_id AND z.run_id=p.run_id AND NOT w.held AND NOT w.uncertain
                AND r.state IN ('succeeded','failed','cancelled','timed_out','interrupted'))",[])?;
        }
        Ok(())
    }

    /// Only the owner of the completed file tasks and journal settlement may acknowledge use.
    pub(crate) fn settle_prepared_use(
        &mut self,
        ns: &Namespace,
        run_id: &str,
    ) -> Result<(), StorageError> {
        self.connection.execute(
            "UPDATE prepared_runs SET settled=1
            WHERE owner_id=?1 AND client_id=?2 AND run_id=?3 AND EXISTS (
                SELECT 1 FROM workspace_settlements z JOIN run_workspaces w USING(owner_id,client_id,run_id)
                JOIN runs r USING(owner_id,client_id,run_id)
                WHERE z.owner_id=?1 AND z.client_id=?2 AND z.run_id=?3 AND NOT w.held AND NOT w.uncertain
                AND r.state IN ('succeeded','failed','cancelled','timed_out','interrupted'))",
            params![ns.owner_id, ns.client_id, run_id],
        )?;
        Ok(())
    }
}

fn status(
    db: &Connection,
    id: &str,
    reference: &str,
) -> Result<(Registration, Vec<String>), StorageError> {
    let released: bool = db.query_row(
        "SELECT binding IS NULL FROM prepared_workspaces WHERE workspace_id=?1 AND workspace_ref=?2",
        params![id, reference],
        |r| r.get(0),
    ).optional()?.ok_or(StorageError::NotFound)?;
    let mut stmt = db.prepare(
        "SELECT DISTINCT CASE WHEN r.state='queued' THEN 'queued'
          WHEN r.state IN ('preparing','running','validating') THEN 'running'
          WHEN w.uncertain IS NOT 0 OR w.held IS NOT 0 OR s.session_id IS NULL OR s.reserved_run_id=p.run_id THEN 'recovery_required'
          ELSE 'unsettled' END FROM prepared_runs p
        LEFT JOIN runs r USING(owner_id,client_id,run_id)
        LEFT JOIN sessions s ON s.owner_id=r.owner_id AND s.client_id=r.client_id AND s.session_id=r.session_id
        LEFT JOIN run_workspaces w ON w.owner_id=p.owner_id AND w.client_id=p.client_id AND w.run_id=p.run_id
        WHERE p.workspace_ref=?1 AND (NOT p.settled OR w.held IS NOT 0 OR w.uncertain IS NOT 0
        OR s.session_id IS NULL OR s.reserved_run_id=p.run_id OR r.state IN ('queued','preparing','running','validating')) ORDER BY 1",
    )?;
    let busy = stmt
        .query_map([reference], |r| r.get(0))?
        .collect::<Result<Vec<String>, _>>()?;
    Ok((
        Registration {
            reference: reference.into(),
            released,
        },
        busy,
    ))
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;

pub(super) fn pin(
    tx: &Transaction<'_>,
    roots: &HashMap<String, Root>,
    admission: &ServiceAdmission,
    run_id: &str,
) -> Result<(), StorageError> {
    let plan = admission.workspace.as_ref();
    let Some(reference) = plan.and_then(|p| p.prepared_ref.as_deref()) else {
        if roots.contains_key(&admission.workspace_id) {
            return Err(StorageError::InvalidInput("workspace_ref"));
        }
        if let Some(plan) = plan {
            let directory = match &plan.location {
                Location::Existing { directory }
                | Location::Managed {
                    root: directory, ..
                } => directory,
            };
            if roots.values().any(|r| {
                let reserved = &r.anchor.root;
                directory.device == reserved.device
                    && (directory.resource_path.starts_with(&reserved.resource_path)
                        || reserved.resource_path.starts_with(&directory.resource_path))
            }) {
                return Err(StorageError::InvalidState);
            }
        }
        return Ok(());
    };
    let root = roots
        .get(&admission.workspace_id)
        .ok_or(StorageError::NotFound)?;
    let ns = &admission.namespace;
    root.verify(tx, ns)?;
    if plan != Some(&root.plan(tx, reference, true)?) {
        return Err(StorageError::SessionIncompatible);
    }
    tx.execute(
        "INSERT INTO prepared_runs(owner_id,client_id,run_id,workspace_ref) VALUES (?1,?2,?3,?4)",
        params![ns.owner_id, ns.client_id, run_id, reference],
    )?;
    Ok(())
}
