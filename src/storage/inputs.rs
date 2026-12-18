//! Opt-in logical erasure, independent of result and delivery retention.
use super::{
    Namespace, SqliteStore, StorageError, StoredRun,
    service::{ServiceAdmission, ServiceClock},
};
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

const VERSION: i64 = 1;
type Mac256 = Hmac<Sha256>;
pub(crate) struct InputPolicy {
    pub key: Zeroizing<[u8; 32]>,
    pub retention_ms: Option<i64>,
}
impl InputPolicy {
    fn mac(&self, domain: &[u8]) -> Mac256 {
        let mut h = Mac256::new_from_slice(self.key.as_slice()).expect("HMAC accepts 32 bytes");
        h.update(domain);
        h
    }
    fn id(&self) -> [u8; 32] {
        self.mac(b"agent-runner/request-key/v1\0")
            .finalize()
            .into_bytes()
            .into()
    }
    fn request(&self, ns: &Namespace, key: &str, normalized: &[u8]) -> Mac256 {
        let mut h = self.mac(b"agent-runner/normalized-request\0");
        h.update(&VERSION.to_be_bytes());
        for part in [
            ns.owner_id.as_bytes(),
            ns.client_id.as_bytes(),
            key.as_bytes(),
            normalized,
        ] {
            h.update(&(part.len() as u64).to_be_bytes());
            h.update(part);
        }
        h
    }
}
fn checked<'a>(
    policy: Option<&'a InputPolicy>,
    id: &[u8],
    version: i64,
) -> Result<&'a InputPolicy, StorageError> {
    let p = policy.ok_or(StorageError::InvalidState)?;
    if version != VERSION || !bool::from(p.id().as_slice().ct_eq(id)) {
        return Err(StorageError::InvalidState);
    }
    Ok(p)
}
impl SqliteStore {
    pub(crate) fn verify_inputs(&self, policy: Option<&InputPolicy>) -> Result<(), StorageError> {
        if !self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema)",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let mut query = self
            .connection
            .prepare("SELECT DISTINCT key_id,normalization FROM input_retention LIMIT 2")?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            checked(policy, &row.get::<_, Vec<u8>>(0)?, row.get(1)?)?;
        }
        Ok(())
    }

    pub(crate) fn configure_inputs(
        &mut self,
        policy: Option<InputPolicy>,
    ) -> Result<(), StorageError> {
        self.verify_inputs(policy.as_ref())?;
        self.input_policy = policy;
        Ok(())
    }
    pub(super) fn purge_inputs(&mut self, clock: ServiceClock) -> Result<(), StorageError> {
        let Some(policy) = self.input_policy.as_ref() else {
            return Ok(());
        };
        // Wait for terminal settlement and all charged delivery bindings, including inbox retention.
        const DUE: &str = "SELECT i.owner_id,i.client_id,i.run_id,i.key_id,i.normalization,i.digest,r.idempotency_key,r.normalized_request
          FROM input_retention i JOIN runs r USING(owner_id,client_id,run_id)
          JOIN sessions s USING(owner_id,client_id,session_id)
          LEFT JOIN run_workspaces w USING(owner_id,client_id,run_id)
          WHERE i.purged=0 AND i.expires_ms<=?1 AND r.state IN ('succeeded','failed','timed_out','cancelled','interrupted')
          AND s.reserved_run_id IS NOT r.run_id
          AND (w.run_id IS NULL OR (w.held=0 AND w.uncertain=0 AND EXISTS(SELECT 1 FROM workspace_settlements z WHERE z.owner_id=i.owner_id AND z.client_id=i.client_id AND z.run_id=i.run_id)))
          AND NOT EXISTS(SELECT 1 FROM completion_bindings b WHERE b.owner_id=i.owner_id AND b.client_id=i.client_id AND b.run_id=i.run_id AND b.charged=1)
          ORDER BY i.expires_ms LIMIT 64";
        if !self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM input_retention WHERE purged=0 AND expires_ms<=?1)",
            [clock.read()?],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut due = Vec::new();
        {
            let mut stmt = tx.prepare(DUE)?;
            let mut rows = stmt.query([clock.read()?])?;
            while let Some(row) = rows.next()? {
                let ns = Namespace {
                    owner_id: row.get(0)?,
                    client_id: row.get(1)?,
                };
                checked(
                    Some(policy),
                    row.get_ref(3)?
                        .as_blob()
                        .map_err(|_| StorageError::InvalidState)?,
                    row.get(4)?,
                )?;
                policy
                    .request(&ns, &row.get::<_, String>(6)?, &row.get::<_, Vec<u8>>(7)?)
                    .verify_slice(&row.get::<_, Vec<u8>>(5)?)
                    .map_err(|_| StorageError::InvalidState)?;
                due.push((ns, row.get::<_, String>(2)?));
            }
        }
        for (ns, id) in due {
            let args = params![ns.owner_id, ns.client_id, id];
            tx.execute(
                "DELETE FROM attempt_prompt_snapshots WHERE owner_id=?1 AND client_id=?2 AND run_id=?3", args,
            )?;
            let cleared=tx.execute(
                "UPDATE runs SET normalized_request=X'',manifest=X'' WHERE owner_id=?1 AND client_id=?2 AND run_id=?3",args,
            )?;
            let marked=tx.execute(
                "UPDATE input_retention SET purged=1 WHERE owner_id=?1 AND client_id=?2 AND run_id=?3 AND purged=0
                 AND NOT EXISTS(SELECT 1 FROM attempt_prompt_snapshots WHERE owner_id=?1 AND client_id=?2 AND run_id=?3)
                 AND EXISTS(SELECT 1 FROM runs WHERE owner_id=?1 AND client_id=?2 AND run_id=?3 AND normalized_request=X'' AND manifest=X'')", args,
            )?;
            if cleared != 1 || marked != 1 {
                return Err(StorageError::InvalidState);
            }
        }
        tx.commit()?;
        Ok(())
    }
}
pub(super) fn enroll(
    tx: &Transaction<'_>,
    p: Option<&InputPolicy>,
    a: &ServiceAdmission,
    id: &str,
) -> Result<(), StorageError> {
    if let Some(p) = p
        && let Some(ms) = p.retention_ms
    {
        let digest = p
            .request(&a.namespace, &a.idempotency_key, &a.normalized_request)
            .finalize()
            .into_bytes();
        let stored = tx.execute(
            "INSERT INTO input_retention(owner_id,client_id,run_id,retention_ms,normalization,key_id,digest)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![a.namespace.owner_id,a.namespace.client_id,id,ms,VERSION,p.id(),&digest[..]],
        )?;
        if stored != 1 {
            return Err(StorageError::InvalidState);
        }
    }
    Ok(())
}
pub(super) fn finish(
    tx: &Transaction<'_>,
    ns: &Namespace,
    id: &str,
    now: i64,
) -> Result<(), StorageError> {
    let period: Option<i64> = tx.query_row(
        "SELECT retention_ms FROM input_retention WHERE owner_id=?1 AND client_id=?2 AND run_id=?3",
        params![ns.owner_id,ns.client_id,id],|row|row.get(0),
    ).optional()?;
    if let Some(period) = period {
        let expiry = now.checked_add(period).ok_or(StorageError::InvalidState)?;
        if tx.execute(
            "UPDATE input_retention SET expires_ms=?4 WHERE owner_id=?1 AND client_id=?2 AND run_id=?3 AND expires_ms IS NULL",
            params![ns.owner_id,ns.client_id,id,expiry],
        )? != 1 {
            return Err(StorageError::InvalidState);
        }
    }
    Ok(())
}
pub(super) fn compare(
    db: &Connection,
    policy: Option<&InputPolicy>,
    ns: &Namespace,
    run: &StoredRun,
    normalized: &[u8],
) -> Result<(), StorageError> {
    let row = db.query_row(
        "SELECT normalization,key_id,digest FROM input_retention WHERE owner_id=?1 AND client_id=?2 AND run_id=?3",
        params![ns.owner_id,ns.client_id,run.run_id],
        |r|Ok((r.get::<_,i64>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,Vec<u8>>(2)?)),
    ).optional()?;
    let same = if let Some((version, id, digest)) = row {
        checked(policy, &id, version)?
            .request(ns, &run.idempotency_key, normalized)
            .verify_slice(&digest)
            .is_ok()
    } else {
        run.normalized_request == normalized
    };
    if same {
        Ok(())
    } else {
        Err(StorageError::IdempotencyConflict)
    }
}
