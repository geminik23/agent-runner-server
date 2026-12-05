use super::{Namespace, SqliteStore, StorageError, service::ServiceAdmission, skills};
use crate::observations::{Observations, Snapshot, public_label};
use rusqlite::{OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use std::{sync::OnceLock, time::Instant};

// Only the connection-local temporary table contains ticks. A restart loses the baseline.
pub(super) fn tick() -> i64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as i64
}
pub(super) fn admit(
    tx: &Transaction<'_>,
    a: &ServiceAdmission,
    run: &str,
    attempt: &str,
) -> Result<(), StorageError> {
    tx.execute("INSERT INTO run_observations(owner_id,client_id,run_id,attempt_id,profile_revision,workspace_revision) VALUES (?1,?2,?3,?4,?5,?6)",params![a.namespace.owner_id,a.namespace.client_id,run,attempt,public_label(&a.profile_revision),a.workspace.as_ref().and_then(|w|public_label(&w.revision))])?;
    Ok(())
}
pub(super) fn finish(
    tx: &Transaction<'_>,
    ns: &Namespace,
    run: &str,
    attempt: &str,
    obs: &Observations,
    stopped: bool,
) -> Result<(), StorageError> {
    let ticks: Option<(i64, Option<i64>)> = tx
        .query_row(
            "DELETE FROM temp.attempt_clock WHERE attempt=?1 RETURNING admitted,claimed",
            [attempt],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let ms = |start: i64, end: i64| {
        end.checked_sub(start)
            .and_then(|n| u64::try_from(n).ok())
            .map(|n| n / 1_000_000)
    };
    let queue = ticks.and_then(|(a, c)| ms(a, c?));
    let total = ticks.and_then(|(a, _)| ms(a, tick()));
    let bytes = obs.encode(queue, total, stopped);
    tx.execute("UPDATE run_observations SET terminal=?5 WHERE owner_id=?1 AND client_id=?2 AND run_id=?3 AND attempt_id=?4",params![ns.owner_id,ns.client_id,run,attempt,bytes])?;
    Ok(())
}
impl SqliteStore {
    pub(crate) fn run_observations(
        &self,
        ns: &Namespace,
        id: &str,
        show_skills: bool,
        identifier: usize,
        budget: usize,
    ) -> Result<Option<Value>, StorageError> {
        let tx = self.connection.unchecked_transaction()?;
        let sql = "SELECT r.state,r.runtime,j.profile_id,j.workspace_id,o.profile_revision,o.workspace_revision,
                        o.terminal,o.attempt_id IS NOT NULL
                   FROM runs r LEFT JOIN service_jobs j USING(owner_id,client_id,run_id)
                   LEFT JOIN run_observations o USING(owner_id,client_id,run_id,attempt_id)
                  WHERE r.owner_id=?1 AND r.client_id=?2 AND r.run_id=?3";
        let row = tx.query_row(sql, params![ns.owner_id, ns.client_id, id], |r| {
            let label = |i: usize| r.get::<_, Option<String>>(i)
                .map(|v| v.as_deref().and_then(public_label).map(str::to_owned));
            let bytes: Option<Vec<u8>> = r.get(6)?;
            let snapshot = bytes.as_deref().map(serde_json::from_slice::<Snapshot>)
                .transpose().map_err(|_| rusqlite::Error::InvalidQuery)?;
            let s = snapshot.as_ref();
            Ok(json!({
                "run_id":id,"state":r.get::<_,String>(0)?,"recorded":r.get::<_,bool>(7)?,
                "profile":{"id":label(2)?,"revision":label(4)?},
                "workspace":{"id":label(3)?,"revision":label(5)?},
                "runtime":{
                    "name":label(1)?,"observed_version":s.and_then(|v|v.observed_version.as_ref()),
                    "version_policy":s.and_then(|v|v.version_policy.as_ref())
                },
                "timing":{
                    "queue_ms":s.and_then(|v|v.queue_ms),"preparation_ms":s.and_then(|v|v.preparation_ms),
                    "execution_ms":s.and_then(|v|v.execution_ms),"cleanup_ms":s.and_then(|v|v.cleanup_ms),
                    "total_ms":s.and_then(|v|v.total_ms)
                },
                "usage":s.and_then(|v|v.usage.as_ref())
            }))
        }).optional()?;
        let Some(mut value) = row else {
            return Ok(None);
        };
        if show_skills && value["recorded"] == true {
            let bounds = skills::SkillBounds {
                markdown: 0,
                metadata: 0,
                identifier: identifier.min(128),
            };
            match skills::bundle(&tx, "run", ns, id, bounds) {
                Ok(refs)
                    if refs.iter().all(|r| {
                        public_label(&r.skill_id).is_some() && public_label(&r.version).is_some()
                    }) =>
                {
                    value["skills"] = json!(refs)
                }
                Ok(_) | Err(StorageError::InvalidInput(_)) => value["skills_omitted"] = json!(true),
                Err(e) => return Err(e),
            }
        }
        tx.commit()?;
        let over = |v: &Value| v.to_string().len() > budget.min(16384);
        if over(&value)
            && let Some(a) = value["usage"]["observations"].as_array()
            && !a.is_empty()
        {
            value["usage"]["observations"] = json!([]);
            value["usage"]["omitted"] = json!(true);
            value["usage"]["status"] = json!("partial");
        }
        if over(&value) && value.get("skills").is_some() {
            value.as_object_mut().unwrap().remove("skills");
            value["skills_omitted"] = json!(true);
        }
        if over(&value) && value["usage"]["invocation"].is_object() {
            value["usage"]["invocation"] = Value::Null;
            value["usage"]["omitted"] = json!(true);
            value["usage"]["status"] = json!("partial");
        }
        if over(&value) {
            return Err(StorageError::InvalidInput("metadata limit"));
        }
        Ok(Some(value))
    }
}
