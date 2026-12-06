//! Operator policy is local to the daemon. Only the admitted group and first-claim deadline persist.
use super::{SqliteStore, StorageError};
use rusqlite::params;
use std::collections::HashMap;

#[derive(Default)]
pub(crate) struct CapacityPolicy {
    pub groups: HashMap<String, i64>,
    pub profiles: HashMap<String, String>,
    pub queue_timeout_ms: Option<i64>,
}

pub(crate) struct GroupUsage {
    pub held: i64,
    pub queued: i64,
    pub quarantined: i64,
}

impl CapacityPolicy {
    pub fn queue_deadline(
        &self,
        admitted: i64,
        deadline: i64,
    ) -> Result<Option<i64>, StorageError> {
        self.queue_timeout_ms
            .map(|timeout| {
                admitted
                    .checked_add(timeout)
                    .map(|t| t.min(deadline))
                    .ok_or(StorageError::InvalidInput("queue timeout"))
            })
            .transpose()
    }
}

impl SqliteStore {
    /// Do not let a restart move waiting or potentially live work to a different group.
    pub(crate) fn verify_capacity(&self, policy: &CapacityPolicy) -> Result<(), StorageError> {
        // The initial read-only check may be inspecting a newly locked, empty database.
        if !self.connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM main.sqlite_schema)",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        let mut stmt = self
            .connection
            .prepare("SELECT DISTINCT profile_id, resource_group FROM capacity_reservations")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let profile: String = row.get(0)?;
            let saved: Option<String> = row.get(1)?;
            if saved.as_ref() != policy.profiles.get(&profile)
                || saved.is_some_and(|id| !policy.groups.contains_key(&id))
            {
                return Err(StorageError::InvalidState);
            }
        }
        Ok(())
    }

    pub(crate) fn configure_capacity(
        &mut self,
        policy: CapacityPolicy,
    ) -> Result<(), StorageError> {
        self.verify_capacity(&policy)?;
        let tx = self.connection.transaction()?;
        tx.execute("DELETE FROM temp.group_limits", [])?;
        for (id, limit) in &policy.groups {
            tx.execute(
                "INSERT INTO temp.group_limits VALUES (?1, ?2)",
                params![id, limit],
            )?;
        }
        tx.commit()?;
        self.capacity = policy;
        Ok(())
    }

    pub(crate) fn group_usage(&self) -> Result<HashMap<String, GroupUsage>, StorageError> {
        let mut stmt = self.connection.prepare(
            "SELECT resource_group, count(*) FILTER (WHERE NOT queued), sum(queued), sum(quarantined)
             FROM capacity_reservations WHERE resource_group IS NOT NULL GROUP BY resource_group")?;
        stmt.query_map([], |r| {
            Ok((
                r.get(0)?,
                GroupUsage {
                    held: r.get(1)?,
                    queued: r.get(2)?,
                    quarantined: r.get(3)?,
                },
            ))
        })?
        .collect::<Result<_, _>>()
        .map_err(Into::into)
    }
}
