//! Optional attempt observations are not execution identity or durable progress events.
use serde::{Deserialize, Serialize};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

pub(crate) fn public_label(s: &str) -> Option<&str> {
    (!s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-+".contains(&b)))
    .then_some(s)
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    Invocation,
    Session,
    Step,
    Unknown,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Total,
    Cumulative,
    Delta,
    Subtotal,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Basis {
    ProviderReported,
    AgentCalculated,
    Unknown,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cost {
    pub amount: String,
    pub currency: String,
    pub basis: Basis,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Tokens {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub reasoning: Option<u64>,
    pub total: Option<u64>,
    pub input_basis: Option<String>,
    pub output_basis: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Measurement {
    pub source: String,
    pub scope: Scope,
    pub kind: Kind,
    pub model: Option<String>,
    pub tokens: Option<Tokens>,
    pub cost: Option<Cost>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub zero_origin: Option<String>,
}
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Complete,
    Partial,
    Unavailable,
    #[default]
    Unsupported,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Usage {
    pub(crate) status: Status,
    pub(crate) invocation: Option<Measurement>,
    pub(crate) observations: Vec<Measurement>,
    pub(crate) omitted: bool,
}
impl Usage {
    pub fn unavailable() -> Self {
        Self {
            status: Status::Unavailable,
            ..Self::default()
        }
    }
    pub fn omit(&mut self) {
        self.omitted = true;
        self.status = Status::Partial;
        self.invocation = None;
    }
    /// Only a verified, non-overlapping invocation total can be promoted by an adapter.
    pub fn record(&mut self, m: Measurement, complete: bool) {
        if m.cost.as_ref().is_some_and(|c| {
            c.currency.len() != 3
                || !c.currency.bytes().all(|b| b.is_ascii_uppercase())
                || c.amount.len() > 64
                || !c.amount.starts_with(|b: char| b.is_ascii_digit())
                || serde_json::from_str::<serde_json::Number>(&c.amount).is_err()
        }) || m.zero_origin.as_deref().is_some_and(|v| v != "unknown")
            || m.tokens.as_ref().is_some_and(|t| {
                !matches!(
                    t.input_basis.as_deref(),
                    None | Some("unknown" | "includes_cache_read" | "non_cached")
                ) || !matches!(
                    t.output_basis.as_deref(),
                    None | Some("unknown" | "visible" | "includes_reasoning")
                )
            })
            || self.observations.len() >= 32
            || (m.model.is_some()
                && self
                    .observations
                    .iter()
                    .filter(|v| v.model.is_some())
                    .count()
                    >= 16)
            || public_label(&m.source).is_none()
            || m.model
                .as_deref()
                .is_some_and(|s| public_label(s).is_none())
        {
            self.omit();
            return;
        }
        if complete
            && !self.omitted
            && m.scope == Scope::Invocation
            && m.kind == Kind::Total
            && m.model.is_none()
            && m.zero_origin.is_none()
        {
            if self.invocation.is_some() {
                self.omit();
                return;
            }
            self.invocation = Some(m.clone());
            self.status = Status::Complete;
        } else if self.invocation.is_none() {
            self.status = Status::Partial;
        }
        self.observations.push(m);
        if serde_json::to_vec(self).map_or(true, |v| v.len() > 8192) {
            self.observations.pop();
            self.omit();
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    pub observed_version: Option<String>,
    pub version_policy: Option<String>,
    pub usage: Option<Usage>,
    pub queue_ms: Option<u64>,
    pub preparation_ms: Option<u64>,
    pub execution_ms: Option<u64>,
    pub cleanup_ms: Option<u64>,
    pub total_ms: Option<u64>,
}
#[derive(Default, Debug)]
struct Capture {
    snapshot: Snapshot,
    claimed: Option<Instant>,
    started: Option<Instant>,
    exited: Option<Instant>,
}

/// Per-attempt sink, independent of the event buffer and result payload budget.
#[derive(Clone, Debug, Default)]
pub struct Observations(Arc<Mutex<Capture>>);
fn elapsed(start: Option<Instant>, end: Instant) -> Option<u64> {
    end.checked_duration_since(start?)?
        .as_millis()
        .try_into()
        .ok()
}
impl Observations {
    pub(crate) fn claim(&self) {
        if let Ok(mut c) = self.0.lock() {
            c.claimed = Some(Instant::now());
        }
    }
    pub(crate) fn handoff(&self) {
        if let Ok(mut c) = self.0.lock() {
            c.snapshot.usage = Some(Usage::default());
            c.snapshot.preparation_ms = elapsed(c.claimed, Instant::now());
        }
    }
    pub(crate) fn cli(&self, version: &str, pinned: bool) {
        if let Ok(mut c) = self.0.lock() {
            c.snapshot.usage = Some(Usage::unavailable());
            c.snapshot.version_policy =
                Some(if pinned { "pinned" } else { "accept_any" }.to_owned());
            // Do not publish free-form stdout from a custom probe.
            let number = version
                .strip_prefix("codex-cli ")
                .or_else(|| version.strip_prefix("opencode v"))
                .or_else(|| version.strip_suffix(" (Claude Code)"))
                .unwrap_or(version);
            if version.len() <= 128
                && number.split('.').count() == 3
                && number
                    .split('.')
                    .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
            {
                c.snapshot.observed_version = Some(version.to_owned());
            }
        }
    }
    pub fn started(&self) {
        if let Ok(mut c) = self.0.lock() {
            c.started = Some(Instant::now());
        }
    }
    pub fn exited(&self) {
        if let Ok(mut c) = self.0.lock() {
            let now = Instant::now();
            c.snapshot.execution_ms = elapsed(c.started, now);
            c.exited = Some(now);
        }
    }
    pub fn settled(&self) {
        if let Ok(mut c) = self.0.lock() {
            c.snapshot.cleanup_ms = elapsed(c.exited, Instant::now());
        }
    }
    pub fn usage(&self, usage: Usage) {
        if let Ok(mut c) = self.0.lock() {
            c.snapshot.usage = Some(usage);
        }
    }
    pub(crate) fn encode(
        &self,
        queue: Option<u64>,
        total: Option<u64>,
        stopped: bool,
    ) -> Option<Vec<u8>> {
        let mut c = self.0.lock().ok()?;
        let s = &mut c.snapshot;
        s.queue_ms = queue;
        s.total_ms = total;
        if stopped
            && let Some(u) = s.usage.as_mut()
            && u.status == Status::Complete
        {
            u.omit();
        }
        serde_json::to_vec(s).ok().filter(|b| b.len() <= 16384)
    }
}
