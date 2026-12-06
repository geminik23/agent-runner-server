//! Bounded terminal observations. No prompt, backend message or CLI output is part of this contract.

use rusqlite::{Transaction, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    Namespace, SqliteStore, StorageError, TerminalState,
    service::{Candidate, ServiceClock},
};
use crate::core::{
    BackendError, CleanupState, DispatchStatus, ExecutionOutcome, ExecutionResult,
    SessionDisposition, WarningObservation,
};

// Do not forward arbitrary error codes supplied by a third-party backend.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Code {
    InvalidExecutionSnapshot,
    ProfileUnavailable,
    ExecutionSnapshotUnavailable,
    BackendCompatibilityUnavailable,
    StateDirectoryChanged,
    ExecutableChanged,
    HelperProbeFailed,
    HelperProbeTimeout,
    HelperVersionMismatch,
    CliProbeFailed,
    CliProbeTimeout,
    CliVersionMismatch,
    WorkspaceJournalCapacity,
    WorkspaceBindingUncertain,
    WorkspaceNotStarted,
    WorkspaceUnavailable,
    UnsupportedWorkspaceConfiguration,
    WorkspaceMaterializationUncertain,
    WorkspaceRecoveryUncertain,
    PromptSnapshotUnavailable,
    LaunchNotAuthorized,
    SkillNotAuthorized,
    InvalidBackendObservation,
    BackendOrEventFailure,
    ResultLimitExceeded,
    InvalidOrUnsupportedJson,
    SchemaMismatch,
    ValidationLimitExceeded,
    InvalidRequest,
    IncompatibleSession,
    BackendFailed,
    NativeSessionMissing,
    NativeSessionUnverifiable,
    SessionIdentityMismatch,
    CliInputInvalid,
    CliStartFailed,
    CliExecutionFailed,
    InvalidCliOutput,
    CliTurnFailed,
    CliReportedError,
    CliResultFailed,
    IncompleteResult,
    EventSinkUnavailable,
    ScriptedFailure,
    Cancelled,
    TimedOut,
    Interrupted,
}

impl Code {
    fn known(code: &str) -> Self {
        Self::deserialize(serde::de::value::StrDeserializer::<serde::de::value::Error>::new(code))
            .unwrap_or(Self::BackendFailed)
    }

    fn backend(error: &BackendError) -> Self {
        match error {
            BackendError::InvalidRequest => Self::InvalidRequest,
            BackendError::IncompatibleSession => Self::IncompatibleSession,
            BackendError::ExecutionFailed { code, .. } => Self::known(code),
        }
    }

    fn category(self) -> &'static str {
        use Code::*;
        match self {
            InvalidExecutionSnapshot
            | ProfileUnavailable
            | ExecutionSnapshotUnavailable
            | PromptSnapshotUnavailable
            | CliInputInvalid
            | InvalidRequest => "configuration",
            BackendCompatibilityUnavailable
            | StateDirectoryChanged
            | ExecutableChanged
            | HelperProbeFailed
            | HelperVersionMismatch
            | CliProbeFailed
            | CliVersionMismatch => "compatibility",
            WorkspaceJournalCapacity
            | WorkspaceBindingUncertain
            | WorkspaceNotStarted
            | WorkspaceUnavailable
            | UnsupportedWorkspaceConfiguration
            | WorkspaceMaterializationUncertain
            | WorkspaceRecoveryUncertain => "workspace",
            LaunchNotAuthorized | SkillNotAuthorized => "authorization",
            IncompatibleSession
            | NativeSessionMissing
            | NativeSessionUnverifiable
            | SessionIdentityMismatch => "session",
            ResultLimitExceeded | InvalidCliOutput | IncompleteResult => "output",
            InvalidOrUnsupportedJson | SchemaMismatch | ValidationLimitExceeded => "validation",
            TimedOut | HelperProbeTimeout | CliProbeTimeout => "timeout",
            Interrupted | Cancelled => "stop",
            InvalidBackendObservation | BackendOrEventFailure | EventSinkUnavailable => "internal",
            BackendFailed | CliStartFailed | CliExecutionFailed | CliTurnFailed
            | CliReportedError | CliResultFailed | ScriptedFailure => "execution",
        }
    }
}

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Queue,
    Preparation,
    Preflight,
    Execution,
    Validation,
    Result,
    Recovery,
    #[default]
    Unknown,
}

#[derive(Default, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Facts {
    phase: Phase,
    code: Option<Code>,
    warning_observation: Option<WarningObservation>,
    warning_count: Option<usize>,
    validation_passed: Option<bool>,
    output_omitted: bool,
    warnings_omitted: bool,
}

impl Facts {
    pub(crate) fn reason(&self) -> Value {
        json!(self.code)
    }
    pub fn preparation(reason: &str) -> Self {
        Self {
            phase: Phase::Preparation,
            code: Some(Code::known(reason)),
            ..Self::default()
        }
    }

    pub fn preflight(error: Option<&BackendError>) -> Self {
        Self {
            phase: Phase::Preflight,
            code: Some(error.map_or(Code::BackendCompatibilityUnavailable, Code::backend)),
            ..Self::default()
        }
    }

    pub fn recovery() -> Self {
        Self {
            phase: Phase::Recovery,
            ..Self::default()
        }
    }

    pub fn execution(result: &ExecutionResult) -> Self {
        Self {
            phase: if result.dispatch == DispatchStatus::ProvenUnstarted {
                Phase::Preflight
            } else {
                Phase::Execution
            },
            code: match &result.outcome {
                ExecutionOutcome::Failed(e) => Some(Code::backend(e)),
                ExecutionOutcome::Cancelled => Some(Code::Cancelled),
                _ => None,
            },
            warning_observation: Some(result.warning_observation),
            warning_count: Some(result.warnings.len()),
            ..Self::default()
        }
    }

    pub fn invalid_observation(reason: &str) -> Self {
        Self {
            phase: Phase::Execution,
            code: Some(Code::known(reason)),
            ..Self::default()
        }
    }

    pub fn validated(mut self, reason: Option<&str>) -> Self {
        self.phase = Phase::Validation;
        self.validation_passed = Some(reason.is_none());
        self.code = reason.map(Code::known);
        self.output_omitted = reason == Some("validation_limit_exceeded");
        self
    }

    pub fn oversized(mut self) -> Self {
        if self.validation_passed != Some(false) {
            self.phase = Phase::Result;
            self.code = Some(Code::ResultLimitExceeded);
        }
        self.output_omitted = true;
        self.warnings_omitted = self.warning_count.is_some_and(|n| n > 0);
        self
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    dispatch: DispatchStatus,
    cleanup: CleanupState,
    session_disposition: SessionDisposition,
    facts: Facts,
}

pub(super) fn encode(
    candidate: &Candidate,
    state: &str,
    spawn: bool,
    terminal: TerminalState,
    stopped: bool,
    reduced: bool,
) -> Result<Vec<u8>, StorageError> {
    let mut facts = candidate.facts;
    if stopped {
        facts.code = Some(match terminal {
            TerminalState::Cancelled => Code::Cancelled,
            TerminalState::TimedOut => Code::TimedOut,
            TerminalState::Interrupted => Code::Interrupted,
            _ => return Err(StorageError::InvalidState),
        });
        if !matches!(facts.phase, Phase::Recovery) {
            facts.phase = match state {
                "queued" => Phase::Queue,
                "preparing" if matches!(facts.phase, Phase::Preflight) => Phase::Preflight,
                "preparing" => Phase::Preparation,
                _ => Phase::Execution,
            };
        }
        facts.validation_passed = None;
        facts.output_omitted |= candidate.state == TerminalState::Succeeded
            || candidate.details.pointer("/outcome/output").is_some();
        facts.warnings_omitted |= reduced && facts.warning_count.is_some_and(|n| n > 0);
    } else if reduced {
        facts = facts.oversized();
    }
    // A launch intent survives until the backend proves non-dispatch, even across recovery.
    serde_json::to_vec(&Snapshot {
        dispatch: if spawn {
            DispatchStatus::StartedOrUnknown
        } else {
            DispatchStatus::ProvenUnstarted
        },
        cleanup: candidate.cleanup,
        session_disposition: candidate.disposition,
        facts,
    })
    .map_err(|_| StorageError::InvalidState)
}

impl Snapshot {
    fn public(self) -> Value {
        let f = self.facts;
        json!({
            "phase": f.phase, "dispatch":self.dispatch, "cleanup":self.cleanup,
            "session_disposition":self.session_disposition,
            "warning_observation":f.warning_observation, "warning_count":f.warning_count,
            "warnings_omitted":f.warnings_omitted, "output_omitted":f.output_omitted,
            "validation_passed":f.validation_passed,
            "error":f.code.map(|c|json!({"code":c,"category":c.category()})),
        })
    }
}

impl SqliteStore {
    pub(crate) fn service_evidence(
        &self,
        ns: &Namespace,
        id: &str,
        metadata_limit: usize,
    ) -> Result<Option<Value>, StorageError> {
        let tx = Transaction::new_unchecked(&self.connection, TransactionBehavior::Immediate)?;
        let Some(run) = self.service_run_summary(ns, id, metadata_limit)? else {
            return Ok(None);
        };
        let (availability, evidence) =
            if super::retention::expired(&tx, ns, id, ServiceClock::Wall)? {
                ("expired", None)
            } else if !super::service::is_terminal(&run.state) {
                ("pending", None)
            } else {
                let bytes: Option<Vec<u8>> = tx.query_row(
                    "SELECT evidence FROM results WHERE owner_id=?1 AND client_id=?2 AND run_id=?3",
                    params![ns.owner_id, ns.client_id, id],
                    |r| r.get(0),
                )?;
                let snapshot = bytes
                    .map(|b| {
                        serde_json::from_slice::<Snapshot>(&b)
                            .map_err(|_| StorageError::InvalidState)
                    })
                    .transpose()?;
                ("available", snapshot.map(Snapshot::public))
            };
        tx.commit()?;
        Ok(Some(
            json!({"run_id":id,"state":run.state,"availability":availability,"evidence":evidence}),
        ))
    }
}
