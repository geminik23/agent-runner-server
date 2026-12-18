//! SQLite persistence for execution snapshots and completion intents.

pub(crate) mod capacity;
mod completion;
pub(crate) mod dispatch;
pub(crate) mod evidence;
pub(crate) mod hooks;
pub(crate) mod inbox;
pub(crate) mod inputs;
mod observations;
#[cfg(target_os = "linux")]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Registration stays internal until the execution and transport paths are connected"
    )
)]
pub(crate) mod prepared;
mod quarantine;
mod queries;
mod retention;
mod runs;
pub(crate) mod service;
pub(crate) mod skills;
mod sqlite;
mod types;
pub(crate) mod workspaces;

#[cfg(test)]
mod delivery_tests;
#[cfg(test)]
mod service_tests;

pub use quarantine::{QuarantineKind, QuarantinedRun};
pub use sqlite::SqliteStore;
pub use types::*;
