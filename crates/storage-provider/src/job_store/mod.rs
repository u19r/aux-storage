//! Backend-independent checked-commit decision and provider boundary.

mod atomic_commit;
mod attempt;
mod error;
mod executor;
mod limits;
mod native_store;
mod range;
#[cfg(test)]
mod range_tests;
mod retry;
mod settlement;

pub use atomic_commit::AtomicCommit;
pub use attempt::{ContractErrorSlot, run_native_job_attempt};
pub use error::JobCommitError;
pub use executor::execute_commit;
pub use limits::scheduled_job_capabilities;
pub use range::{decode_job_range_entry, finish_range_page, job_range_byte_budget};
pub use retry::{commit_native_job, settle_native_commit};
pub use settlement::run_native_job_read;
