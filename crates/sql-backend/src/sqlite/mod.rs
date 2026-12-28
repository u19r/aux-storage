//! SQLite native driver; item and table algorithms live above this module.

mod attempt;
mod driver;
mod durability;
mod error;
mod record_limits;
#[cfg(feature = "test-support")]
mod snapshot;
mod statements;
mod transaction;
mod value;

#[cfg(test)]
mod durability_tests;
#[cfg(test)]
mod error_tests;
#[cfg(test)]
mod transaction_tests;

pub use attempt::SqliteAttempt;
pub use driver::SqliteBackend;
#[cfg(feature = "test-support")]
pub use snapshot::{SqliteSnapshot, SqliteSnapshotSource};
#[cfg(test)]
mod driver_tests;
