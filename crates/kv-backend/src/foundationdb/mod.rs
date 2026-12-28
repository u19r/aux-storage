//! Native FoundationDB ordered-key driver. Key layout and domain decisions live
//! above it.

mod attempt;
mod catalog_pipeline;
#[cfg(test)]
mod deadline_tests;
mod driver;
mod error;
#[cfg(test)]
mod error_tests;
#[cfg(all(test, feature = "fault-injection"))]
mod format_unknown_tests;
mod inspection_namespace;
pub use inspection_namespace::{InspectionObservation, InspectionProof, InspectionRecord};
mod input_limits;
mod input_preparation;
mod mapped;
mod mutation_preparation;
mod network;
mod read_wave;
mod shutdown_observation;
pub(crate) mod value_tuple;
#[cfg(test)]
mod value_tuple_tests;
mod wake_feed;

pub use attempt::FoundationDbAttempt;
pub use driver::{FoundationDbBackend, FoundationDbOptions};
pub use network::shutdown_foundationdb_network;

#[cfg(test)]
mod shutdown_observation_tests;

#[cfg(test)]
mod restored_order_tests;

#[cfg(test)]
mod native_cache_tests;

#[cfg(all(test, feature = "fault-injection"))]
mod inspection_namespace_tests;

#[cfg(all(test, feature = "test-support"))]
mod wake_feed_tests;
