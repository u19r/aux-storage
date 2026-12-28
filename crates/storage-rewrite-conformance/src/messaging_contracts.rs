//! Queue, topic and user stream provider contracts.

#![cfg(any(
    feature = "sqlite",
    feature = "turso",
    feature = "rocksdb",
    feature = "postgres",
    feature = "foundationdb"
))]

use storage_rewrite_conformance::{
    native_census_test_support, test_support, transaction_test_support,
};

mod aws_behavioral_pubsub_tests;
mod aws_behavioral_queue_api_tests;
mod aws_behavioral_queue_flow_tests;
mod aws_behavioral_queue_misc_tests;
#[cfg(feature = "postgres")]
mod postgres_user_stream_tests;
mod pubsub_claim_contract_tests;
mod pubsub_contract_tests;
mod pubsub_cost_tests;
mod pubsub_delivery_contract_tests;
#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
mod pubsub_delivery_safety_tests;
mod pubsub_local_batch_tests;
mod pubsub_runner_contract_tests;
mod pubsub_schedule_contract_tests;
mod pubsub_stale_subscription_tests;
mod queue_api_compat_tests;
mod queue_claim_tests;
mod queue_clock_tests;
mod queue_contract_tests;
mod queue_cost_census_tests;
mod queue_fair_tests;
mod queue_probe_tests;
mod queue_redrive_tests;
mod queue_retention_tests;
mod queue_state_split_tests;
mod queue_wake_tests;
mod queue_wire_test_support;
mod stream_clock_tests;
mod transport_contract_tests;
mod user_stream_address_census_tests;
mod user_stream_paging_tests;
