//! Database, table stream, replication and maintenance provider contracts.

#![cfg(any(
    feature = "sqlite",
    feature = "turso",
    feature = "rocksdb",
    feature = "postgres",
    feature = "foundationdb"
))]

use storage_rewrite_conformance::{native_census_test_support, test_support};

mod aws_behavioral_boundary_tests;
mod aws_behavioral_capacity_control_tests;
mod aws_behavioral_condition_state_tests;
mod aws_behavioral_deployment_tests;
mod aws_behavioral_expression_tests;
mod aws_behavioral_gsi_build_tests;
mod aws_behavioral_gsi_cursor_tests;
mod aws_behavioral_gsi_online_lifecycle_tests;
mod aws_behavioral_gsi_remaining_tests;
mod aws_behavioral_gsi_schema_limits_tests;
mod aws_behavioral_index_estate_tests;
mod aws_behavioral_item_a_tests;
mod aws_behavioral_item_b_tests;
mod aws_behavioral_item_state_tests;
mod aws_behavioral_read_tests;
mod aws_behavioral_representation_tests;
mod aws_behavioral_sparse_status_tests;
mod aws_behavioral_table_inventory_tests;
mod aws_behavioral_table_tests;
mod aws_behavioral_transact_tests;
mod batch_get_item_conformance_tests;
mod batch_native_capacity_tests;
mod batch_transaction_contract_tests;
mod batch_write_item_conformance_tests;
mod batch_write_item_tests;
mod cached_write_tests;
mod cdc_deleted_table_trim_tests;
mod cdc_stream_isolation_tests;
mod cdc_stream_tests;
mod cdc_system_checkpoint_tests;
mod cdc_system_page_tests;
mod cdc_system_snapshot_tests;
mod cdc_system_split_tests;
mod cdc_system_trim_tests;
mod cdc_unread_trim_tests;
mod cdc_write_noop_tests;
mod closed_stream_tests;
mod commit_mark_tests;
mod consumed_capacity_zero_tests;
mod create_table_conformance_tests;
mod create_table_tests;
mod cursor_contract_tests;
mod delete_item_conformance_tests;
mod delete_item_tests;
mod delete_table_tests;
mod describe_table_conformance_tests;
mod durable_contract_tests;
mod dynamo_item_contract_tests;
mod dynamo_operation_tests;
mod dynamo_wave_census_tests;
mod dynamodb_stream_history_tests;
mod dynamodb_stream_metadata_tests;
mod dynamodb_stream_reenable_tests;
mod dynamodb_streams_validation_tests;
mod expiration_authority_tests;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "turso"))]
mod fault_injection_tests;
#[cfg(feature = "foundationdb")]
mod fdb_catalog_conflict_tests;
mod get_item_conformance_tests;
mod get_item_lifecycle_tests;
mod get_item_tests;
mod growth_tests;
mod gsi_contract_tests;
mod gsi_large_key_tests;
mod gsi_lifecycle_tests;
mod gsi_partial_index_tests;
mod gsi_tuple_contract_tests;
mod gsi_workflow_tests;
mod image_publication_tests;
mod image_retention_tests;
mod item_write_concurrency_tests;
mod item_write_key_tests;
#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
mod kv_fault_tests;
#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
mod kv_value_layout_tests;
mod list_tables_tests;
mod mapped_range_tests;
mod materialized_value_tests;
mod native_diagnostic_tests;
mod operation_trace_tests;
mod pipelined_authority_tests;
#[cfg(feature = "postgres")]
mod postgres_catalog_lock_tests;
#[cfg(feature = "postgres")]
mod postgres_gsi_build_tests;
#[cfg(feature = "postgres")]
mod postgres_history_publication_tests;
#[cfg(feature = "postgres")]
mod postgres_stream_metrics_tests;
#[cfg(feature = "postgres")]
mod postgres_stream_order_tests;
#[cfg(feature = "postgres")]
mod public_get_schema_tests;
mod put_item_concurrency_tests;
mod put_item_conformance_tests;
mod put_item_indexer_tests;
mod put_item_roundtrip_tests;
mod put_item_tests;
mod query_budget_tests;
mod query_conformance_tests;
mod query_contract_tests;
mod query_tests;
mod read_retry_tests;
mod read_sequence_consistency_tests;
mod read_sequence_dependency_tests;
mod read_sequence_mapping_tests;
mod read_sequence_observability_tests;
mod read_sequence_token_tests;
#[cfg(any(feature = "foundationdb", feature = "turso"))]
mod receipt_races_tests;
#[cfg(feature = "sqlite")]
mod regional_off_tests;
mod regional_pairing_tests;
mod regional_receive_tests;
mod regional_send_tests;
mod regional_unpair_tests;
mod regional_write_tests;
mod request_validation_tests;
mod retention_contract_tests;
mod retention_discovery_tests;
mod retention_transaction_tests;
#[cfg(feature = "rocksdb")]
mod rocksdb_attempt_tests;
mod scan_budget_tests;
mod scan_conformance_tests;
mod scan_tests;
#[cfg(feature = "sqlite")]
mod scheduled_job_process_tests;
mod scheduled_job_store_tests;
#[cfg(feature = "postgres")]
mod sql_item_write_concurrency_tests;
mod table_history_policy_tests;
mod table_history_retention_fault_tests;
mod table_history_retention_tests;
mod table_lifecycle_tests;
mod table_recreation_tests;
mod table_stream_eligibility_tests;
mod table_stream_fault_tests;
#[cfg(feature = "foundationdb")]
mod table_stream_process_tests;
#[cfg(any(feature = "postgres", feature = "foundationdb"))]
mod test_support_tests;
mod transact_get_items_conformance_tests;
mod transact_get_items_tests;
mod transact_get_observability_tests;
mod transact_get_validation_tests;
mod transact_write_indexer_tests;
mod transact_write_items_conformance_tests;
mod transact_write_items_tests;
#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
mod ttl_census_tests;
mod ttl_tests;
mod update_item_conformance_tests;
mod update_item_indexer_tests;
mod update_item_indexer_validation_tests;
mod update_item_tests;
mod update_table_conformance_tests;
mod update_table_tests;
