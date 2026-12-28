/// Optimistic-concurrency version attribute stored on guarded entities.
pub(crate) const OCC_VERSION_ATTR: &str = "_v";
pub(crate) const OCC_VERSION_NAME: &str = "#v";
pub(crate) const OCC_CREATE_CONDITION: &str = "attribute_not_exists(#v)";
pub(crate) const OCC_UPDATE_CONDITION: &str = "attribute_not_exists(#v) OR #v = :v";

/// Generic single-table conditions shared by capped entity helpers.
pub(crate) const ENTITY_ABSENT_CONDITION: &str =
    "attribute_not_exists(pk) AND attribute_not_exists(sk)";
pub(crate) const ENTITY_EXISTS_CONDITION: &str = "attribute_exists(pk)";

/// Synthetic route id used for writes to the manager's primary connection.
pub(crate) const ROUTED_DEFAULT_CONNECTION_ID: &str = "default";

/// Capped entity counter key shape, placeholders, and expressions.
pub(crate) const CAPPED_ENTITY_COUNTER_PK: &str = "COUNT";
pub(crate) const CAPPED_ENTITY_COUNTER_VALUE_ATTR: &str = "value";
pub(crate) const CAPPED_ENTITY_COUNTER_VALUE_NAME: &str = "#value";
pub(crate) const CAPPED_ENTITY_COUNTER_ENTITY_TYPE_NAME: &str = "#et";
pub(crate) const CAPPED_ENTITY_COUNTER_DELTA_VALUE: &str = ":delta";
pub(crate) const CAPPED_ENTITY_COUNTER_MAX_VALUE: &str = ":max";
pub(crate) const CAPPED_ENTITY_COUNTER_ZERO_VALUE: &str = ":zero";
pub(crate) const CAPPED_ENTITY_COUNTER_ENTITY_TYPE_VALUE: &str = ":entity_type";
pub(crate) const CAPPED_ENTITY_COUNTER_CREATE_CONDITION: &str =
    "attribute_not_exists(#value) OR #value < :max";
pub(crate) const CAPPED_ENTITY_COUNTER_DELETE_CONDITION: &str =
    "attribute_exists(#value) AND #value > :zero";
pub(crate) const CAPPED_ENTITY_COUNTER_UPDATE_EXPRESSION: &str =
    "ADD #value :delta SET #et = :entity_type";

pub(crate) const STORAGE_OPERATIONS: &[&str] = &[
    "advance_user_stream_cursor",
    "append_user_stream_item",
    "batch_get_item",
    "create_table",
    "create_user_stream",
    "create_user_stream_cursor",
    "delete_item",
    "delete_table",
    "delete_user_stream",
    "delete_user_stream_cursor",
    "find_index_partitions",
    "get_item",
    "get_stream_records",
    "get_table_info",
    "get_user_stream",
    "get_user_stream_cursor",
    "guarded_delete_item",
    "guarded_put_item",
    "guarded_update_item",
    "list_tables",
    "prepare_ttl_sweep_command",
    "put_item",
    "query_index",
    "query_table",
    "read_sequence",
    "read_user_stream",
    "read_user_stream_cursor",
    "run_system_stream_trim_page",
    "run_ttl_sweep",
    "run_ttl_sweep_command",
    "scan_table",
    "table_exists",
    "transact_get_items",
    "update_item",
    "update_table",
];

/// Dynamo-compatible key count per strongly decoded batch request.
pub(super) const DECODE_BATCH_GET_KEYS: usize = 100;
