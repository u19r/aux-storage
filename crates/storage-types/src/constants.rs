pub const DYNAMODB_TABLE_NOT_FOUND_PREFIX: &str = "Requested resource not found: Table: ";
pub const DYNAMODB_TABLE_NOT_FOUND_SUFFIX: &str = " not found";
pub const DYNAMODB_CONDITIONAL_CHECK_FAILED_MESSAGE: &str = "The conditional request failed";
pub(crate) const DYNAMODB_CLIENT_REQUEST_TOKEN_MAX_CHARS: usize = 36;
pub const DYNAMODB_INTERNAL_SERVER_ERROR_MESSAGE: &str = "DynamoDB could not process your request.";
pub const DYNAMODB_IDEMPOTENT_PARAMETER_MISMATCH_MESSAGE: &str =
    "Specified idempotent token was used with different request parameters within the idempotency \
     window";
pub const DYNAMODB_MISSING_AUTH_TOKEN_MESSAGE: &str =
    "Request must contain a valid (registered) AWS Access Key ID.";
pub const DYNAMODB_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE: &str =
    "You exceeded your maximum allowed provisioned throughput for a table or for one or more \
     global secondary indexes. To view performance metrics for provisioned throughput vs. \
     consumed throughput, open the Amazon CloudWatch console.";
pub const DYNAMODB_REQUEST_LIMIT_EXCEEDED_MESSAGE: &str = "Throughput exceeds the current throughput limit for your account. To request a limit increase, contact AWS Support at https://aws.amazon.com/support.";
pub const DYNAMODB_TABLE_INDEX_BUSY_MESSAGE: &str = "Attempt to change a resource which is still \
                                                     in use: Cannot delete table while indexes \
                                                     are being created, updated, or deleted.";
pub const DYNAMODB_RESOURCE_IN_USE_MESSAGE: &str =
    "The resource which you are attempting to change is in use.";
pub const DYNAMODB_RESOURCE_NOT_FOUND_MESSAGE: &str = "Requested resource not found";
pub const ONE_ONLINE_INDEX_MESSAGE: &str = "Subscriber limit exceeded: Only 1 online index can be \
                                            created or deleted simultaneously per table";
pub const DYNAMODB_THROTTLING_MESSAGE: &str = "Rate of requests exceeds the allowed throughput.";
pub const DYNAMODB_TRANSACTION_CANCELED_MESSAGE: &str =
    "Transaction cancelled, please refer cancellation reasons for specific reasons.";
pub const DYNAMODB_TRANSACTION_CONFLICT_MESSAGE: &str =
    "Operation was rejected because there is an ongoing transaction for the item.";
/// FoundationDB read-version caching is opt-in. A lagged version must be
/// validated against the target cluster before enabling it.
pub const FOUNDATIONDB_DEFAULT_CACHE_READ_VERSION_MS: u16 = 0;
/// FoundationDB client `reply_byte_limit` knob: the most bytes one range
/// reply carries. The native default of 80,000 bytes splits a 1 MiB Query
/// page into 18 native completions; 1 MiB returns it in 6.
pub const FOUNDATIONDB_DEFAULT_REPLY_BYTE_LIMIT: u32 = 1_048_576;
pub const FOUNDATIONDB_MIN_REPLY_BYTE_LIMIT: u32 = 80_000;
pub const FOUNDATIONDB_MAX_REPLY_BYTE_LIMIT: u32 = 4 * 1_048_576;
pub const DYNAMODB_STREAM_RECORDS_LIMIT_MIN: u32 = 1;
pub const DYNAMODB_STREAM_RECORDS_LIMIT_MAX: u32 = 1000;
pub const DYNAMODB_STREAM_RECORDS_LIMIT_MESSAGE: &str = "Limit must be between 1 and 1000";
pub const SYSTEM_STREAM_RECORDS_LIMIT_MAX: u32 = 8_192;
pub const SYSTEM_STREAM_SOURCE_TABLE_NAME_MAX_BYTES: usize = 255;
pub const STREAM_RECORDS_MAX_ENCODED_BYTES: u32 = 8 * 1024 * 1024;
pub const STORAGE_SERDE_RAW_JSON_LIMIT_BYTES: usize = 4 * 1024;
pub const STORAGE_SERDE_MIN_COMPRESSION_SAVINGS_BYTES: usize = 64;
pub const STORAGE_SERDE_MIN_COMPRESSION_SAVINGS_DIVISOR: usize = 8;

pub const SENTINEL_KEY: &str = "__dynamodb_binary";

pub const MAX_INDEXERS_CAPACITY: u8 = 32;
/// Total UTF-8 bytes of all names in one item declaration, including absent
/// names. JSON framing and escaping are excluded from this public limit.
pub const MAX_INDEXER_DECLARATION_BYTES: usize = 1_024;

pub const ENTITY_TYPE_ATTR: &str = "et";
/// A reader may name the entity type `entity_type`; it reads the stored `et`.
/// Nothing stores `entity_type`.
pub const ENTITY_TYPE_NAME_ALIAS: &str = "entity_type";
/// Every single-table entity write stores this numeric format version, and
/// entity decode rejects any other value. Bump it only for a breaking change
/// to a persisted entity format.
pub const ENTITY_FORMAT_VERSION_ATTR: &str = "_fv";
pub const ENTITY_FORMAT_VERSION: u32 = 1;
/// DynamoDB `N` text of [`ENTITY_FORMAT_VERSION`].
pub const ENTITY_FORMAT_VERSION_NUMBER: &str = "1";
/// Single-table mode stamps every stored item with the 8-byte binary identity
/// of the table it was written to, and checks the stamp on every read (see
/// `table_stamp`).
pub const TABLE_STAMP_ATTR: &str = "_tn";
pub const CREATED_AT_ATTR: &str = "created_at";
pub const UPDATED_AT_ATTR: &str = "updated_at";
pub const EXPIRES_AT_ATTR: &str = "expires_at";
pub const CREATED_AT_ALIAS_ATTR: &str = "c_at";
pub const UPDATED_AT_ALIAS_ATTR: &str = "u_at";
pub const EXPIRES_AT_ALIAS_ATTR: &str = "e_at";

pub const MAX_ITEM_SIZE_BYTES: usize = 400 * 1024;
pub const MAX_PARTITION_KEY_BYTES: usize = 2_048;
pub const MAX_SORT_KEY_BYTES: usize = 1_024;
pub const MAX_ATTRIBUTE_NAME_BYTES: usize = 65_535;
pub const MAX_ATTRIBUTE_NESTING_DEPTH: usize = 32;
pub const MAX_PROJECTED_ATTRIBUTES: usize = 100;
// INCLUDE fields plus two table keys and two index keys.
pub(crate) const MAX_FROZEN_PROJECTION_FIELDS: usize = MAX_PROJECTED_ATTRIBUTES + 4;
// Fields enum framing, commas, and six digits per logical source field ordinal.

pub const MIN_INDEX_NAME_BYTES: usize = 3;
pub const MAX_INDEX_NAME_BYTES: usize = 255;
pub const MAX_EXPRESSION_BYTES: usize = 4 * 1024;
pub const MAX_TRANSACTION_MEMBERS: usize = 100;
pub const MAX_TRANSACTION_REQUEST_BYTES: usize = 4 * 1024 * 1024;
/// Aggregate resolved Put/Update and observed Delete/Check items, distinct from
/// request bytes.
pub const MAX_TRANSACTION_ITEM_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_LIST_TABLES_LIMIT: u32 = 100;

pub const DEFAULT_PK_NAME: &str = "pk";
pub const DEFAULT_SK_NAME: &str = "sk";

pub const HIDDEN_TTL_INDEX_PREFIX: &str = "__ttl#";
pub const TTL_PARTITION_ATTRIBUTE: &str = "__ttl_pk";

pub const READ_SEQUENCE_DEFAULT_MAX_SEQUENCE_STEPS: u32 = 8;
pub const READ_SEQUENCE_HARD_MAX_SEQUENCE_STEPS: u32 = 16;
pub const READ_SEQUENCE_DEFAULT_MAX_ROOT_ITEMS: u32 = 100;
pub const READ_SEQUENCE_HARD_MAX_ROOT_ITEMS: u32 = 100;
pub const READ_SEQUENCE_DEFAULT_MAX_FANOUT_PER_STEP: u32 = 100;
pub const READ_SEQUENCE_HARD_MAX_FANOUT_PER_STEP: u32 = 1024;
pub const READ_SEQUENCE_DEFAULT_MAX_INTERMEDIATE_ITEMS: u32 = 256;
pub const READ_SEQUENCE_HARD_MAX_INTERMEDIATE_ITEMS: u32 = 1024;
pub const READ_SEQUENCE_DEFAULT_MAX_TOTAL_READ_ITEMS: u32 = 512;
pub const READ_SEQUENCE_HARD_MAX_TOTAL_READ_ITEMS: u32 = 2048;
pub const READ_SEQUENCE_DEFAULT_MAX_CHILD_QUERY_ITEMS_PER_PARENT: u32 = 25;
pub const READ_SEQUENCE_HARD_MAX_CHILD_QUERY_ITEMS_PER_PARENT: u32 = 100;
pub const READ_SEQUENCE_DEFAULT_MAX_RESPONSE_BYTES: u32 = 4 * 1024 * 1024;
pub const READ_SEQUENCE_HARD_MAX_RESPONSE_BYTES: u32 = 16 * 1024 * 1024;
pub const READ_SEQUENCE_DEFAULT_MAX_SELECTOR_BINDINGS_PER_STEP: u32 = 16;
pub const READ_SEQUENCE_HARD_MAX_SELECTOR_BINDINGS_PER_STEP: u32 = 64;
pub const READ_SEQUENCE_DEFAULT_MAX_SELECTOR_PATH_DEPTH: u32 = 8;
pub const READ_SEQUENCE_HARD_MAX_SELECTOR_PATH_DEPTH: u32 = 16;
pub const READ_SEQUENCE_TOKEN_VERSION: u8 = 1;
pub const READ_SEQUENCE_TOKEN_MAX_BYTES: usize = 64 * 1024;

pub(crate) const READ_SEQUENCE_INPUT_MARKER_PREFIX: &str = "\u{1f}aux-read-sequence-input:\u{1f}";
pub(crate) const READ_SEQUENCE_STRING_TEMPLATE_PREFIX: &str =
    "\u{1f}aux-read-sequence-string-template:\u{1f}";
pub(crate) const READ_SEQUENCE_INPUT_LITERAL_ESCAPE_PREFIX: &str =
    "\u{1f}aux-read-sequence-literal:\u{1f}";

pub const MAX_STREAM_RETENTION_HOURS: u16 = 24 * 365 * 7;

pub(crate) const STREAM_ITEM_ID_LEN: usize = 12;

pub const STORAGE_SERDE_ENCODED_PREFIX_LEN: usize = 8;
pub(crate) const RAW_JSON_PREFIX: [u8; STORAGE_SERDE_ENCODED_PREFIX_LEN] =
    [0xA5, b'A', b'U', b'X', b'S', b'J', 1, 0];
pub(crate) const LZ4_JSON_PREFIX: [u8; STORAGE_SERDE_ENCODED_PREFIX_LEN] =
    [0xA5, b'A', b'U', b'X', b'S', b'J', 1, 1];

pub(crate) const MAX_EXPRESSION_SUBSTITUTION_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const DYNAMODB_RESERVED_WORDS: &str =
    "\
ABORT ABSOLUTE ACTION ADD AFTER AGENT AGGREGATE ALL ALLOCATE ALTER ANALYZE AND ANY ARCHIVE ARE \
     ARRAY AS ASC ASCII ASENSITIVE ASSERTION ASYMMETRIC AT ATOMIC ATTACH ATTRIBUTE AUTH \
     AUTHORIZATION AUTHORIZE AUTO AVG BACK BACKUP BASE BATCH BEFORE BEGIN BETWEEN BIGINT BINARY \
     BIT BLOB BLOCK BOOLEAN BOTH BREADTH BUCKET BULK BY BYTE CALL CALLED CALLING CAPACITY CASCADE \
     CASCADED CASE CAST CATALOG CHAR CHARACTER CHECK CLASS CLOB CLOSE CLUSTER CLUSTERED \
     CLUSTERING CLUSTERS COALESCE COLLATE COLLATION COLLECTION COLUMN COLUMNS COMBINE COMMENT \
     COMMIT COMPACT COMPILE COMPRESS CONDITION CONFLICT CONNECT CONNECTION CONSISTENCY CONSISTENT \
     CONSTRAINT CONSTRAINTS CONSTRUCTOR CONSUMED CONTINUE CONVERT COPY CORRESPONDING COUNT \
     COUNTER CREATE CROSS CUBE CURRENT CURSOR CYCLE DATA DATABASE DATE DATETIME DAY DEALLOCATE \
     DEC DECIMAL DECLARE DEFAULT DEFERRABLE DEFERRED DEFINE DEFINED DEFINITION DELETE DELIMITED \
     DEPTH DEREF DESC DESCRIBE DESCRIPTOR DETACH DETERMINISTIC DIAGNOSTICS DIRECTORIES DISABLE \
     DISCONNECT DISTINCT DISTRIBUTE DO DOMAIN DOUBLE DROP DUMP DURATION DYNAMIC EACH ELEMENT ELSE \
     ELSEIF EMPTY ENABLE END EQUAL EQUALS ERROR ESCAPE ESCAPED EVAL EVALUATE EXCEEDED EXCEPT \
     EXCEPTION EXCEPTIONS EXCLUSIVE EXEC EXECUTE EXISTS EXIT EXPLAIN EXPLODE EXPORT EXPRESSION \
     EXTENDED EXTERNAL EXTRACT FAIL FALSE FAMILY FETCH FIELDS FILE FILTER FILTERING FINAL FINISH \
     FIRST FIXED FLATTERN FLOAT FOR FORCE FOREIGN FORMAT FORWARD FOUND FREE FROM FULL FUNCTION \
     FUNCTIONS GENERAL GENERATE GET GLOB GLOBAL GO GOTO GRANT GREATER GROUP GROUPING HANDLER HASH \
     HAVE HAVING HEAP HIDDEN HOLD HOUR IDENTIFIED IDENTITY IF IGNORE IMMEDIATE IMPORT IN \
     INCLUDING INCLUSIVE INCREMENT INCREMENTAL INDEX INDEXED INDEXES INDICATOR INFINITE INITIALLY \
     INLINE INNER INNTER INOUT INPUT INSENSITIVE INSERT INSTEAD INT INTEGER INTERSECT INTERVAL \
     INTO INVALIDATE IS ISOLATION ITEM ITEMS ITERATE JOIN KEY KEYS LAG LANGUAGE LARGE LAST \
     LATERAL LEAD LEADING LEAVE LEFT LENGTH LESS LEVEL LIKE LIMIT LIMITED LINES LIST LOAD LOCAL \
     LOCALTIME LOCALTIMESTAMP LOCATION LOCATOR LOCK LOCKS LOG LOGED LONG LOOP LOWER MAP MATCH \
     MATERIALIZED MAX MAXLEN MEMBER MERGE METHOD METRICS MIN MINUS MINUTE MISSING MOD MODE \
     MODIFIES MODIFY MODULE MONTH MULTI MULTISET NAME NAMES NATIONAL NATURAL NCHAR NCLOB NEW NEXT \
     NO NONE NOT NULL NULLIF NUMBER NUMERIC OBJECT OF OFFLINE OFFSET OLD ON ONLINE ONLY OPAQUE \
     OPEN OPERATOR OPTION OR ORDER ORDINALITY OTHER OTHERS OUT OUTER OUTPUT OVER OVERLAPS \
     OVERRIDE OWNER PAD PARALLEL PARAMETER PARAMETERS PARTIAL PARTITION PARTITIONED PARTITIONS \
     PATH PERCENT PERCENTILE PERMISSION PERMISSIONS PIPE PIPELINED PLAN POOL POSITION PRECISION \
     PREPARE PRESERVE PRIMARY PRIOR PRIVATE PRIVILEGES PROCEDURE PROCESSED PROJECT PROJECTION \
     PROPERTY PROVISIONING PUBLIC PUT QUERY QUIT QUORUM RAISE RANDOM RANGE RANK RAW READ READS \
     REAL REBUILD RECORD RECURSIVE REDUCE REF REFERENCE REFERENCES REFERENCING REGEXP REGION \
     REINDEX RELATIVE RELEASE REMAINDER RENAME REPEAT REPLACE REQUEST RESET RESIGNAL RESOURCE \
     RESPONSE RESTORE RESTRICT RESULT RETURN RETURNING RETURNS REVERSE REVOKE RIGHT ROLE ROLES \
     ROLLBACK ROLLUP ROUTINE ROW ROWS RULE RULES SAMPLE SATISFIES SAVE SAVEPOINT SCAN SCHEMA \
     SCOPE SCROLL SEARCH SECOND SECTION SEGMENT SEGMENTS SELECT SELF SEMI SENSITIVE SEPARATE \
     SEQUENCE SERIALIZABLE SESSION SET SETS SHARD SHARE SHARED SHORT SHOW SIGNAL SIMILAR SIZE \
     SKEWED SMALLINT SNAPSHOT SOME SOURCE SPACE SPACES SPARSE SPECIFIC SPECIFICTYPE SPLIT SQL \
     SQLCODE SQLERROR SQLEXCEPTION SQLSTATE SQLWARNING START STATE STATIC STATUS STORAGE STORE \
     STORED STREAM STRING STRUCT STYLE SUB SUBMULTISET SUBPARTITION SUBSTRING SUBTYPE SUM SUPER \
     SYMMETRIC SYNONYM SYSTEM TABLE TABLESAMPLE TEMP TEMPORARY TERMINATED TEXT THAN THEN \
     THROUGHPUT TIME TIMESTAMP TIMEZONE TINYINT TO TOKEN TOTAL TOUCH TRAILING TRANSACTION \
     TRANSFORM TRANSLATE TRANSLATION TREAT TRIGGER TRIM TRUE TRUNCATE TTL TUPLE TYPE UNDER UNDO \
     UNION UNIQUE UNIT UNKNOWN UNLOGGED UNNEST UNPROCESSED UNSIGNED UNTIL UPDATE UPPER URL USAGE \
     USE USER USERS USING UUID VACUUM VALUE VALUED VALUES VARCHAR VARIABLE VARIANCE VARINT \
     VARYING VIEW VIEWS VIRTUAL VOID WAIT WHEN WHENEVER WHERE WHILE WINDOW WITH WITHIN WITHOUT \
     WORK WRAPPED WRITE YEAR ZONE ";

pub(crate) const LIST_TABLES_FIELDS: &[&str] = &["ExclusiveStartTableName", "Limit"];
pub(crate) const LIST_STREAMS_FIELDS: &[&str] = &["ExclusiveStartStreamArn", "Limit", "TableName"];
pub(crate) const DESCRIBE_STREAM_FIELDS: &[&str] =
    &["ExclusiveStartShardId", "Limit", "ShardFilter", "StreamArn"];
pub(crate) const DESCRIBE_SYSTEM_STREAM_FIELDS: &[&str] = &[];
pub(crate) const GET_SHARD_ITERATOR_FIELDS: &[&str] = &[
    "SequenceNumber",
    "ShardId",
    "ShardIteratorType",
    "StreamArn",
];
pub(crate) const GET_RECORDS_FIELDS: &[&str] = &["Limit", "ShardIterator"];
pub(crate) const GET_STREAM_RECORDS_FIELDS: &[&str] = &[
    "TableName",
    "TableHistoryId",
    "SystemStream",
    "LastEvaluatedKey",
    "SourceScope",
    "Checkpoint",
    "Limit",
];
pub(crate) const NUMERIC_HEX: &[u8; 16] = b"0123456789abcdef";
pub(crate) const DYNAMODB_NUMBER_KEY_MARKER: char = '~';
pub(crate) const DYNAMODB_NUMBER_KEY_EXPONENT_BIAS: i32 = 1_000;
pub(crate) const DYNAMODB_NUMBER_KEY_DIGITS: usize = 38;
// SmallVec's next supported inline array capacity holds all 38 significant
// digits.
pub(crate) const DYNAMODB_NUMBER_INLINE_DIGITS: usize = 64;
// A representation threshold, not a request limit: longer valid spellings
// normalize.
pub(crate) const DYNAMODB_WRITE_NUMBER_BYTES: usize = 130 + DYNAMODB_NUMBER_KEY_DIGITS + 3;
pub(crate) const DYNAMODB_NUMBER_KEY_PAYLOAD_BYTES: usize = 2 + DYNAMODB_NUMBER_KEY_DIGITS;
pub(crate) const DYNAMODB_NUMBER_KEY_BYTES: usize = 1 + DYNAMODB_NUMBER_KEY_PAYLOAD_BYTES;
pub(crate) const TABLE_NAMESPACE_HASH_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
pub(crate) const TABLE_NAMESPACE_HASH_PRIME: u64 = 0x00000100000001B3;

pub const SYSTEM_TABLE_NAMESPACE: &str = "system";
pub(crate) const TABLE_NAMESPACE_TYPE_NAME: &str = "Table Namespace";
pub(crate) const TABLE_NAMESPACE_PREFIX: &str = "ns_";
pub(crate) const CROCKFORD_114_BITS: usize = 114;
pub(crate) const CROCKFORD_114_LENGTH: usize = CROCKFORD_114_BITS.div_ceil(5);
pub(crate) const CROCKFORD_ALPHABET_BYTES: [u8; 32] = *b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
pub(crate) const CROCKFORD_ALPHABET: [char; 32] = [
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'J',
    'K', 'M', 'N', 'P', 'Q', 'R', 'S', 'T', 'V', 'W', 'X', 'Y', 'Z',
];
pub(crate) const KEY_VALIDATION_MAX_SEGMENT_BYTES: usize = 512;

pub const SYSTEM_STREAM_SCOPE_VERSION: u8 = 1;
pub const SYSTEM_STREAM_SCOPE_ID_MAX_BYTES: usize = 128;
pub const SYSTEM_STREAM_SHARD_ID_MAX_BYTES: usize = 128;
pub const SYSTEM_STREAM_LINEAGE_ID_MAX_BYTES: usize = 128;
pub const SYSTEM_STREAM_OFFSET_MAX_BYTES: usize = 256;
pub const SYSTEM_STREAM_CHECKPOINT_MAX_ENTRIES: usize = 128;
pub const SYSTEM_STREAM_CHECKPOINT_MAX_STATE_BYTES: usize = 64 * 1024;
/// Token prefix plus the base64 of the maximum frontier state and its cutoff.
pub const SYSTEM_STREAM_CHECKPOINT_MAX_ENCODED_BYTES: usize =
    3 + (SYSTEM_STREAM_CHECKPOINT_MAX_STATE_BYTES + size_of::<i64>()).div_ceil(3) * 4;
pub const SYSTEM_STREAM_EFFECT_DIGEST_HEX_BYTES: usize = 64;
pub(crate) const CHECKPOINT_TOKEN_PREFIX: &str = "v1.";

#[must_use]
pub fn dynamodb_table_not_found_message(table_name: &str) -> String {
    format!("{DYNAMODB_TABLE_NOT_FOUND_PREFIX}{table_name}{DYNAMODB_TABLE_NOT_FOUND_SUFFIX}")
}

#[must_use]
pub fn parse_dynamodb_table_not_found_message(message: &str) -> Option<String> {
    let trimmed = message.trim();
    let remainder = trimmed.strip_prefix(DYNAMODB_TABLE_NOT_FOUND_PREFIX)?;
    let name = remainder.strip_suffix(DYNAMODB_TABLE_NOT_FOUND_SUFFIX)?;
    let name = name.trim();
    let name = name
        .strip_prefix('`')
        .and_then(|value| value.strip_suffix('`'))
        .unwrap_or(name);
    if name.is_empty() {
        None
    } else {
        Some(name.to_string())
    }
}

// Bound the quadratic duplicate scan; larger sets use a reserved hash table.
pub(crate) const SMALL_SET_DUPLICATE_SCAN_LIMIT: usize = 16;

pub(crate) const DYNAMODB_NUMBER_ZERO_PADDING: &str =
    "0000000000000000000000000000000000000000000000000000000000000000";

/// Existing durable maintenance target incarnation envelope.
pub const MAX_TARGET_INCARNATION_BYTES: usize = 256;

pub(crate) const MATERIALIZED_ITEM_FORMAT: u8 = 1;
pub(crate) const MATERIALIZED_ITEM_HEADER_BYTES: usize = 21;

pub(crate) const SQS_NUMBER_MIN_EXPONENT: i32 = -128;
pub(crate) const SQS_NUMBER_MAX_EXPONENT: i32 = 126;
