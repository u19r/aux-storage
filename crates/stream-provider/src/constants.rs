use storage_types::{
    AttemptMode, AttemptPlan, DeadlineClass, NativeWork, PaginationLimit, WriteRetryPolicy,
};

pub const DEFAULT_LIMIT: u32 = 100;
pub const MAX_LIMIT: u32 = 1000;
pub const STREAM_LIMITS: PaginationLimit = PaginationLimit::new(DEFAULT_LIMIT, MAX_LIMIT);
pub const USER_STREAM_CLEANUP_LIMIT: u32 = 128;
pub const MAX_STREAM_ITEM_DATA_BYTES: usize = 1_048_576;
/// Current single-writer lineage for ordinary Dynamo stream effects.
pub const DYNAMO_SYSTEM_SHARD_ID: &str = "default-shard";
pub const DYNAMO_SYSTEM_LINEAGE_ID: &str = "default-lineage";
pub const SYSTEM_STREAM_HISTORY_READ_BATCH: usize = 256;
pub(crate) const STREAM_WRITE_RETRY: WriteRetryPolicy =
    WriteRetryPolicy::new(5, std::time::Duration::from_millis(2));
/// Stream catalog change (CreateStream, DeleteStream, system-stream split).
pub(crate) const STREAM_CATALOG_WRITE: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::SchemaChange)
        .retrying(STREAM_WRITE_RETRY);
/// A cursor change or a user-stream append.
pub(crate) const STREAM_WRITE: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).retrying(STREAM_WRITE_RETRY);
/// A page read from a cursor that advances the cursor in the same attempt.
pub(crate) const CURSOR_PAGE_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::RangeRead).retrying(STREAM_WRITE_RETRY);
/// One page of the system stream.
pub(crate) const SYSTEM_PAGE_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead)
        .retrying(STREAM_WRITE_RETRY)
        .work(NativeWork::RangeRead);
/// One catalog or cursor row. One try: used with `with_attempt`, never `run`.
pub(crate) const STREAM_POINT_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::PointRead);
/// A page of stream rows or the system history snapshot. One try: used with
/// `with_attempt`, never `run`.
pub(crate) const STREAM_RANGE_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).work(NativeWork::RangeRead);
/// Logical user-stream namespace shared by catalog creation and read
/// validation.
pub(crate) const USER_STREAM_PREFIX: &[u8] = b"\x7fu/";

/// Maximum number of logical SystemStream records one native trim may reclaim.
pub const MAX_SYSTEM_STREAM_TRIM_PAGE_LIMIT: usize = 1_000;

/// Maximum number of logical rows one native trim may inspect per page.
pub const MAX_SYSTEM_STREAM_TRIM_SCAN_ROWS: usize = 4_096;

/// Maximum size of an opaque SystemStream trim continuation.
pub const MAX_SYSTEM_STREAM_TRIM_CONTINUATION_BYTES: usize = 4 * 1024;

/// Versioned binary envelope: magic, data type, timestamp and payload length.
pub(crate) const STREAM_ROW_PREFIX: &[u8; 4] = b"ASR2";
pub(crate) const STREAM_ROW_HEADER_BYTES: usize = 17;

/// Fixed public system-history window, independent of table policies and reader
/// holds.
pub const SYSTEM_HISTORY_WINDOW_MILLIS: i64 = 24 * 60 * 60 * 1000;

/// Maximum user stream name length in bytes.
pub(crate) const MAX_STREAM_NAME_LEN: usize = 255;
/// Maximum cursor name length in bytes.
pub(crate) const MAX_CURSOR_NAME_LEN: usize = 64;
/// Stream and cursor names allow these separators between alphanumeric
/// boundary characters.
pub(crate) const STREAM_NAME_ALLOWED_MIDDLE_CHARS: &[char] = &['_', '-', '.'];
pub(crate) const CURSOR_NAME_ALLOWED_MIDDLE_CHARS: &[char] = &['_', '-'];
/// TTL accepts one second through one non-leap year.
pub(crate) const MAX_STREAM_TTL_SECONDS: u32 = 31_536_000;
