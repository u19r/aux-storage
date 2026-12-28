pub(crate) const TRANSPORT_MAGIC: [u8; 4] = *b"AUXR";
pub(crate) const TRANSPORT_VERSION: u16 = 1;
pub(crate) const TRANSPORT_HEADER_BYTES: usize = 16;
pub(crate) const TRANSPORT_ZLIB: u8 = 1;
pub(crate) const FRAME_REQUEST: u8 = 1;
pub(crate) const FRAME_RESPONSE: u8 = 2;
/// Frame room above `page_byte_limit`. A page always carries its first entry,
/// whatever the page budget, and a scan page is bounded by the DynamoDB scan
/// budget (1 MB of item size), not by `page_byte_limit`. This covers the JSON
/// of either (base64 binaries, escaped strings) plus the envelope, so no legal
/// page fails to encode and stalls its pair.
pub(crate) const FRAME_HEADROOM_BYTES: usize = 8 * 1024 * 1024;
/// Longest `request_timeout_ms`: deadlines are `Instant + timeout`, which
/// must not overflow.
pub(crate) const MAX_REQUEST_TIMEOUT_MS: u64 = 60 * 60 * 1000;
