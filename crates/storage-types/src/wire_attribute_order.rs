/// Single-table wire lookup priority, shared by derive expansion and stored
/// codecs. Indexers retain declaration order; ordinary attributes use their
/// wire names as a deterministic tie-breaker at serialization boundaries.
#[doc(hidden)]
#[must_use]
pub fn wire_attribute_priority(name: &str, indexer: Option<usize>) -> (u8, usize) {
    match name {
        "pk" => (0, 0),
        "sk" => (0, 1),
        "g1p" | "gsi_pk" => (1, 0),
        "g1s" | "gsi_sk" => (1, 1),
        "g2p" => (1, 2),
        "g2s" => (1, 3),
        "g3p" => (1, 4),
        "g3s" => (1, 5),
        "g4p" => (1, 6),
        "g4s" => (1, 7),
        "g5p" => (1, 8),
        "g5s" => (1, 9),
        "ttl" | "e_at" | "expires_at" => (2, 0),
        _ => indexer.map_or((4, 0), |ordinal| (3, ordinal)),
    }
}
