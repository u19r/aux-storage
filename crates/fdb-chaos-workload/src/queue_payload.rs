//! Synthetic messages exercise embedded, separate and chunked queue bodies.

pub(crate) fn message_body(label: &str, sequence: u64) -> String {
    let mut body = format!("{label}-{sequence}");
    let length = match sequence % 3 {
        0 => return body,
        1 => 1_024,
        _ => 130 * 1_024,
    };
    body.push_str(&storage_types::storage_serde::incompressible_body(
        length - body.len(),
        sequence,
    ));
    body
}
