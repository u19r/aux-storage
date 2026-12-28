use axum::{
    body::{Body, to_bytes},
    extract::Request,
    http::{
        HeaderValue, StatusCode, Version,
        header::{CONNECTION, CONTENT_LENGTH, CONTENT_TYPE},
    },
    middleware::Next,
    response::Response,
};

/// DynamoDB checksums the serialized response body, including error responses.
/// The route emits buffered JSON; keep those bytes rather than serializing
/// again.
pub(crate) async fn add_protocol_headers(
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let version = request.version();
    let (mut parts, body) = next.run(request).await.into_parts();
    if parts.status == StatusCode::PAYLOAD_TOO_LARGE {
        parts.headers.remove(CONTENT_TYPE);
        parts
            .headers
            .insert(CONTENT_LENGTH, HeaderValue::from_static("0"));
        if matches!(version, Version::HTTP_10 | Version::HTTP_11) {
            parts
                .extensions
                .insert(hyper::ext::ReasonPhrase::from_static(
                    b"Request Entity Too Large",
                ));
            parts
                .headers
                .insert(CONNECTION, HeaderValue::from_static("close"));
        }
        return Ok(Response::from_parts(parts, Body::empty()));
    }
    let bytes = to_bytes(body, usize::MAX)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    parts
        .headers
        .insert(CONTENT_LENGTH, HeaderValue::from(bytes.len()));
    if parts
        .headers
        .get(CONTENT_TYPE)
        .is_some_and(|value| value == "application/json")
    {
        parts.headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-amz-json-1.0"),
        );
    }
    let request_id = hex::encode_upper(rand::random::<[u8; 26]>());
    parts.headers.insert(
        "x-amzn-requestid",
        HeaderValue::try_from(request_id).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
    );
    parts
        .headers
        .insert("x-amz-crc32", HeaderValue::from(crc32fast::hash(&bytes)));
    Ok(Response::from_parts(parts, Body::from(bytes)))
}
