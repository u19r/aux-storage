use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Header {
    typ: String,
    alg: String,
    kid: String,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Claims {
    aud: String,
    iat: u64,
    nbf: u64,
    exp: u64,
    target: Target,
}

#[derive(Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Target {
    method: String,
    path_and_query: String,
}

use super::identity::signing_input;

#[derive(Deserialize)]
struct Vector {
    path: String,
    header: Header,
    claims: Claims,
}

#[test]
fn given_reference_requests_when_encoding_identity_then_claims_match() {
    let vectors: Vec<Vector> =
        serde_json::from_str(include_str!("../../fixtures/identity-claims.json")).unwrap();
    assert_eq!(vectors.len(), 2);
    for vector in vectors {
        let input = signing_input(&vector.header.kid, &vector.path, vector.claims.iat).unwrap();
        let (header, claims) = input.split_once('.').unwrap();
        let header: Header =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(header).unwrap()).unwrap();
        let claims: Claims =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(claims).unwrap()).unwrap();
        assert!(header == vector.header);
        assert!(claims == vector.claims);
    }
}

#[test]
fn given_overflowing_time_when_encoding_identity_then_rejected() {
    assert!(signing_input("kid", "/discover", u64::MAX).is_err());
}
