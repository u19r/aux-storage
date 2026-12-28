//! Request identity signs the service-relative request path.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Serialize;

use super::ProtocolFault;
use crate::constants::REQUEST_IDENTITY_TTL;

#[derive(Serialize)]
struct Header<'a> {
    alg: &'static str,
    typ: &'static str,
    kid: &'a str,
}

#[derive(Serialize)]
struct Claims<'a> {
    aud: &'a str,
    iat: u64,
    nbf: u64,
    exp: u64,
    target: Target<'a>,
}

#[derive(Serialize)]
struct Target<'a> {
    method: &'static str,
    path_and_query: &'a str,
}

/// Encode the two JWT segments that the endpoint client signs. The issuer
/// supplies a single time observation in Unix seconds for all three claims.
pub fn signing_input(key_id: &str, path: &str, now: u64) -> Result<String, ProtocolFault> {
    let header = Header {
        alg: "EdDSA",
        typ: "JWT",
        kid: key_id,
    };
    let claims = Claims {
        aud: path,
        iat: now,
        nbf: now.saturating_sub(REQUEST_IDENTITY_TTL.as_secs()),
        exp: now
            .checked_add(REQUEST_IDENTITY_TTL.as_secs())
            .ok_or(ProtocolFault::InvalidIdentity)?,
        target: Target {
            method: if path == "/discover" { "GET" } else { "POST" },
            path_and_query: path,
        },
    };
    let mut input = String::new();
    let header = serde_json::to_vec(&header).map_err(|_| ProtocolFault::InvalidIdentity)?;
    let claims = serde_json::to_vec(&claims).map_err(|_| ProtocolFault::InvalidIdentity)?;
    URL_SAFE_NO_PAD.encode_string(header, &mut input);
    input.push('.');
    URL_SAFE_NO_PAD.encode_string(claims, &mut input);
    Ok(input)
}
