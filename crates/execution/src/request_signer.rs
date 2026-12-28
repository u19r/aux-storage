use std::{
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signer, SigningKey, pkcs8::DecodePrivateKey};
use execution_provider::{
    errors::{EndpointFault, ExecutionError},
    wire::signing_input,
};
use http::{HeaderMap, HeaderValue};
use lru_ttl_cache::{CacheConfig, LruTtlCache};

pub struct RequestSigner {
    key: Option<SigningKey>,
    tokens: LruTtlCache<String, HeaderValue>,
}

impl RequestSigner {
    pub async fn load(path: Option<&Path>) -> Result<Self, ExecutionError> {
        let key = if let Some(path) = path {
            let pem = tokio::fs::read_to_string(path)
                .await
                .map_err(|_| EndpointFault::SigningKey)?;
            Some(SigningKey::from_pkcs8_pem(&pem).map_err(|_| EndpointFault::SigningKey)?)
        } else {
            None
        };
        Ok(Self::new(key))
    }

    pub(crate) fn new(key: Option<SigningKey>) -> Self {
        Self {
            key,
            tokens: LruTtlCache::new(CacheConfig::new().with_capacity(1000).with_ttl(
                execution_provider::constants::REQUEST_IDENTITY_TTL
                    - std::time::Duration::from_secs(10),
            )),
        }
    }

    pub fn headers(&self, path: &str) -> Result<HeaderMap, ExecutionError> {
        let mut headers = HeaderMap::new();
        let Some(key) = &self.key else {
            return Ok(headers);
        };
        let token = match self.tokens.get_ref(path) {
            Some(token) => (*token).clone(),
            None => self.sign(key, path)?,
        };
        headers.insert("x-restate-signature-scheme", HeaderValue::from_static("v1"));
        headers.insert("x-restate-jwt-v1", token);
        Ok(headers)
    }

    fn sign(&self, key: &SigningKey, path: &str) -> Result<HeaderValue, ExecutionError> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| EndpointFault::Clock)?
            .as_secs();
        let key_id = format!(
            "publickeyv1_{}",
            bs58::encode(key.verifying_key().as_bytes()).into_string()
        );
        let input = signing_input(&key_id, path, now)?;
        let signature = key.sign(input.as_bytes());
        let mut token = HeaderValue::from_str(&format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        ))
        .map_err(|_| EndpointFault::SigningKey)?;
        token.set_sensitive(true);
        self.tokens.insert(path.to_owned(), token.clone());
        Ok(token)
    }
}
