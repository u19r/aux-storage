use super::request_signer::RequestSigner;

#[tokio::test]
async fn given_no_key_when_signing_then_no_identity_headers() {
    let signer = RequestSigner::load(None).await.unwrap();
    assert!(signer.headers("/discover").unwrap().is_empty());
}

#[tokio::test]
async fn given_missing_key_file_when_loading_then_error() {
    assert!(
        RequestSigner::load(Some(std::path::Path::new(
            "/missing-execution-signing-key.pem"
        )))
        .await
        .is_err()
    );
}

#[test]
fn given_signing_key_when_signing_then_signature_verifies() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use ed25519_dalek::{Signature, SigningKey, Verifier};
    let key = SigningKey::from_bytes(&[7; 32]);
    let public = key.verifying_key();
    let signer = RequestSigner::new(Some(key));
    let headers = signer.headers("/discover").unwrap();
    let token = &headers["x-restate-jwt-v1"];
    assert!(token.is_sensitive());
    let (input, signature) = token.to_str().unwrap().rsplit_once('.').unwrap();
    let signature = Signature::from_slice(&URL_SAFE_NO_PAD.decode(signature).unwrap()).unwrap();
    public.verify(input.as_bytes(), &signature).unwrap();
}

#[tokio::test]
async fn loaded_key_reuses_only_the_same_signed_path() {
    use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("identity.pem");
    std::fs::write(&path, "invalid").unwrap();
    assert!(RequestSigner::load(Some(&path)).await.is_err());
    let key = SigningKey::from_bytes(&[42; 32]);
    let pem = key.to_pkcs8_pem(Default::default()).unwrap();
    std::fs::write(&path, pem.as_bytes()).unwrap();
    let signer = RequestSigner::load(Some(&path)).await.unwrap();
    let first = signer.headers("/invoke/Orders/create").unwrap();
    let cached = signer.headers("/invoke/Orders/create").unwrap();
    let other = signer.headers("/invoke/Orders/list").unwrap();
    let token = "x-restate-jwt-v1";
    assert!(std::ptr::eq(
        first[token].as_bytes(),
        cached[token].as_bytes()
    ));
    assert!(cached[token].is_sensitive());
    assert_ne!(first[token], other[token]);
}
