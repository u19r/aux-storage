use serde::Deserialize;

use super::execution_id::*;

#[derive(Deserialize)]
struct Vectors {
    keyed: Vec<Keyed>,
    idempotent: Vec<Idempotent>,
    scoped: Idempotent,
}
#[derive(Deserialize)]
struct Keyed {
    #[serde(rename = "inputHex")]
    input_hex: String,
    hash: String,
}
#[derive(Deserialize)]
struct Idempotent {
    id: String,
}

#[test]
fn captured_routing_and_idempotency_vectors() {
    let vectors: Vectors =
        serde_json::from_str(include_str!("../fixtures/identity-vectors.json")).unwrap();
    for vector in vectors.keyed {
        let mut input = hex::decode(vector.input_hex).unwrap();
        assert_eq!(input.pop(), Some(255));
        assert_eq!(
            RoutingKey::of_key(None, &input).0,
            u64::from_str_radix(&vector.hash, 16).unwrap()
        );
    }
    for (key, vector) in ["blue", "example-key"].into_iter().zip(vectors.idempotent) {
        let PendingId::Known(id) = ExecutionId::derive(
            IdOrigin::Idempotent {
                scope: None,
                service: "FrozenService",
                key: None,
                handler: "echo",
                idempotency_key: key,
            },
            RoutingKey(0),
        ) else {
            panic!()
        };
        assert_eq!(id.to_text(), vector.id);
    }
    let scope = Scope::try_new("blue".to_owned()).unwrap();
    let PendingId::Known(id) = ExecutionId::derive(
        IdOrigin::Idempotent {
            scope: Some(&scope),
            service: "FrozenObject",
            key: Some("green"),
            handler: "increment",
            idempotency_key: "scoped-test",
        },
        RoutingKey(0),
    ) else {
        panic!()
    };
    assert_eq!(id.to_text(), vectors.scoped.id);
}

#[test]
fn routing_preserves_the_suffix_across_the_inline_buffer_limit() {
    for length in [63, 64, 256] {
        let key = "a".repeat(length);
        let mut input = key.as_bytes().to_vec();
        input.push(255);
        let expected = RoutingKey(xxhash_rust::xxh3::xxh3_64(&input));
        assert_eq!(RoutingKey::of_key(None, key.as_bytes()), expected);
        let scope = Scope::try_new(key).unwrap();
        assert_eq!(RoutingKey::of_key(Some(&scope), b"ignored"), expected);
    }
}
