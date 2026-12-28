use serde::Deserialize;

use crate::execution_id::*;
#[derive(Deserialize)]
struct Vectors {
    starts: Vec<Start>,
}
#[derive(Deserialize)]
struct Start {
    id: String,
    raw: String,
}
#[test]
fn captured_invocation_ids() {
    let vectors: Vectors =
        serde_json::from_str(include_str!("../../fixtures/identity-vectors.json")).unwrap();
    for vector in &vectors.starts {
        let text = vector.id.as_str();
        let id: ExecutionId = text.parse().unwrap();
        assert_eq!(hex::encode(id.to_bytes()), vector.raw.as_str());
        assert_eq!(id.to_string(), text);
        assert!(format!("{text}0").parse::<ExecutionId>().is_err());
    }
}
#[test]
fn callback_and_deployment_round_trip() {
    let endpoint = EndpointId([255; 16]);
    assert_eq!(
        endpoint.to_string().parse::<EndpointId>().unwrap(),
        endpoint
    );
    let callback = CallbackId {
        execution: ExecutionId {
            routing: RoutingKey(42),
            uuid: [3; 16],
        },
        signal: SignalIndex(17),
    };
    assert_eq!(
        callback.to_string().parse::<CallbackId>().unwrap(),
        callback
    );
    for text in [
        "dp_100000000000000000000000",
        "dp_1ZZZZZZZZZZZZZZZZZZZZZZ",
        "dp_2",
        "dp_1雪",
    ] {
        assert!(text.parse::<EndpointId>().is_err());
    }
    assert!(
        "sign_1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<CallbackId>()
            .is_err()
    );
}

#[test]
fn captured_callback_and_deployment() {
    // Captured from Restate 1.8.2.
    for text in [
        "sign_1wcX3yDYDh_kVIyt0E3N7Cc6ZI1IbRBypAAAAEQ",
        "sign_1deXs5-z_gU-AWdSw-KFQwzAd_V-frA8lAAAAEQ",
    ] {
        let id = CallbackId::parse_text(text).unwrap();
        assert_eq!(id.signal().get(), 17);
        assert_eq!(id.to_text(), text);
    }
    let text = "dp_12ghPT2raKq2q7n4PIgSzRf";
    assert_eq!(EndpointId::parse_text(text).unwrap().to_text(), text);
}
