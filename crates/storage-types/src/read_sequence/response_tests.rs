use super::response::*;

#[test]
fn given_candidate_prefixes_when_borrowed_then_wire_bytes_match_owned() {
    let mut response: ReadSequenceResponse = serde_json::from_value(serde_json::json!({
        "Nodes": [{"Name": "quoted\"\n雪", "Invocations": [{
            "Ordinal": 7, "InputRefs": {}, "Result": {"Query": {
                "Items": [{"text": {"S": "escaped\"\n雪"}}, {"text": {"S": "second"}}],
                "Count": 2, "ScannedCount": 2,
                "LastEvaluatedKey": {"pk": {"S": "cursor"}}
            }}
        }]}],
        "ConsumedCapacity": {"TableName": "ReadSequence", "CapacityUnits": 0.0, "ReadCapacityUnits": 0.0},
        "ReadConsistency": "STRONG", "Partial": false
    })).unwrap();
    for prefix in (0..=2).rev() {
        if let ReadSequenceInvocationPayload::Query(query) =
            &mut response.nodes[0].invocations[0].result
        {
            query.items.as_mut().unwrap().truncate(prefix);
            query.count = prefix as u32;
        }
        for token in [None, Some("cursor\"\n雪")] {
            response.next_sequence_token = token.map(str::to_owned);
            response.partial = token.is_some();
            let borrowed = ReadSequenceResponseView {
                nodes: response.nodes.iter().collect::<Vec<_>>(),
                next_sequence_token: token,
                consumed_capacity: response.consumed_capacity.as_ref(),
                read_consistency: response.read_consistency,
                partial: response.partial,
            };
            assert_eq!(
                serde_json::to_vec(&response).unwrap(),
                serde_json::to_vec(&borrowed).unwrap()
            );
        }
    }
}

#[test]
fn given_empty_response_when_serialized_then_field_order_and_omissions_match_contract() {
    let response: ReadSequenceResponse =
        serde_json::from_str(r#"{"Nodes":[],"ReadConsistency":"EVENTUAL","Partial":false}"#)
            .unwrap();
    assert_eq!(
        serde_json::to_string(&response).unwrap(),
        r#"{"Nodes":[],"ReadConsistency":"EVENTUAL","Partial":false}"#
    );
}
