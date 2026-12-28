use std::collections::BTreeMap;

use crate::{
    AttributeValue, GetItemRequest, KeyAttributes, QueryRequest, ReadSequenceConsistency,
    ReadSequenceFromInput, ReadSequenceInputCardinality, ReadSequenceNode, ReadSequenceNodeId,
    ReadSequenceNodeInput, ReadSequenceNodeOperation, ReadSequenceOnMissing, ReadSequenceRequest,
    ReadSequenceSelector, ReadSequenceValidationError, TableName, plan_read_sequence,
    read_sequence_input_marker, read_sequence_input_marker_name, read_sequence_string_template,
    read_sequence_string_template_name,
};

fn get(name: &str) -> ReadSequenceNode {
    ReadSequenceNode::new(
        name,
        ReadSequenceNodeOperation::Get(Box::new(GetItemRequest::new(
            TableName::new("items"),
            KeyAttributes::from([(String::from("id"), AttributeValue::S(name.to_string()))]),
        ))),
    )
}

fn request(nodes: Vec<ReadSequenceNode>, outputs: Option<Vec<&str>>) -> ReadSequenceRequest {
    ReadSequenceRequest {
        nodes,
        outputs: outputs.map(|values| values.into_iter().map(str::to_string).collect()),
        ..Default::default()
    }
}

#[test]
fn default_request_and_root_node_omit_optional_fields_tests() {
    let mut node = get("root");
    assert!(node.inputs.is_none());
    assert!(node.after.is_none());
    node.inputs = Some(BTreeMap::new());
    node.after = Some(Vec::new());

    let request = ReadSequenceRequest::new(vec![node]);
    assert_eq!(request.read_consistency, ReadSequenceConsistency::Eventual);
    let value = serde_json::to_value(request).unwrap();
    assert!(value["Nodes"][0].get("Inputs").is_none());
    assert!(value["Nodes"][0].get("After").is_none());
    assert!(value.get("MaxSequenceSteps").is_none());
}

#[test]
fn request_digest_uses_the_original_json_without_the_continuation() {
    let mut request = ReadSequenceRequest::new(vec![get("root")]);
    let payload = serde_json::to_vec(&request).unwrap();
    let expected = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, &payload).to_string();

    assert_eq!(
        crate::read_sequence_request_digest(&request).unwrap(),
        expected
    );
    request.next_sequence_token = Some("continuation".to_string());
    assert_eq!(
        crate::read_sequence_request_digest(&request).unwrap(),
        expected
    );
}

#[test]
fn node_builder_sets_only_present_optional_fields_tests() {
    let input = ReadSequenceNodeInput {
        from: ReadSequenceFromInput {
            node: "root".to_string(),
            select: ReadSequenceSelector("$.Get.Item.id".to_string()),
        },
        mapped_key_source: None,
        cardinality: ReadSequenceInputCardinality::Many,
        on_missing: ReadSequenceOnMissing::Skip,
    };
    let node = ReadSequenceNode::builder()
        .name("child")
        .operation(ReadSequenceNodeOperation::Get(Box::new(
            GetItemRequest::new(
                TableName::new("items"),
                KeyAttributes::from([("id".to_string(), read_sequence_input_marker("id"))]),
            ),
        )))
        .inputs(BTreeMap::from([("id".to_string(), input)]))
        .iterate("id")
        .build();

    assert_eq!(node.inputs().len(), 1);
    assert_eq!(node.iterate.as_deref(), Some("id"));
    assert!(node.after.is_none());
}

#[test]
fn given_late_declared_parent_when_planning_then_graph_is_valid() {
    let child = ReadSequenceNode {
        after: Some(vec!["parent".to_string()]),
        ..get("child")
    };
    let plan = plan_read_sequence(request(vec![child, get("parent")], None)).unwrap();
    assert_eq!(
        plan.graph
            .topological_order
            .iter()
            .map(|node| plan.graph.node_name(*node).unwrap())
            .collect::<Vec<_>>(),
        vec!["parent", "child"]
    );
}

#[test]
fn given_diamond_when_planning_then_waves_are_stable_and_merge_waits() {
    let nodes = vec![
        get("root"),
        ReadSequenceNode {
            after: Some(vec!["root".to_string()]),
            ..get("left")
        },
        ReadSequenceNode {
            after: Some(vec!["root".to_string()]),
            ..get("right")
        },
        ReadSequenceNode {
            after: Some(vec!["left".to_string(), "right".to_string()]),
            ..get("merge")
        },
    ];
    let plan = plan_read_sequence(request(nodes, None)).unwrap();
    assert_eq!(plan.graph.waves.len(), 3);
    assert_eq!(plan.graph.waves[0], vec![ReadSequenceNodeId::from_index(0)]);
    assert_eq!(
        plan.graph.waves[1],
        vec![
            ReadSequenceNodeId::from_index(1),
            ReadSequenceNodeId::from_index(2)
        ]
    );
    assert_eq!(plan.graph.waves[2], vec![ReadSequenceNodeId::from_index(3)]);
}

#[test]
fn given_cycle_when_planning_then_cycle_is_rejected() {
    let mut a = get("a");
    a.after = Some(vec!["b".to_string()]);
    let mut b = get("b");
    b.after = Some(vec!["a".to_string()]);
    assert!(matches!(
        plan_read_sequence(request(vec![a, b], None)),
        Err(ReadSequenceValidationError::DependencyCycle { cycle })
            if cycle == vec!["a", "b", "a"]
    ));
}

#[test]
fn given_self_dependency_when_planning_then_it_is_rejected_before_reads() {
    let mut node = get("self");
    node.after = Some(vec!["self".to_string()]);
    assert!(matches!(
        plan_read_sequence(request(vec![node], None)),
        Err(ReadSequenceValidationError::SelfDependency { node }) if node == "self"
    ));
}

#[test]
fn given_unknown_after_node_when_planning_then_it_is_rejected() {
    let mut node = get("child");
    node.after = Some(vec!["missing".to_string()]);
    assert!(matches!(
        plan_read_sequence(request(vec![node], None)),
        Err(ReadSequenceValidationError::UnknownNode { referenced, .. })
            if referenced == "missing"
    ));
}

#[test]
fn given_unselected_node_when_planning_then_unreachable_is_rejected() {
    assert!(matches!(
        plan_read_sequence(request(vec![get("a"), get("b")], Some(vec!["a"]))),
        Err(ReadSequenceValidationError::UnreachableNode { node }) if node == "b"
    ));
}

#[test]
fn given_node_count_above_configured_step_limit_when_planning_then_limit_is_rejected() {
    let mut request = request(vec![get("a"), get("b")], None);
    request.max_sequence_steps = Some(1);
    assert!(matches!(
        plan_read_sequence(request),
        Err(ReadSequenceValidationError::NodeLimitExceeded {
            actual: 2,
            limit: 1
        })
    ));
}

#[test]
fn given_input_marker_when_serializing_then_wire_uses_from_input() {
    let operation = ReadSequenceNodeOperation::Query(Box::new(QueryRequest {
        table_name: TableName::new("groups"),
        expression_attribute_values: Some(crate::AttributeMap::from_iter([(
            String::from(":id"),
            read_sequence_input_marker("subject"),
        )])),
        ..QueryRequest::new(TableName::new("groups"), "id = :id".to_string())
    }));
    let node = ReadSequenceNode {
        name: "groups".to_string(),
        operation,
        inputs: Some(BTreeMap::from([(
            "subject".to_string(),
            ReadSequenceNodeInput {
                from: ReadSequenceFromInput {
                    node: "subject".to_string(),
                    select: ReadSequenceSelector("$.Get.Item.id".to_string()),
                },
                mapped_key_source: None,
                cardinality: ReadSequenceInputCardinality::One,
                on_missing: ReadSequenceOnMissing::Error,
            },
        )])),
        iterate: None,
        after: None,
    };
    let value = serde_json::to_value(node).unwrap();
    assert_eq!(
        value["Operation"]["Query"]["ExpressionAttributeValues"][":id"]["FromInput"],
        "subject"
    );
}

#[test]
fn given_string_template_when_round_tripping_then_wire_shape_is_stable() {
    let value = serde_json::json!({
        "Name": "model",
        "Operation": {"Get": {
            "TableName": "items",
            "Key": {
                "pk": {"StringTemplate": "entity#{id}#sub_model#{sub_id}#v1"}
            }
        }},
        "Inputs": {
            "id": {
                "From": {"Node": "entity", "Select": "$.Get.Item.id.S"},
                "Cardinality": "ONE",
                "OnMissing": "ERROR"
            },
            "sub_id": {
                "From": {"Node": "sub_model", "Select": "$.Get.Item.sub_id.S"},
                "Cardinality": "ONE",
                "OnMissing": "ERROR"
            }
        }
    });

    let node: ReadSequenceNode = serde_json::from_value(value.clone()).unwrap();
    let ReadSequenceNodeOperation::Get(request) = &node.operation else {
        panic!("expected Get");
    };
    assert_eq!(
        request
            .key
            .get("pk")
            .and_then(read_sequence_string_template_name),
        Some("entity#{id}#sub_model#{sub_id}#v1")
    );
    assert_eq!(serde_json::to_value(node).unwrap(), value);
}

#[test]
fn given_each_read_operation_when_round_tripping_then_boxed_payloads_keep_wire_shape() {
    let values = [
        serde_json::json!({
            "Get": {
                "TableName": "items",
                "Key": {"id": {"S": "1"}}
            }
        }),
        serde_json::json!({
            "BatchGet": {
                "RequestItems": {
                    "items": {"Keys": [{"id": {"S": "1"}}]}
                }
            }
        }),
        serde_json::json!({
            "Query": {
                "TableName": "items",
                "KeyConditionExpression": "id = :id",
                "ExpressionAttributeValues": {":id": {"S": "1"}}
            }
        }),
    ];

    for value in values {
        let operation: ReadSequenceNodeOperation = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(operation).unwrap(), value);
    }
}

#[test]
fn given_multi_parent_string_template_when_planning_then_both_inputs_are_dependencies() {
    let request: ReadSequenceRequest = serde_json::from_value(serde_json::json!({
        "Nodes": [
            {
                "Name": "entity",
                "Operation": {"Get": {
                    "TableName": "lookups",
                    "Key": {"pk": {"S": "entity_context#42"}}
                }}
            },
            {
                "Name": "sub_model",
                "Operation": {"Get": {
                    "TableName": "lookups",
                    "Key": {"pk": {"S": "sub_model_context#7"}}
                }}
            },
            {
                "Name": "model",
                "Operation": {"Get": {
                    "TableName": "items",
                    "Key": {
                        "pk": {"StringTemplate": "entity#{id}#sub_model#{sub_id}#v1"}
                    }
                }},
                "Inputs": {
                    "id": {
                        "From": {"Node": "entity", "Select": "$.Get.Item.id.S"},
                        "Cardinality": "ONE"
                    },
                    "sub_id": {
                        "From": {"Node": "sub_model", "Select": "$.Get.Item.sub_id.S"},
                        "Cardinality": "ONE"
                    }
                }
            }
        ],
        "Outputs": ["model"]
    }))
    .unwrap();

    let plan = plan_read_sequence(request).unwrap();
    assert_eq!(
        plan.graph.dependencies[2],
        vec![
            ReadSequenceNodeId::from_index(0),
            ReadSequenceNodeId::from_index(1)
        ]
    );
}

#[test]
fn given_undeclared_string_template_input_when_planning_then_it_is_rejected() {
    let mut child = get("child");
    let ReadSequenceNodeOperation::Get(get_request) = &mut child.operation else {
        panic!("expected Get");
    };
    get_request.key = KeyAttributes::from([(
        "id".to_string(),
        read_sequence_string_template("entity#{missing}"),
    )]);

    assert!(matches!(
        plan_read_sequence(request(vec![child], None)),
        Err(ReadSequenceValidationError::UnknownInput { input, .. }) if input == "missing"
    ));
}

#[test]
fn given_invalid_string_template_when_planning_then_it_is_rejected() {
    let mut child = get("child");
    let ReadSequenceNodeOperation::Get(get_request) = &mut child.operation else {
        panic!("expected Get");
    };
    get_request.key = KeyAttributes::from([(
        "id".to_string(),
        read_sequence_string_template("entity#{id"),
    )]);

    assert!(matches!(
        plan_read_sequence(request(vec![child], None)),
        Err(ReadSequenceValidationError::InvalidStringTemplate { .. })
    ));
}

#[test]
fn given_map_attribute_named_from_input_when_deserializing_then_it_stays_a_map() {
    let value = serde_json::json!({
        "Name": "root",
        "Operation": {"Get": {
            "TableName": "items",
            "Key": {"id": {"M": {"FromInput": {"S": "literal"}}}}
        }}
    });
    let node: ReadSequenceNode = serde_json::from_value(value).unwrap();
    let ReadSequenceNodeOperation::Get(request) = node.operation else {
        panic!("expected get");
    };
    assert!(matches!(
        request.key.get("id"),
        Some(AttributeValue::M(values)) if matches!(values.get("FromInput"), Some(AttributeValue::S(value)) if value == "literal")
    ));
}

#[test]
fn given_literal_input_marker_string_when_round_tripping_then_it_is_not_bound() {
    let AttributeValue::S(literal) = read_sequence_input_marker("literal") else {
        panic!("marker helper must return a string");
    };
    let value = serde_json::json!({
        "Name": "root",
        "Operation": {"Get": {
            "TableName": "items",
            "Key": {"id": {"S": literal}}
        }}
    });
    let node: ReadSequenceNode = serde_json::from_value(value.clone()).unwrap();
    let ReadSequenceNodeOperation::Get(request) = &node.operation else {
        panic!("expected get");
    };
    assert!(read_sequence_input_marker_name(request.key.get("id").unwrap()).is_none());
    let encoded = serde_json::to_value(node).unwrap();
    assert_eq!(encoded, value);
}

#[test]
fn get_fanout_retains_first_numeric_key_and_its_input_reference() {
    let mut node = get("child");
    node.iterate = Some("id".to_string());
    let ReadSequenceNodeOperation::Get(request) = &mut node.operation else {
        unreachable!();
    };
    request.key = KeyAttributes::from([("id".to_string(), read_sequence_input_marker("id"))]);
    let resolved = BTreeMap::from([(
        "id".to_string(),
        ["1", "1.0", "2"]
            .into_iter()
            .enumerate()
            .map(|(ordinal, value)| crate::ResolvedInput {
                value: AttributeValue::N(value.to_string()),
                reference: crate::ReadSequenceInputReference {
                    node: "source".to_string(),
                    invocation_ordinal: 0,
                    item_ordinal: Some(ordinal as u32),
                },
            })
            .collect(),
    )]);
    let bindings = crate::invocation_bindings(&node, &resolved).unwrap();
    assert_eq!(bindings.len(), 2);
    for (mut binding, (value, ordinal)) in bindings.into_iter().zip([("1", 0), ("2", 2)]) {
        let ReadSequenceNodeOperation::Get(request) =
            binding.bind_operation(&node.operation).unwrap()
        else {
            unreachable!();
        };
        assert_eq!(
            request.key.get("id"),
            Some(&AttributeValue::N(value.to_string()))
        );
        assert_eq!(binding.into_input_refs()["id"].item_ordinal, Some(ordinal));
    }
}

#[test]
fn read_sequence_token_keeps_legacy_bytes_and_checksums() {
    let fixtures = [
        (
            concat!(
                r#"{"version":1,"requestDigest":"request","metadataDigest":"graph","#,
                r#""consistency":"EVENTUAL","nextNodeOrdinal":0,"completedNodes":[],"#,
                r#""issuedAtEpochSeconds":10,"expiresAtEpochSeconds":20,"integrity":""}"#,
            ),
            "9167547c-5313-5311-b2b3-0719f6816d68",
        ),
        (
            concat!(
                r#"{"version":1,"requestDigest":"req\"uest","metadataDigest":"g\\raph","#,
                r#""consistency":"STRONG","nextNodeOrdinal":2,"invocationOrdinal":1,"#,
                r#""queryCursor":{"sk":{"S":"a"}},"queryContinuations":[{"nodeOrdinal":2,"#,
                r#""invocationOrdinal":1,"queryCursor":"cursor\\one"}],"#,
                r#""replayPages":[{"nodeOrdinal":0,"startInvocationOrdinal":4,"#,
                r#""startCursor":"cursor-two","itemLimit":7,"nextInvocationOrdinal":null,"#,
                r#""nextCursor":{"sk":{"S":"b"}}}],"providerContinuation":"provider\"tail","#,
                r#""completedNodes":[0,1],"issuedAtEpochSeconds":10,"expiresAtEpochSeconds":20,"#,
                r#""integrity":""}"#,
            ),
            "dd5acb32-e809-5b28-842a-b698dd8d4dfd",
        ),
    ];
    for (checksum_input, checksum) in fixtures {
        let token: crate::ReadSequenceToken = serde_json::from_str(checksum_input).unwrap();
        assert_eq!(crate::token_integrity(&token), checksum);
        let json =
            checksum_input.replace(r#""integrity":"""#, &format!(r#""integrity":"{checksum}""#));
        let legacy_token = crate::encode_hex(json.as_bytes());
        assert_eq!(
            crate::encode_read_sequence_token(&token).unwrap(),
            legacy_token
        );
        let decoded = crate::decode_read_sequence_token(&legacy_token).unwrap();
        assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
    }
}
