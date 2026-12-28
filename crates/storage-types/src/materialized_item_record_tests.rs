use crate::{
    AttributeValue, IndexerDeclaration, KeyAttributes, MaterializedItemRecord, MaxIndexers,
    TableHistoryId, VerifiedWireItem, WireItem,
};

fn history() -> TableHistoryId {
    TableHistoryId::from([3; 16])
}

#[test]
fn given_full_image_when_stored_then_exact_spelling_and_declarations_are_preserved() {
    let raw = br#"{ "pk" : {"S":"a"}, "number":{"N":"1.00e+0"}, "category":{"S":"x"} }"#;
    let item = WireItem::dynamo_json(raw.to_vec());
    let capacity = MaxIndexers::try_new(2).unwrap();
    let declaration =
        IndexerDeclaration::try_new(vec!["category".into(), "absent".into()], capacity).unwrap();
    let bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    let record = MaterializedItemRecord::decode(&bytes, history(), bytes.len()).unwrap();
    assert!(record.decoded_bytes() > raw.len());
    let stored = record.into_stored(capacity).unwrap();
    assert_eq!(stored.indexers, declaration.names());
    assert_eq!(stored.item.dynamo_json_bytes().unwrap().as_ref(), raw);
    let key = KeyAttributes::from([("pk".to_owned(), AttributeValue::S("a".into()))]);
    let verified = VerifiedWireItem::try_from_stored(stored, &key).unwrap();
    assert_eq!(verified.dynamo_json_bytes().unwrap().as_ref(), raw);
}

#[test]
fn given_wrong_identity_or_frame_when_native_value_is_decoded_then_rejected_before_item_parsing() {
    let item = WireItem::dynamo_json(br#"{"pk":{"S":"a"}}"#.to_vec());
    let declaration = IndexerDeclaration::try_new(Vec::new(), MaxIndexers::ZERO).unwrap();
    let bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    assert!(
        MaterializedItemRecord::decode(&bytes, TableHistoryId::from([4; 16]), bytes.len()).is_err()
    );
    assert!(MaterializedItemRecord::decode(&bytes, history(), bytes.len() - 1).is_err());
    for length in [0, 1, 20, bytes.len() - 1] {
        assert!(MaterializedItemRecord::decode(&bytes[..length], history(), bytes.len()).is_err());
    }
    let mut changed = bytes.clone();
    changed[0] = 2;
    assert!(MaterializedItemRecord::decode(&changed, history(), changed.len()).is_err());
    let mut changed = bytes;
    changed[20] ^= 1;
    assert!(MaterializedItemRecord::decode(&changed, history(), changed.len()).is_err());
}

#[test]
fn given_invalid_declaration_or_value_when_materialized_image_is_read_then_rejected() {
    let capacity = MaxIndexers::try_new(2).unwrap();
    for names in [vec!["x", "x"], vec![""], vec!["x"]] {
        let item = WireItem::dynamo_json(br#"{"pk":{"S":"a"},"x":{"N":"1"}}"#.to_vec());
        let payload = serde_json::to_vec(&(names, crate::dynamo_json::ItemRef(&item))).unwrap();
        let mut bytes = vec![1];
        bytes.extend_from_slice(history().as_ref());
        bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&payload);
        assert!(
            MaterializedItemRecord::decode(&bytes, history(), bytes.len())
                .unwrap()
                .into_stored(capacity)
                .is_err()
        );
    }
}

#[test]
fn given_missing_stored_key_when_verified_then_no_legacy_key_completion_is_allowed() {
    let stored = crate::StoredWireItem {
        item: WireItem::dynamo_json(br#"{"value":{"S":"x"}}"#.to_vec()),
        indexers: Vec::new(),
    };
    let key = KeyAttributes::from([("pk".to_owned(), AttributeValue::S("a".into()))]);
    assert!(VerifiedWireItem::try_from_stored(stored, &key).is_err());
}

#[test]
fn given_wide_first_image_when_limiting_page_then_the_first_excluded_header_is_checked() {
    let item = WireItem::dynamo_json(br#"{"pk":{"S":"a"}}"#.to_vec());
    let declaration = IndexerDeclaration::try_new(Vec::new(), MaxIndexers::ZERO).unwrap();
    let bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    let measure = |record: &&[u8]| {
        MaterializedItemRecord::decode(record, history(), bytes.len())
            .map(|record| record.decoded_bytes())
    };
    let mut rows = vec![bytes.as_slice(), bytes.as_slice(), &bytes[..1]];
    let mut more = false;
    crate::PageByteBudget::try_new(1)
        .unwrap()
        .limit_records(&mut rows, &mut more, measure)
        .unwrap();
    assert_eq!(rows, [bytes.as_slice()]);
    assert!(more);

    let mut rows = vec![bytes.as_slice(), &bytes[..1]];
    let mut more = false;
    let error = crate::PageByteBudget::try_new(1)
        .unwrap()
        .limit_records(&mut rows, &mut more, measure)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "internal error: Invalid materialized current item"
    );
    assert_eq!(rows.len(), 2);
    assert!(!more);
}

#[test]
fn given_a_record_when_encoded_then_it_is_the_json_pair_written_in_one_allocation() {
    let raw = format!(
        r#" {{"pk":{{"S":"a"}},"text":{{"S":"{}"}}}} "#,
        "x".repeat(4_000)
    );
    let item = WireItem::dynamo_json(raw.clone().into_bytes());
    let declaration =
        IndexerDeclaration::try_new(vec!["text".into()], MaxIndexers::try_new(1).unwrap()).unwrap();
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "encode_record",
        file!(),
        line!(),
        None,
    );
    let bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    let measured = guard.finish();
    let payload = format!(r#"[["text"],{}]"#, raw.trim());
    assert_eq!(bytes[17..21], (payload.len() as u32).to_be_bytes());
    assert_eq!(&bytes[21..], payload.as_bytes());
    assert_eq!(measured.allocation_count, 1);
    for invalid in ["", "[]", "{"] {
        let item = WireItem::dynamo_json(invalid.as_bytes().to_vec());
        assert!(MaterializedItemRecord::encode(history(), &item, &declaration).is_err());
    }
}

#[test]
fn given_an_owned_point_read_when_decoded_then_the_exact_raw_image_reuses_the_native_buffer() {
    let raw =
        br#"{ "pk" : {"S":"a"}, "number":{"N":"1.00e+0"}, "text":{"S":"\u0061 escaped \"x\""} }"#;
    let item = WireItem::dynamo_json(raw.to_vec());
    let capacity = MaxIndexers::try_new(1).unwrap();
    let declaration = IndexerDeclaration::try_new(vec!["text".into()], capacity).unwrap();
    let record = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    for prefix in [0, 14, 25] {
        let framing = [7; 25];
        let bytes = MaterializedItemRecord::encode_with_prefix(
            history(),
            &item,
            &declaration,
            &framing[..prefix],
        )
        .unwrap();
        assert_eq!(&bytes[..prefix], &framing[..prefix]);
        assert_eq!(&bytes[prefix..], record.as_slice());
        assert!(bytes.capacity() > bytes.len());
        let start = bytes.as_ptr();
        let mut budget = crate::PageByteBudget::try_new(
            record.len() - crate::constants::MATERIALIZED_ITEM_HEADER_BYTES,
        )
        .unwrap();
        let WireItem::DynamoJson { data } = MaterializedItemRecord::decode_owned_within(
            bytes,
            prefix,
            history(),
            &mut budget,
            capacity,
        )
        .unwrap();
        assert_eq!(data.as_ptr(), start);
        assert_eq!(data.as_slice(), raw);
        assert!(!budget.admit(1));
    }
}

#[test]
fn given_a_small_image_when_decoded_then_a_large_native_buffer_is_released() {
    let raw = br#"{"pk":{"S":"a"}}"#;
    let item = WireItem::dynamo_json(raw.to_vec());
    let declaration = IndexerDeclaration::try_new(Vec::new(), MaxIndexers::ZERO).unwrap();
    let mut bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
    bytes.reserve(4096);
    let mut budget = crate::PageByteBudget::try_new(1).unwrap();
    let WireItem::DynamoJson { data } = MaterializedItemRecord::decode_owned_within(
        bytes,
        0,
        history(),
        &mut budget,
        MaxIndexers::ZERO,
    )
    .unwrap();
    assert_eq!(data.as_slice(), raw);
    assert_eq!(data.capacity(), data.len());
}

#[test]
fn given_a_bad_owned_record_when_decoded_then_headers_and_json_are_still_checked() {
    let declaration = IndexerDeclaration::try_new(Vec::new(), MaxIndexers::ZERO).unwrap();
    for (raw, valid) in [
        (r#"{"pk":{"S":"a"}}"#, true),
        (r#"{"pk":}"#, false),
        (r#"{"x":{"N":"NaN"}}"#, false),
    ] {
        let item = WireItem::dynamo_json(raw.as_bytes().to_vec());
        let bytes = MaterializedItemRecord::encode(history(), &item, &declaration).unwrap();
        for offset in [0, 1, usize::MAX] {
            let mut budget = crate::PageByteBudget::try_new(1).unwrap();
            let result = MaterializedItemRecord::decode_owned_within(
                bytes.clone(),
                offset,
                history(),
                &mut budget,
                MaxIndexers::ZERO,
            );
            assert_eq!(result.is_ok(), offset == 0 && valid);
        }
    }
}
