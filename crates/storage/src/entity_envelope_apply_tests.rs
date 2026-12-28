use storage_types::{AttributeMap, AttributeValue, KeyAttributes, TableName, VecMap, WireItem};

use crate::entity_envelope_apply::{
    PutEnvelope, UpdateEnvelope, UpdateTarget, apply_update_envelope,
    resolve_update_attribute_name, stamp_put,
};

type Applied = (String, Option<VecMap<String, String>>, Option<AttributeMap>);

const FORMAT_VERSION_ONLY: UpdateEnvelope = UpdateEnvelope {
    format_version: true,
    table_stamp: false,
    updated_at_ms: None,
};

const UPDATED_AT_ONLY: UpdateEnvelope = UpdateEnvelope {
    format_version: false,
    table_stamp: false,
    updated_at_ms: Some(7),
};

const TABLE_STAMP_ONLY: UpdateEnvelope = UpdateEnvelope {
    format_version: false,
    table_stamp: true,
    updated_at_ms: None,
};

fn entity_key() -> KeyAttributes {
    let mut key = KeyAttributes::new();
    key.insert("pk", AttributeValue::S("p".into()));
    key.insert("sk", AttributeValue::S("s".into()));
    key
}

fn apply(
    key: &KeyAttributes,
    expression: &str,
    names: Option<VecMap<String, String>>,
    envelope: UpdateEnvelope,
) -> storage_types::StorageResult<Applied> {
    let table = TableName::new("nt_a");
    let mut expression = expression.to_string();
    let mut names = names;
    let mut values = None;
    apply_update_envelope(
        UpdateTarget {
            table: &table,
            key,
            expression: &mut expression,
            names: &mut names,
            values: &mut values,
        },
        envelope,
    )?;
    Ok((expression, names, values))
}

fn names(pairs: &[(&str, &str)]) -> Option<VecMap<String, String>> {
    Some(VecMap::from_iter(pairs.iter().map(
        |(placeholder, name)| ((*placeholder).to_string(), (*name).to_string()),
    )))
}

fn item(pairs: &[(&str, AttributeValue)]) -> WireItem {
    let attributes = pairs
        .iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect::<AttributeMap>();
    WireItem::try_from(&attributes).expect("encode item")
}

fn text(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_string())
}

fn stamp(table: &str) -> AttributeValue {
    storage_types::table_stamp::stamp_value(&TableName::new(table))
}

#[test]
fn given_every_envelope_part_when_an_entity_update_is_stamped_then_one_set_section_gains_all() {
    let envelope = UpdateEnvelope {
        format_version: true,
        table_stamp: true,
        updated_at_ms: Some(7),
    };
    let (expression, names, values) =
        apply(&entity_key(), "SET a = :a REMOVE b", None, envelope).unwrap();

    assert_eq!(
        expression,
        "SET a = :a, #__fv = if_not_exists(#__fv, :__fv), #__updated_at = :__updated_at, #__tn = \
         if_not_exists(#__tn, :__tn) REMOVE b"
    );
    let names = names.unwrap();
    assert_eq!(names.get("#__fv").map(String::as_str), Some("_fv"));
    assert_eq!(names.get("#__updated_at").map(String::as_str), Some("u_at"));
    assert_eq!(names.get("#__tn").map(String::as_str), Some("_tn"));
    let values = values.unwrap();
    assert_eq!(values.get(":__fv"), Some(&AttributeValue::N("1".into())));
    assert_eq!(
        values.get(":__updated_at"),
        Some(&AttributeValue::N("7".into()))
    );
    assert_eq!(values.get(":__tn"), Some(&stamp("nt_a")));
}

#[test]
fn given_an_empty_entity_update_when_stamped_then_only_the_table_stamp_is_set() {
    let envelope = UpdateEnvelope {
        format_version: true,
        table_stamp: true,
        updated_at_ms: Some(7),
    };
    let (expression, _, _) = apply(&entity_key(), "  ", None, envelope).unwrap();

    assert_eq!(expression, "SET #__tn = if_not_exists(#__tn, :__tn)");
}

#[test]
fn given_an_update_that_names_the_table_stamp_when_stamped_then_it_is_rejected() {
    for (expression, placeholders) in [
        ("SET #t = :t", names(&[("#t", "_tn")])),
        ("SET a = :a REMOVE _tn", None),
        ("SET a = if_not_exists(_tn, :a)", None),
    ] {
        assert!(apply(&entity_key(), expression, placeholders, TABLE_STAMP_ONLY).is_err());
    }
}

#[test]
fn given_a_non_entity_key_when_stamped_then_table_stamp_and_format_version_are_skipped() {
    let mut hash_key = KeyAttributes::new();
    hash_key.insert("pk", AttributeValue::S("p".into()));
    let envelope = UpdateEnvelope {
        format_version: true,
        table_stamp: true,
        updated_at_ms: None,
    };

    assert_eq!(
        apply(&hash_key, "SET a = :a", None, envelope).unwrap().0,
        "SET a = :a"
    );
}

#[test]
fn given_add_only_update_when_format_version_is_recorded_then_a_set_clause_is_added() {
    let (expression, _, _) = apply(&entity_key(), "ADD n :one", None, FORMAT_VERSION_ONLY).unwrap();

    assert_eq!(
        expression,
        "SET #__fv = if_not_exists(#__fv, :__fv) ADD n :one"
    );
}

#[test]
fn given_update_that_sets_format_version_when_recorded_then_it_is_unchanged() {
    let (expression, names, values) = apply(
        &entity_key(),
        "SET #v = :v",
        names(&[("#v", "_fv")]),
        FORMAT_VERSION_ONLY,
    )
    .unwrap();

    assert_eq!(expression, "SET #v = :v");
    assert_eq!(names.map(|names| names.len()), Some(1));
    assert!(values.is_none());
}

#[test]
fn given_taken_placeholder_when_recorded_then_a_fresh_one_is_reserved() {
    let (expression, names, _) = apply(
        &entity_key(),
        "SET #__fv = :a",
        names(&[("#__fv", "other")]),
        FORMAT_VERSION_ONLY,
    )
    .unwrap();

    assert_eq!(
        expression,
        "SET #__fv = :a, #__fv_1 = if_not_exists(#__fv_1, :__fv)"
    );
    assert_eq!(
        names.and_then(|names| names.get("#__fv").cloned()),
        Some("other".to_string())
    );
}

#[test]
fn given_nested_placeholder_document_path_when_updated_at_is_stamped_then_it_is_appended() {
    let (expression, names, values) = apply(
        &entity_key(),
        "SET #entries.#entry = :entry",
        names(&[("#entries", "entries"), ("#entry", "entry")]),
        UPDATED_AT_ONLY,
    )
    .unwrap();

    assert_eq!(
        expression,
        "SET #entries.#entry = :entry, #__updated_at = :__updated_at"
    );
    assert_eq!(
        names.unwrap().get("#__updated_at").map(String::as_str),
        Some("u_at")
    );
    assert!(values.unwrap().contains_key(":__updated_at"));
}

#[test]
fn given_explicit_updated_at_when_stamped_then_the_value_is_kept_and_canonicalized() {
    let (expression, names, values) = apply(
        &entity_key(),
        "SET #updated_at = :existing",
        names(&[("#updated_at", "updated_at")]),
        UPDATED_AT_ONLY,
    )
    .unwrap();

    assert_eq!(expression, "SET #updated_at = :existing");
    assert_eq!(
        names.unwrap().get("#updated_at").map(String::as_str),
        Some("u_at")
    );
    assert!(values.is_none_or(|values| values.is_empty()));
}

#[test]
fn given_raw_timestamp_assignments_when_stamped_then_only_set_targets_are_canonicalized() {
    let (expression, names, _) = apply(
        &entity_key(),
        "SET created_at = :created, updated_at = :updated REMOVE #legacy",
        names(&[("#legacy", "expires_at")]),
        UPDATED_AT_ONLY,
    )
    .unwrap();

    assert_eq!(
        expression,
        "SET c_at = :created, u_at = :updated REMOVE #legacy"
    );
    assert_eq!(
        names.unwrap().get("#legacy").map(String::as_str),
        Some("expires_at")
    );
}

#[test]
fn given_document_paths_when_resolved_then_each_placeholder_and_index_is_kept() {
    let placeholders = names(&[
        ("#root", "audit.entries"),
        ("#child", "value"),
        ("#matrix", "matrix"),
    ]);
    let placeholders = placeholders.as_ref();

    assert_eq!(
        resolve_update_attribute_name("#root[2].#child[0]", placeholders).unwrap(),
        "audit.entries[2].value[0]"
    );
    assert_eq!(
        resolve_update_attribute_name("payload.#matrix[2][1].items[0].#child", placeholders)
            .unwrap(),
        "payload.matrix[2][1].items[0].value"
    );
    assert_eq!(
        resolve_update_attribute_name("payload.items[3].value", None).unwrap(),
        "payload.items[3].value"
    );
    assert_eq!(
        resolve_update_attribute_name("#root.#entry[0]", placeholders)
            .unwrap_err()
            .to_string(),
        "update expression placeholder '#entry' was not found in expression_attribute_names"
    );
}

#[test]
fn given_puts_when_stamped_then_own_stamp_is_added_or_kept_and_a_foreign_one_fails() {
    let table = TableName::new("nt_a");
    let envelope = PutEnvelope {
        table: Some(&table),
        updated_at_ms: Some(5),
    };

    let mut fresh = item(&[
        ("pk", text("p")),
        ("sk", text("s")),
        ("c_at", AttributeValue::N("9".into())),
    ]);
    stamp_put(&mut fresh, envelope).unwrap();
    let fresh = fresh.to_attribute_map().unwrap();
    assert_eq!(fresh.get("_tn"), Some(&stamp("nt_a")));
    assert_eq!(fresh.get("u_at"), Some(&AttributeValue::N("9".into())));

    let stamped = item(&[
        ("pk", text("p")),
        ("u_at", AttributeValue::N("1".into())),
        ("_tn", stamp("nt_a")),
    ]);
    let mut replayed = stamped.clone();
    stamp_put(&mut replayed, envelope).unwrap();
    assert!(replayed.has_same_attributes(&stamped).unwrap());

    let mut foreign = item(&[("pk", text("p")), ("_tn", stamp("nt_b"))]);
    assert!(stamp_put(&mut foreign, envelope).is_err());
}
