use storage_types::{
    AttributeValue, IndexKey, IndexKeyValues, IndexName, ItemKey, TableKey, TableName,
};

use super::key_layout::{index_key, primary_key};

fn key(partition: &str, sort: &str, base: &str) -> ItemKey {
    IndexKey {
        table_name: TableName::new("tuple"),
        index_id: IndexName::new("by_tuple"),
        values: IndexKeyValues::try_new(
            vec![AttributeValue::S(partition.into())],
            vec![AttributeValue::N(sort.into())],
        )
        .unwrap(),
        table_key: TableKey::new(
            TableName::new("tuple"),
            AttributeValue::S(base.into()),
            None,
        ),
    }
    .into()
}

#[test]
fn given_scalar_rows_when_ordered_then_sql_retains_partition_numeric_sort_and_base_ties() {
    let logical = [
        key("a", "-10", "a"),
        key("a", "-2", "a"),
        key("a", "0", "a"),
        key("a", "2", "a"),
        key("a", "2", "b"),
        key("a", "10", "a"),
        key("a\0", "0", "a"),
        key("b", "-100", "a"),
    ];
    let encoded = logical
        .iter()
        .map(|key| index_key(key).unwrap())
        .collect::<Vec<_>>();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(encoded.iter().enumerate().all(|(i, key)| {
        encoded
            .iter()
            .enumerate()
            .all(|(j, other)| i == j || !other.starts_with(key))
    }));
}

#[test]
fn given_maximum_per_attribute_tuple_when_encoded_then_full_key_fits_declared_depth() {
    let base = TableKey::new(
        TableName::new("tuple"),
        AttributeValue::S("p".repeat(2048)),
        Some(AttributeValue::S("s".repeat(1024))),
    );
    let key: ItemKey = IndexKey {
        table_name: TableName::new("tuple"),
        index_id: IndexName::new("by_tuple"),
        values: IndexKeyValues::try_new(
            vec![AttributeValue::S("p".repeat(2048)); 4],
            vec![AttributeValue::S("s".repeat(1024)); 4],
        )
        .unwrap(),
        table_key: base.clone(),
    }
    .into();
    let complete = index_key(&key).unwrap();
    assert!(complete.len() > 16 * 1024);
    assert!(complete.len() <= super::models::MAX_KEY_BYTES);
    assert!(primary_key(&base).unwrap().len() > 3072);
}
