use std::sync::Arc;

use storage_types::{AttributeValue, IndexerDeclaration, MaxIndexers, ProjectionType, WireItem};

use super::write::{PreparedGsiWrite, ProjectionChanges, decode_projection};

#[test]
fn given_ordered_indexers_when_gsi_is_written_then_only_projected_values_are_visible() {
    for projection in [ProjectionType::KeysOnly, ProjectionType::All] {
        let full = matches!(projection, ProjectionType::All);
        let (mut table, index) = crate::range_read::indexed_table(projection);
        Arc::make_mut(&mut table.info).max_indexers = MaxIndexers::try_from(3_u8).unwrap();
        let source = Arc::new(WireItem::dynamo_json(
            br#"{"pk":{"S":"p"},"gsi_pk":{"S":"g"},"extra":{"S":"x"}}"#.to_vec(),
        ));
        let declaration = IndexerDeclaration::try_new(
            vec!["missing".into(), "extra".into(), "pk".into()],
            table.max_indexers,
        )
        .unwrap();
        let puts =
            storage_backfill::PreparedGsiPut::try_new(&table, &source, &declaration).unwrap();
        let value = stored_projection(&table, puts.rows().next().unwrap());
        let backfill = storage_backfill::GsiProjectedRow::from_item(
            &table,
            &index.index_name,
            source.as_ref().clone(),
            declaration.names().to_vec(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(value, stored_projection(&table, &backfill));
        let stored = decode_projection(&table, &value).unwrap();
        assert_eq!(stored.indexers, declaration.names());
        assert_eq!(
            stored
                .item
                .select_attribute_values(&["missing", "extra", "pk"])
                .unwrap(),
            vec![
                None,
                full.then(|| AttributeValue::S("x".into())),
                Some(AttributeValue::S("p".into()))
            ]
        );
        Arc::make_mut(&mut table.info).max_indexers = MaxIndexers::ZERO;
        assert!(decode_projection(&table, &value).is_err());
    }
}

fn stored_projection(
    table: &storage_types::BoundTableInfo,
    row: &storage_backfill::GsiProjectedRow,
) -> Vec<u8> {
    let mut changes = ProjectionChanges::default();
    PreparedGsiWrite::try_new(table, &row.key, Some(row))
        .unwrap()
        .bind(table)
        .unwrap()
        .store(&mut changes);
    let crate::KvMutation::Put { value, .. } = changes.into_mutations().unwrap().pop().unwrap()
    else {
        panic!("expected a projection put");
    };
    value
}
