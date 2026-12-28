use storage_types::IndexName;

use super::tables::*;

#[test]
fn given_sys_namespaces_table_when_requested_then_gsi1_is_keyed_by_g1p_and_g1s() {
    let request = sys_namespaces_table_request(Tables::sys_namespaces()).expect("request");
    let gsi1 = request
        .global_secondary_indexes
        .expect("indexes")
        .into_iter()
        .find(|index| index.index_name == IndexName::new("gsi1"))
        .expect("gsi1");
    let key = gsi1
        .key_schema
        .iter()
        .map(|element| element.attribute_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(key, ["g1p", "g1s"]);
}

#[cfg(target_pointer_width = "64")]
#[test]
fn given_a_namespace_when_selecting_its_table_then_the_name_stays_inline() {
    use storage_types::{TableName, TableNamespace};

    let namespace = TableNamespace::parse_str("ns_1BCDEFGHJKMNPQRSTVWXYZ0").unwrap();
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "namespace_table_name",
        file!(),
        line!(),
        None,
    );
    let table = Tables::namespace(&namespace);
    let stats = guard.finish();
    assert_eq!(table.as_ref(), "n1BCDEFGHJKMNPQRSTVWXYZ0");
    assert_eq!(stats.allocation_count, 0);
    assert_eq!(Tables::parse_namespace_table_name(&table), Some(namespace));
    let tenant = TableName::new("t1BCDEFGHJKMNPQRSTVWXYZ0");
    assert_eq!(Tables::parse_namespace_table_name(&tenant), None);
}
