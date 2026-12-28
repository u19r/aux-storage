use storage_types::{AttributeValue, IndexName, ItemKey, TableKey, TableName};

use super::key_layout::*;

#[test]
fn given_gsi_table_families_when_encoded_then_each_has_the_table_first_bytes() {
    let table = [0x18, 1, 2, 3, 4];
    assert_eq!(
        entry_key(0x0102_0304, 7, b"x").unwrap(),
        [&table[..], b"g", &[0, 7], b"x"].concat()
    );
    assert_eq!(
        gsi_build_key(0x0102_0304, 7).unwrap(),
        [&table[..], b"b", &[0, 7]].concat()
    );
    assert_eq!(
        gsi_name_lock_key(0x0102_0304, &IndexName::new("ix")).unwrap(),
        [&table[..], b"B", b"ix"].concat()
    );
    // The runnable index stays a global index of table ids.
    assert_eq!(gsi_runnable_key(0x0102_0304, 7), [b'f', 1, 2, 3, 4, 0, 7]);
}

#[test]
fn given_a_partition_probe_when_sort_values_tie_then_all_base_keys_at_the_bound_match() {
    let table = TableName::new("items");
    let index = IndexName::new("by-group");
    let text = |s: &str| AttributeValue::S(s.to_owned());
    let bounds = |upper: Option<&str>| {
        let probe = ProjectionPartitionProbe::try_new(1, 2, &["a".into()], upper).unwrap();
        let (begin, end) = probe.bounds().unwrap();
        (begin.to_vec(), end.to_vec())
    };
    let physical = |partition: &str, sort: &str, id: &str| {
        let key = ItemKey::index_key(
            table.clone(),
            index.clone(),
            text(partition),
            Some(text(sort)),
            TableKey::new(table.clone(), text(id), None),
        );
        ordered_projection_key(1, 2, &key).unwrap()
    };
    let (begin, end) = bounds(Some("due"));
    let through_due = begin..end;
    assert!(through_due.contains(&physical("a", "d", "early")));
    assert!(through_due.contains(&physical("a", "due", "first")));
    assert!(through_due.contains(&physical("a", "due", "last")));
    assert!(!through_due.contains(&physical("a", "due-more", "future")));
    assert!(!through_due.contains(&physical("other", "due", "first")));

    let (begin, end) = bounds(None);
    let entire_partition = begin..end;
    assert!(entire_partition.contains(&physical("a", "due-more", "future")));
    assert!(!entire_partition.contains(&physical("other", "due", "first")));
}

#[test]
fn given_interleaved_partition_keys_when_seeking_then_only_matching_input_bits_are_set() {
    let names: Vec<_> = (0..64).map(|n| format!("group-{n}\0é")).collect();
    let table = TableName::new("items");
    let index = IndexName::new("by-group");
    let text = |s: &str| AttributeValue::S(s.to_owned());
    let mut keys = Vec::new();
    let mut expected = 0;
    let mut all = 0;
    for (position, name) in names.iter().enumerate() {
        if position.is_multiple_of(4) {
            continue;
        }
        let sort = match position % 4 {
            1 => "due",
            2 => "due\0x",
            _ => "due\0",
        };
        let key = ItemKey::index_key(
            table.clone(),
            index.clone(),
            text(name),
            Some(text(sort)),
            TableKey::new(table.clone(), text("id"), None),
        );
        keys.push(ordered_projection_key(1, 2, &key).unwrap());
        all |= 1_u64 << position;
        if sort <= "due\0" {
            expected |= 1_u64 << position;
        }
    }
    keys.sort_unstable();
    for (upper, bits) in [(Some("due\0"), expected), (None, all)] {
        let mut probe = ProjectionPartitionProbe::try_new(1, 2, &names, upper).unwrap();
        let mut actual = 0;
        let mut seeks = 0;
        while let Some((begin, end)) = probe.bounds() {
            seeks += 1;
            assert!(seeks <= names.len());
            let Some(key) = keys
                .iter()
                .find(|key| (begin..end).contains(&key.as_slice()))
            else {
                break;
            };
            actual |= probe.consume_first_key(key).unwrap();
        }
        assert_eq!(actual, bits);
    }
}
