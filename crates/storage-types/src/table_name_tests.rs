use crate::TableName;

#[test]
fn sanitized_name_allows_alphanumeric() {
    let name = TableName::new("table123ABC");
    assert_eq!(name.sanitized_name(), "table123ABC");
}

#[test]
fn sanitized_name_allows_underscore() {
    let name = TableName::new("table_name_123");
    assert_eq!(name.sanitized_name(), "table_name_123");
}

#[test]
fn sanitized_name_allows_dot() {
    let name = TableName::new("table.name.123");
    assert_eq!(name.sanitized_name(), "table.name.123");
}

#[test]
fn sanitized_name_allows_hyphen() {
    let name = TableName::new("table-name-123");
    assert_eq!(name.sanitized_name(), "table-name-123");
}

#[test]
fn sanitized_name_removes_single_quote() {
    let name = TableName::new("table'name");
    assert_eq!(name.sanitized_name(), "tablename");
}

#[test]
fn sanitized_name_removes_double_quote() {
    let name = TableName::new("table\"name");
    assert_eq!(name.sanitized_name(), "tablename");
}

#[test]
fn sanitized_name_removes_semicolon() {
    let name = TableName::new("table;name");
    assert_eq!(name.sanitized_name(), "tablename");
}

#[test]
fn sanitized_name_removes_slash() {
    let name = TableName::new("table/name");
    assert_eq!(name.sanitized_name(), "tablename");
}

#[test]
fn sanitized_name_removes_spaces() {
    let name = TableName::new("table name 123");
    assert_eq!(name.sanitized_name(), "tablename123");
}

#[test]
fn sanitized_name_removes_special_characters() {
    let name = TableName::new("table@name#123$test%");
    assert_eq!(name.sanitized_name(), "tablename123test");
}

#[test]
fn sanitized_name_removes_unicode() {
    let name = TableName::new("table_name_日本語");
    assert_eq!(name.sanitized_name(), "table_name_");
}

#[test]
fn sanitized_name_mixed_valid_invalid() {
    let name = TableName::new("table-123_name.test';/");
    assert_eq!(name.sanitized_name(), "table-123_name.test");
}

#[test]
fn sanitized_name_all_valid_characters() {
    let name = TableName::new("abcXYZ012_.-");
    assert_eq!(name.sanitized_name(), "abcXYZ012_.-");
}

#[test]
fn sanitized_name_empty_after_filtering() {
    let name = TableName::new("';/@#$%");
    assert_eq!(name.sanitized_name(), "");
}

#[cfg(target_pointer_width = "64")]
#[test]
fn given_a_24_byte_name_when_constructed_cloned_and_parsed_then_it_stays_inline() {
    let key = std::hint::black_box("1BCDEFGHJKMNPQRSTVWXYZ0");
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "inline_table_name",
        file!(),
        line!(),
        None,
    );
    let name = TableName::new(&format_args!("t{key}"));
    let clone = name.clone();
    let parsed = TableName::try_from(clone.as_ref()).unwrap();
    let stats = guard.finish();
    assert_eq!(name.as_ref(), "t1BCDEFGHJKMNPQRSTVWXYZ0");
    assert_eq!(parsed, name);
    assert_eq!(size_of::<TableName>(), 24);
    assert_eq!(stats.allocation_count, 0);
}

#[test]
fn given_a_long_arn_when_serialized_then_the_full_name_and_catalog_name_round_trip() {
    let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/longer-than-twenty-four-bytes";
    let name = TableName::try_from(arn.to_owned()).unwrap();
    let json = serde_json::to_string(&name).unwrap();
    let decoded: TableName = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded.as_ref(), arn);
    assert_eq!(
        *decoded.catalog_name(),
        TableName::new("longer-than-twenty-four-bytes")
    );
    assert!(TableName::try_from("   ").is_err());
    assert!(TableName::try_from("   ".to_owned()).is_err());
}
