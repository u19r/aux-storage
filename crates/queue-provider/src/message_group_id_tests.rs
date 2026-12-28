use super::message_group_id::MessageGroupId;

#[test]
fn given_ascii_tenant_ids_when_checked_then_letters_digits_and_punctuation_are_preserved() {
    let punctuation = (b'!'..=b'~').map(char::from).collect::<String>();
    for value in ["tenant_1".to_owned(), punctuation, "x".repeat(128)] {
        let checked = MessageGroupId::try_from(value.clone()).unwrap();
        assert_eq!(&*checked, value);
        assert_eq!(
            serde_json::from_str::<MessageGroupId>(&serde_json::to_string(&checked).unwrap())
                .unwrap(),
            checked
        );
    }
}

#[test]
fn given_invalid_tenant_ids_when_checked_then_empty_unicode_whitespace_and_overlength_are_rejected()
{
    for value in [
        String::new(),
        "x".repeat(129),
        "café".to_owned(),
        "tenant 1".to_owned(),
        "tenant\n1".to_owned(),
        "tenant\u{7f}".to_owned(),
    ] {
        assert!(MessageGroupId::try_from(value.clone()).is_err());
        assert!(
            serde_json::from_str::<MessageGroupId>(&serde_json::to_string(&value).unwrap())
                .is_err()
        );
    }
}
