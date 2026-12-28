use crate::{
    TimestampMillis,
    time_key::{descending_sort_key, parse_descending_sort_key, parse_sort_key, sort_key},
};

#[test]
fn given_instants_when_encoded_then_key_text_orders_like_time_and_round_trips() {
    let instants = [i64::MIN, -1_000, -1, 0, 1, 999, 1_700_000_000_000, i64::MAX]
        .map(TimestampMillis::from_timestamp);

    for pair in instants.windows(2) {
        assert!(sort_key(pair[0]) < sort_key(pair[1]));
        assert!(descending_sort_key(pair[0]) > descending_sort_key(pair[1]));
    }
    for instant in instants {
        assert_eq!(sort_key(instant).len(), 20);
        assert_eq!(descending_sort_key(instant).len(), 20);
        assert_eq!(parse_sort_key(&sort_key(instant)), Some(instant));
        assert_eq!(
            parse_descending_sort_key(&descending_sort_key(instant)),
            Some(instant)
        );
    }
}

#[test]
fn given_signed_extremes_when_encoded_then_key_text_is_exact() {
    let cases = [
        (i64::MIN, "00000000000000000000", "18446744073709551615"),
        (-1, "09223372036854775807", "09223372036854775808"),
        (0, "09223372036854775808", "09223372036854775807"),
        (i64::MAX, "18446744073709551615", "00000000000000000000"),
    ];
    for (millis, ascending, descending) in cases {
        let time = TimestampMillis::from_timestamp(millis);
        assert_eq!(sort_key(time), ascending);
        assert_eq!(descending_sort_key(time), descending);
    }
}

#[test]
fn given_malformed_key_text_when_parsed_then_none() {
    for key in [
        "",
        "123",
        "0000000000000000000a",
        "000000000000000000000",
        "99999999999999999999",
    ] {
        assert_eq!(parse_sort_key(key), None, "{key}");
    }
}
