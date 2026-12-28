use std::time::Duration;

use super::ingress_models::parse_delay;

#[test]
fn send_delay_uses_checked_units() {
    assert_eq!(parse_delay("1s"), Some(Duration::from_secs(1)));
    assert_eq!(parse_delay("15ms"), Some(Duration::from_millis(15)));
    assert!(parse_delay("18446744073709551615h").is_none());
    assert!(parse_delay("-1s").is_none());
    assert!(parse_delay("garbage").is_none());
}
