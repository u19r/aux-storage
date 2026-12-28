use super::deleted_subscription_count::*;

fn at_hour(hour: i64) -> storage_types::TimestampMillis {
    storage_types::TimestampMillis::from_timestamp(hour * 3_600_000)
}

#[test]
fn given_deleted_subscription_when_two_days_pass_then_read_expires_without_another_write() {
    let mut count = DeletedSubscriptionCount::default();
    count.record_deletion(at_hour(0)).unwrap();
    assert_eq!(count.count(at_hour(48)).unwrap(), 1);
    assert_eq!(count.count(at_hour(49)).unwrap(), 0);
}

#[test]
fn given_many_deletions_when_hours_advance_then_storage_stays_bounded_and_counts_accumulate() {
    let mut count = DeletedSubscriptionCount::default();
    for hour in 0..1_000 {
        count.record_deletion(at_hour(hour)).unwrap();
        count.record_deletion(at_hour(hour)).unwrap();
    }
    assert_eq!(count.count(at_hour(999)).unwrap(), 98);
    let stored = serde_json::to_value(&count).unwrap();
    assert_eq!(stored.as_object().unwrap().len(), 49);
    let restored: DeletedSubscriptionCount = serde_json::from_value(stored).unwrap();
    assert_eq!(restored, count);
}
