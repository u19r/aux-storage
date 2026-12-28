use storage_types::{TableName, TimeToLiveSpecification, TimeToLiveStatus, TimestampMillis};

use super::{TtlConfigRecord, TtlPolicyChange, TtlPolicyGeneration, ttl_tracking_enabled};

fn change(enabled: bool, existing: Option<&TtlConfigRecord>) -> TtlPolicyChange {
    TtlPolicyChange::try_new(
        &TableName::new("policy"),
        &TimeToLiveSpecification {
            attribute_name: "ttl".into(),
            enabled,
        },
        existing,
        existing.map_or(TimestampMillis::from_timestamp(1000), |config| {
            config.updated_at + 3_600_000
        }),
    )
    .unwrap()
    .into_result()
    .unwrap()
}

#[test]
fn given_policy_epoch_when_disabled_and_reenabled_then_replacement_has_new_identity() {
    let TtlPolicyChange::Enable(mut current) = change(true, None) else {
        panic!("enable");
    };
    for epoch in 1..=3 {
        assert_eq!(u64::from(current.policy_generation), epoch);
        current.status = TimeToLiveStatus::Enabled;
        assert!(matches!(
            change(true, Some(&current)),
            TtlPolicyChange::Unchanged
        ));
        let TtlPolicyChange::Disable(disabled) = change(false, Some(&current)) else {
            panic!("disable");
        };
        assert!(!ttl_tracking_enabled(Some(&disabled)));
        assert_eq!(u64::from(disabled.policy_generation), epoch);
        assert!(
            TtlConfigRecord::describe(Some(disabled.clone()))
                .attribute_name
                .is_none()
        );
        assert!(matches!(
            change(false, Some(&disabled)),
            TtlPolicyChange::Unchanged
        ));
        let bytes = storage_types::storage_serde::to_bytes(&disabled).unwrap();
        let reopened = storage_types::storage_serde::from_bytes(&bytes).unwrap();
        let TtlPolicyChange::Enable(replacement) = change(true, Some(&reopened)) else {
            panic!("replacement");
        };
        assert!(replacement.policy_generation != current.policy_generation);
        current = replacement;
    }
}

#[test]
fn given_exhausted_policy_epoch_when_reenabled_then_transition_fails_closed() {
    let TtlPolicyChange::Enable(config) = change(true, None) else {
        panic!("enable");
    };
    let TtlPolicyChange::Disable(mut disabled) = change(false, Some(&config)) else {
        panic!("disable");
    };
    disabled.policy_generation = TtlPolicyGeneration::try_from(u64::MAX).unwrap();
    assert!(
        TtlPolicyChange::try_new(
            &TableName::new("policy"),
            &TimeToLiveSpecification {
                attribute_name: "ttl".into(),
                enabled: true
            },
            Some(&disabled),
            disabled.updated_at + 3_600_000
        )
        .is_err()
    );
}

#[test]
fn given_enabling_policy_when_fill_activates_then_policy_becomes_enabled() {
    let TtlPolicyChange::Enable(config) = change(true, None) else {
        panic!("enable");
    };
    let index = config.gsi_name.clone();
    let activation = config
        .activate_for_index(
            TableName::new("policy"),
            &index,
            TimestampMillis::from_timestamp(2000),
        )
        .unwrap();
    assert_eq!(activation.expected.status, TimeToLiveStatus::Enabling);
    assert_eq!(activation.activated.status, TimeToLiveStatus::Enabled);
    assert_eq!(
        activation.activated.updated_at,
        TimestampMillis::from_timestamp(2000)
    );
    assert!(
        activation
            .activated
            .activate_for_index(
                TableName::new("policy"),
                &index,
                TimestampMillis::from_timestamp(3000)
            )
            .is_err()
    );
}

#[test]
fn given_maintenance_after_enable_when_policy_changes_at_hour_boundary_then_policy_time_controls_admission()
 {
    let table = TableName::new("policy");
    let TtlPolicyChange::Enable(mut config) = change(true, None) else {
        panic!("enable");
    };
    config.status = TimeToLiveStatus::Enabled;
    config.updated_at = config.created_at + 1_800_000;
    config.checkpoint.revision = config.checkpoint.revision.checked_next().unwrap();
    config.checkpoint.cursor = Some(super::TtlMaintenanceCursor::try_from("saved-page").unwrap());
    let original = storage_types::storage_serde::to_bytes(&config).unwrap();
    for (attribute, enabled, expected) in [
        (
            "ttl",
            true,
            "Time to live has been modified multiple times within a fixed interval",
        ),
        (
            "ttl",
            false,
            "Time to live has been modified multiple times within a fixed interval",
        ),
        (
            "other",
            false,
            "TimeToLive is active on a different AttributeName: current AttributeName is ttl",
        ),
    ] {
        let result = TtlPolicyChange::try_new(
            &table,
            &TimeToLiveSpecification {
                attribute_name: attribute.into(),
                enabled,
            },
            Some(&config),
            config.created_at + 3_599_999,
        )
        .unwrap()
        .into_result();
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("policy change before boundary must fail"),
        };
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(
            storage_types::storage_serde::to_bytes(&config).unwrap(),
            original
        );
    }
    for enabled in [true, false] {
        let result = TtlPolicyChange::try_new(
            &table,
            &TimeToLiveSpecification {
                attribute_name: "ttl".into(),
                enabled,
            },
            Some(&config),
            config.created_at + 3_600_000,
        )
        .unwrap()
        .into_result()
        .unwrap();
        if enabled {
            assert!(matches!(result, TtlPolicyChange::Unchanged));
        } else {
            let TtlPolicyChange::Disable(disabled) = result else {
                panic!("disable");
            };
            assert_eq!(disabled.created_at, config.created_at);
            assert_eq!(disabled.updated_at, config.created_at + 3_600_000);
            assert!(disabled.checkpoint.cursor.is_none());
        }
    }
}

#[test]
fn given_disabled_policy_when_reenabled_at_hour_boundary_then_disable_time_controls_admission() {
    let TtlPolicyChange::Enable(config) = change(true, None) else {
        panic!("enable");
    };
    let TtlPolicyChange::Disable(disabled) = change(false, Some(&config)) else {
        panic!("disable");
    };
    for elapsed in [3_599_999, 3_600_000] {
        let result = TtlPolicyChange::try_new(
            &TableName::new("policy"),
            &TimeToLiveSpecification {
                attribute_name: "replacement".into(),
                enabled: true,
            },
            Some(&disabled),
            disabled.updated_at + elapsed,
        )
        .unwrap()
        .into_result();
        if elapsed < 3_600_000 {
            assert!(result.is_err());
        } else {
            let TtlPolicyChange::Enable(replacement) = result.unwrap() else {
                panic!("enable replacement");
            };
            assert_eq!(replacement.attribute_name, "replacement");
            assert!(replacement.policy_generation != disabled.policy_generation);
        }
    }
}
