//! TTL lifecycle decisions, including policy identity across disabled periods.

use storage_types::{
    SemanticDecision, StorageError, StorageResult, TableName, TimeToLiveDescription,
    TimeToLiveSpecification, TimeToLiveStatus, TimestampMillis,
};

use super::{TtlConfigRecord, TtlMaintenanceCheckpoint};

/// Native adapters apply only the physical work selected by this transition.
pub enum TtlPolicyChange {
    Unchanged,
    Enable(TtlConfigRecord),
    Disable(TtlConfigRecord),
}

impl TtlPolicyChange {
    pub fn try_new(
        table: &TableName,
        specification: &TimeToLiveSpecification,
        existing: Option<&TtlConfigRecord>,
        now: TimestampMillis,
    ) -> StorageResult<SemanticDecision<Self>> {
        let attribute = specification.attribute_name.as_str();
        let length_bound = if attribute.is_empty() {
            Some("greater than or equal to 1")
        } else if attribute.chars().count() > 255 {
            Some("less than or equal to 255")
        } else {
            None
        };
        if let Some(bound) = length_bound {
            return Ok(SemanticDecision::Rejected(StorageError::validation(
                format!(
                    "1 validation error detected: Value '{attribute}' at \
                     'timeToLiveSpecification.attributeName' failed to satisfy constraint: Member \
                     must have length {bound}"
                ),
            )));
        }
        if let Some(config) = existing {
            if config.status != TimeToLiveStatus::Disabled && config.attribute_name != attribute {
                return Ok(SemanticDecision::Rejected(StorageError::validation(
                    format!(
                        "TimeToLive is active on a different AttributeName: current AttributeName \
                         is {}",
                        config.attribute_name
                    ),
                )));
            }
            // Each enable creates a new generation. Activation may update
            // updated_at. A disabled generation receives its final update in
            // disable_policy.
            let last_change = if config.status == TimeToLiveStatus::Disabled {
                config.updated_at
            } else {
                config.created_at
            };
            if now
                .timestamp_millis()
                .saturating_sub(last_change.timestamp_millis())
                < 3_600_000
            {
                return Ok(SemanticDecision::Rejected(StorageError::validation(
                    "Time to live has been modified multiple times within a fixed interval",
                )));
            }
        }
        if !specification.enabled {
            return Self::disable_policy(existing, now).map(SemanticDecision::Accepted);
        }
        match existing.map(|config| &config.status) {
            Some(TimeToLiveStatus::Enabling | TimeToLiveStatus::Disabling) => {
                return Ok(SemanticDecision::Rejected(StorageError::validation(
                    "Time to live configuration update in progress; retry later",
                )));
            }
            Some(TimeToLiveStatus::Enabled) => {
                return Ok(SemanticDecision::Accepted(Self::Unchanged));
            }
            _ => {}
        }
        let mut config = TtlConfigRecord::try_new_at(
            attribute.to_owned(),
            table,
            TimeToLiveStatus::Enabling,
            now,
        )?;
        if let Some(previous) = existing {
            config.policy_generation = previous.policy_generation.next()?;
        }
        Ok(SemanticDecision::Accepted(Self::Enable(config)))
    }

    fn disable_policy(
        existing: Option<&TtlConfigRecord>,
        now: TimestampMillis,
    ) -> StorageResult<Self> {
        let Some(existing) = existing else {
            return Ok(Self::Unchanged);
        };
        if existing.status == TimeToLiveStatus::Disabled {
            return Ok(Self::Unchanged);
        }
        let mut config = existing.clone();
        config.status = TimeToLiveStatus::Disabled;
        config.checkpoint = TtlMaintenanceCheckpoint::default();
        config.touch_at(now);
        config.validate()?;
        Ok(Self::Disable(config))
    }
}

impl TtlConfigRecord {
    /// Disabled records retain identity internally without advertising an
    /// active attribute.
    pub fn describe(config: Option<Self>) -> TimeToLiveDescription {
        match config.filter(|config| config.status != TimeToLiveStatus::Disabled) {
            Some(config) => TimeToLiveDescription {
                attribute_name: Some(config.attribute_name),
                time_to_live_status: config.status,
            },
            None => TimeToLiveDescription {
                attribute_name: None,
                time_to_live_status: TimeToLiveStatus::Disabled,
            },
        }
    }
}
