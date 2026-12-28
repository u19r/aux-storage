use std::sync::Arc;

use bytes::Bytes;
use storage_types::{
    AttemptPlan, AttemptTry,
    ReadProtection::{Conflict, Snapshot},
};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep},
};
use crate::{
    constants::CATALOG_WRITE,
    errors::{CodecError, ExecutionError},
    execution_port::{ExecutionKey, ExecutionPort, ExecutionRead, ExecutionWrite, WaveObservation},
    namespace::NamespaceId,
    rules::{ConcurrencyRule, normalize_pattern, validate_pattern},
};

struct ChangeRule(NamespaceId, String, Option<u32>);

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn list_rules(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<ConcurrencyRule>, ExecutionError> {
        let (rows, _) = self
            .read_at(
                storage_types::ReadVersionPolicy::Fresh,
                vec![
                    ExecutionRead::Record(ExecutionKey::Namespace(namespace), Snapshot),
                    ExecutionRead::Rules(namespace, Snapshot),
                ],
            )
            .await?;
        let [namespace, rules] = rows.groups()?;
        super::namespaces::active(namespace)?;
        rules
            .into_iter()
            .map(|bytes| {
                if bytes.len() < 5 {
                    return Err(CodecError::Invalid.into());
                }
                let capacity =
                    u32::from_be_bytes(bytes[..4].try_into().map_err(|_| CodecError::Invalid)?);
                let pattern = std::str::from_utf8(&bytes[4..])
                    .map_err(|_| CodecError::Invalid)?
                    .to_owned();
                validate_pattern(&pattern).map_err(|_| CodecError::Invalid)?;
                Ok(ConcurrencyRule { pattern, capacity })
            })
            .collect()
    }

    pub async fn put_rule(
        &self,
        namespace: NamespaceId,
        rule: ConcurrencyRule,
    ) -> Result<(), ExecutionError> {
        if rule.capacity == 0 {
            return Err(crate::errors::InvalidRequest::Body.into());
        }
        let pattern = normalize_pattern(&rule.pattern)?;
        self.commit_plan(Arc::new(ChangeRule(
            namespace,
            pattern,
            Some(rule.capacity),
        )))
        .await
        .map(|_| ())
    }

    pub async fn delete_rule(
        &self,
        namespace: NamespaceId,
        pattern: String,
    ) -> Result<(), ExecutionError> {
        let pattern = normalize_pattern(&pattern)?;
        self.commit_plan(Arc::new(ChangeRule(namespace, pattern, None)))
            .await
            .map(|_| ())
    }
}

impl DecisionPlan for ChangeRule {
    type Output = ();
    type Pending = ();
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;
    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(ExecutionKey::Namespace(self.0), Conflict),
            ExecutionRead::Rules(self.0, Conflict),
        ]
    }
    fn decide(&self, observed: WaveObservation) -> Result<DecisionStep<(), ()>, ExecutionError> {
        let [namespace, rules] = observed.groups()?;
        super::namespaces::active(namespace)?;
        if self.2.is_some()
            && rules.len() >= crate::constants::MAX_RULES_PER_NAMESPACE as usize
            && !rules
                .iter()
                .any(|bytes| bytes.get(4..) == Some(self.1.as_bytes()))
        {
            return Err(crate::errors::InvalidRequest::CatalogLimit.into());
        }
        let key = ExecutionKey::Rule(self.0, self.1.clone());
        let write = match self.2 {
            Some(capacity) => {
                let mut bytes = capacity.to_be_bytes().to_vec();
                bytes.extend_from_slice(self.1.as_bytes());
                ExecutionWrite::Put(key, Bytes::from(bytes))
            }
            None => ExecutionWrite::Delete(key),
        };
        Ok(DecisionStep::Done(Decision {
            value: (),
            writes: vec![write],
        }))
    }
}
