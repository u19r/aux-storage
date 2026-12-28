use scheduled_bg_jobs::store::{Check, Mutation};
use storage_provider::job_store::{AtomicCommit, JobCommitError};

use super::{data_key, data_keys, point_allowance};
use crate::{KvAttempt, KvMutation, ReadProtection};

pub(super) struct KvJobCommit<'a, A> {
    pub(super) attempt: &'a mut A,
}

impl<A: KvAttempt> AtomicCommit for KvJobCommit<'_, A> {
    type Error = JobCommitError;

    async fn load_check_values(
        &mut self,
        checks: &[Check],
    ) -> Result<Vec<Option<Vec<u8>>>, Self::Error> {
        let keys = data_keys(checks.iter().map(|check| check.key().as_bytes()))?;
        let values = self
            .attempt
            .get_batch_admitted(
                keys,
                ReadProtection::Conflict,
                point_allowance(checks.len())?,
            )
            .await?;
        Ok(values)
    }

    async fn store_mutations(&mut self, mutations: &[Mutation]) -> Result<(), Self::Error> {
        let mut changes = storage_types::try_vec_with_capacity(mutations.len())?;
        for mutation in mutations {
            changes.push(match mutation {
                Mutation::Put(key, bytes) => {
                    let mut value = storage_types::try_vec_with_capacity(bytes.len())?;
                    value.extend_from_slice(bytes);
                    KvMutation::Put {
                        key: data_key(key.as_bytes())?,
                        value,
                    }
                }
                Mutation::Delete(key) => KvMutation::Delete {
                    key: data_key(key.as_bytes())?,
                },
                Mutation::ClearEffectReceipts(group) => KvMutation::ClearPhysicalRange {
                    begin: data_key(group.prefix().as_bytes())?,
                    end: data_key(group.end().as_bytes())?,
                },
            });
        }
        if !changes.is_empty() {
            self.attempt.stage(changes)?;
        }
        Ok(())
    }
}
