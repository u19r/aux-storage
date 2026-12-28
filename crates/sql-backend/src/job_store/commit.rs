use scheduled_bg_jobs::store::{Check, Mutation};
use storage_provider::job_store::{AtomicCommit, JobCommitError};
use storage_types::StorageError;

use super::store::decode_many;
use crate::{
    ReadProtection, SqlAttempt, SqlEngine,
    constants::SCHEDULED_JOB_POINT_READ_BYTES as POINT_READ_BYTES,
};

pub(super) struct SqlJobCommit<'a, A> {
    pub(super) attempt: &'a mut A,
    pub(super) engine: SqlEngine,
}

impl<A: SqlAttempt> AtomicCommit for SqlJobCommit<'_, A> {
    type Error = JobCommitError;

    async fn load_check_values(
        &mut self,
        checks: &[Check],
    ) -> Result<Vec<Option<Vec<u8>>>, Self::Error> {
        let max_bytes = POINT_READ_BYTES
            .get()
            .checked_mul(checks.len())
            .and_then(std::num::NonZeroUsize::new)
            .ok_or_else(|| StorageError::internal("scheduled job check byte limit overflowed"))?;
        let page = self
            .attempt
            .query(
                super::sql_statements::points(self.engine, checks.iter().map(Check::key))?,
                ReadProtection::Conflict,
                max_bytes,
            )
            .await?;
        let values = decode_many(page, checks, Check::key, |value: &Vec<u8>| {
            super::sql_statements::copy_blob(value)
        })?;
        Ok(values)
    }

    async fn store_mutations(&mut self, mutations: &[Mutation]) -> Result<(), Self::Error> {
        let mut statements = storage_types::try_vec_with_capacity(mutations.len())?;
        for mutation in mutations {
            statements.push(match mutation {
                Mutation::Put(key, value) => {
                    super::sql_statements::put(self.engine, key.as_bytes(), value)?
                }
                Mutation::Delete(key) => {
                    super::sql_statements::delete(self.engine, key.as_bytes())?
                }
                Mutation::ClearEffectReceipts(group) => super::sql_statements::delete_range(
                    self.engine,
                    group.prefix().as_bytes(),
                    group.end().as_bytes(),
                )?,
            });
        }
        if !statements.is_empty() {
            self.attempt.execute_batch(statements).await?;
        }
        Ok(())
    }
}
