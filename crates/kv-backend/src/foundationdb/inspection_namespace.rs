//! Inspection-only namespace reservations and conditional native removal.
//! A result file is evidence of ownership, never authority to clear a prefix.

use foundationdb::{FdbError, Transaction};
use serde::{Deserialize, Serialize};
use storage_types::{StorageError, StorageResult};

use super::{
    FoundationDbBackend,
    error::{commit_error, map_operation_error},
};
use crate::constants::INFRASTRUCTURE_FORMAT_KEY;

const INSPECTION_KEY: &[u8] = b"\x7fr/inspection";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InspectionProof {
    pub inspection_id: uuid::Uuid,
    pub result_directory: std::path::PathBuf,
    pub destination_config_sha256: String,
    pub manifest_sha256: String,
    pub destination_table: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct InspectionRecord {
    pub proof: InspectionProof,
    pub database_id: Option<[u8; 16]>,
    pub complete: bool,
}

pub struct InspectionObservation {
    pub record: Option<InspectionRecord>,
    pub database_id: Option<[u8; 16]>,
    pub reservation_only: bool,
}

impl InspectionObservation {
    /// The live marker owns the identity if a crash preceded local publication.
    /// A supplied local identity must still match it exactly.
    pub fn require_incomplete(
        &self,
        proof: &InspectionProof,
        expected_database_id: Option<[u8; 16]>,
    ) -> StorageResult<()> {
        let record = self.record.as_ref().ok_or_else(refusal)?;
        if record.proof != *proof
            || record.complete
            || self.database_id != record.database_id
            || expected_database_id.is_some_and(|id| Some(id) != record.database_id)
            || (record.database_id.is_none() && !self.reservation_only)
        {
            return Err(refusal());
        }
        Ok(())
    }
}

impl FoundationDbBackend {
    /// Reserve an actually empty prefix. The protected range read excludes a
    /// concurrent reservation or bootstrap before this transaction commits.
    pub async fn reserve_inspection(&self, proof: &InspectionProof) -> StorageResult<()> {
        let transaction = self.inspection_transaction()?;
        let end = self.inspection_end()?;
        let mut range = foundationdb::RangeOption::from((self.prefix.as_ref(), end.as_slice()));
        range.limit = Some(1);
        if !transaction
            .get_range(&range, 1, false)
            .await
            .map_err(map_operation_error)?
            .is_empty()
        {
            return Err(refusal());
        }
        let record = InspectionRecord {
            proof: proof.clone(),
            database_id: None,
            complete: false,
        };
        transaction.set(&self.inspection_key(), &encode_record(&record)?);
        self.commit_inspection(transaction).await
    }

    pub async fn observe_inspection(&self) -> StorageResult<InspectionObservation> {
        let transaction = self.inspection_transaction()?;
        self.read_inspection(&transaction).await
    }

    pub async fn bind_inspection_identity(
        &self,
        expected: &InspectionRecord,
        database_id: [u8; 16],
    ) -> StorageResult<()> {
        let transaction = self.inspection_transaction()?;
        let observed = self.read_inspection(&transaction).await?;
        if expected.complete
            || expected.database_id.is_some()
            || observed.record.as_ref() != Some(expected)
            || observed.database_id != Some(database_id)
        {
            return Err(refusal());
        }
        let record = InspectionRecord {
            database_id: Some(database_id),
            ..expected.clone()
        };
        transaction.set(&self.inspection_key(), &encode_record(&record)?);
        self.commit_inspection(transaction).await
    }

    /// Publish completion before the local progress file. A stale local file
    /// can therefore never turn a completed namespace into a discard target.
    pub async fn complete_inspection(&self, expected: &InspectionRecord) -> StorageResult<()> {
        let transaction = self.inspection_transaction()?;
        let observed = self.read_inspection(&transaction).await?;
        if expected.complete
            || expected.database_id.is_none()
            || observed.record.as_ref() != Some(expected)
            || observed.database_id != expected.database_id
        {
            return Err(refusal());
        }
        let record = InspectionRecord {
            complete: true,
            ..expected.clone()
        };
        transaction.set(&self.inspection_key(), &encode_record(&record)?);
        self.commit_inspection(transaction).await
    }

    /// Compare the incomplete reservation and identity in the same native
    /// transaction as the bounded range clear. This is not a general clear API.
    /// Callers must hold the result lock and retain offline isolation.
    pub async fn discard_inspection(
        &self,
        proof: &InspectionProof,
        expected_database_id: Option<[u8; 16]>,
    ) -> StorageResult<()> {
        let transaction = self.inspection_transaction()?;
        let observed = self.read_inspection(&transaction).await?;
        observed.require_incomplete(proof, expected_database_id)?;
        transaction.clear_range(&self.prefix, &self.inspection_end()?);
        self.commit_inspection(transaction).await
    }

    fn inspection_transaction(&self) -> StorageResult<Transaction> {
        // Empty/unbounded prefixes are never inspection destinations.
        self.inspection_end()?;
        let transaction = self.database.create_trx().map_err(map_operation_error)?;
        transaction
            .set_option(foundationdb::options::TransactionOption::Timeout(10_000))
            .map_err(map_operation_error)?;
        Ok(transaction)
    }

    fn inspection_end(&self) -> StorageResult<Vec<u8>> {
        if !self.inspection_prefix_is_explicit {
            return Err(refusal());
        }
        crate::range::prefix_upper_bound(&self.prefix).ok_or_else(refusal)
    }

    fn inspection_key(&self) -> Vec<u8> {
        [self.prefix.as_ref(), INSPECTION_KEY].concat()
    }

    async fn read_inspection(
        &self,
        transaction: &Transaction,
    ) -> StorageResult<InspectionObservation> {
        let key = self.inspection_key();
        let identity_key = [self.prefix.as_ref(), INFRASTRUCTURE_FORMAT_KEY].concat();
        let (record, identity) = futures::try_join!(
            transaction.get(&key, false),
            transaction.get(&identity_key, false),
        )
        .map_err(map_operation_error)?;
        let record = record
            .map(|bytes| serde_json::from_slice::<InspectionRecord>(&bytes).map_err(|_| refusal()))
            .transpose()?;
        let database_id = identity
            .map(|bytes| {
                let value = crate::value_layout::decode_unchunked_value(&bytes, bytes.len())?;
                crate::infrastructure::layout::decode_identity(value)
            })
            .transpose()?;
        let reservation_only = if database_id.is_none() && record.is_some() {
            let end = self.inspection_end()?;
            let mut range = foundationdb::RangeOption::from((self.prefix.as_ref(), end.as_slice()));
            range.limit = Some(2);
            let rows = transaction
                .get_range(&range, 1, false)
                .await
                .map_err(map_operation_error)?;
            rows.len() == 1 && rows[0].key() == key.as_slice()
        } else {
            false
        };
        Ok(InspectionObservation {
            record,
            database_id,
            reservation_only,
        })
    }

    async fn commit_inspection(&self, transaction: Transaction) -> StorageResult<()> {
        // Never use Database::run/on_error here: unknown commit outcomes must
        // reach the operator without replaying a range clear.
        let settled = transaction.commit().await.map_err(FdbError::from);
        #[cfg(feature = "fault-injection")]
        let settled = match self
            .fault_probe
            .as_deref()
            .and_then(crate::KvFaultProbe::replace_commit_answer)
        {
            Some(code) => settled.and(Err(FdbError::from_code(code))),
            None => settled,
        };
        settled.map(|_| ()).map_err(|error| {
            storage_common::native_outcome::classify_commit(true, commit_error(error))
        })
    }
}

fn encode_record(record: &InspectionRecord) -> StorageResult<Vec<u8>> {
    serde_json::to_vec(record).map_err(|_| refusal())
}

fn refusal() -> StorageError {
    StorageError::internal("inspection namespace state does not authorize this operation")
}
