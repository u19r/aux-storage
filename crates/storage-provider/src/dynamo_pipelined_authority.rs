//! PERF-FDB-1: a warm operation observes the catalog version in the same
//! native wave as its first data read. The data is used only after that
//! version, or the stamps when the version moved, confirmed every candidate
//! binding (stale-incarnation rule, `crates/AGENTS.md`).

use std::future::Future;

use storage_types::{CatalogVersion, Exact, StorageResult, TableName};

use crate::{CatalogAttempt, CatalogStamp, ReadObservationResult, TableReadCandidate};

pub(crate) struct CatalogObservation<T> {
    pub version: Option<CatalogVersion>,
    pub stamps: Option<Exact<Option<CatalogStamp>>>,
    pub data: CatalogData<T>,
}

pub(crate) enum CatalogData<T> {
    Ready(StorageResult<T>),
    Read,
    Unconfirmed,
}

impl<T> CatalogObservation<T> {
    pub async fn read<Fut: Future<Output = StorageResult<T>>>(
        self,
        read: impl FnOnce() -> Fut,
        unconfirmed: impl FnOnce() -> StorageResult<T>,
    ) -> ReadObservationResult<T> {
        let result = match self.data {
            CatalogData::Ready(data) => data,
            CatalogData::Read => read().await,
            CatalogData::Unconfirmed => unconfirmed(),
        };
        ReadObservationResult {
            catalog_version: self.version,
            stamps: self.stamps,
            result,
        }
    }
}

/// Ask `attempt` to carry the catalog version in its next data wave. `false`
/// when a candidate is absent or has no cached version, when the candidates'
/// versions differ, or there are none, or when the engine does not pipeline
/// (every engine but FoundationDB): the caller keeps the version-first order.
pub(crate) fn begin_pipelined_authority<A: CatalogAttempt + ?Sized>(
    attempt: &mut A,
    candidate_versions: impl Iterator<Item = Option<CatalogVersion>>,
) -> StorageResult<bool> {
    let mut expected = None;
    for version in candidate_versions {
        let Some(version) = version else {
            return Ok(false);
        };
        if expected.is_some_and(|expected| expected != version) {
            return Ok(false);
        }
        expected = Some(version);
    }
    let Some(expected) = expected else {
        return Ok(false);
    };
    attempt.pipeline_catalog_version(expected)
}

/// Resolve the version and stamps before a cold read or after a pipelined read.
pub(crate) async fn observe_catalog_authority<'a, A, I, T>(
    attempt: &mut A,
    candidates: I,
    initial_data: Option<StorageResult<T>>,
) -> StorageResult<CatalogObservation<T>>
where
    A: CatalogAttempt + ?Sized,
    I: ExactSizeIterator<Item = (&'a TableName, Option<TableReadCandidate<'a>>)> + Clone + Send,
{
    let (version, data) = match initial_data {
        None => (attempt.read_catalog_version().await?, CatalogData::Read),
        Some(data) => match attempt.pipelined_catalog_version() {
            Some(version)
                if version.is_some()
                    && candidates.clone().all(|(_, candidate)| {
                        candidate.is_some_and(|candidate| candidate.catalog_version == version)
                    }) =>
            {
                // A failed data read has already settled the attempt.
                if data.is_ok() {
                    let names = candidates
                        .clone()
                        .map(|(name, _)| name)
                        .collect::<smallvec::SmallVec<[_; 1]>>();
                    attempt.protect_catalog_stamps(&names)?;
                }
                let stamps = Exact::try_new(
                    candidates.len(),
                    candidates
                        .map(|(_, candidate)| candidate.map(|candidate| candidate.stamp))
                        .collect(),
                )?;
                return Ok(CatalogObservation {
                    version,
                    stamps: Some(stamps),
                    data: CatalogData::Ready(data),
                });
            }
            // The native attempt discarded the raw data when the version moved.
            Some(version) => (version, CatalogData::Read),
            None if data.is_err() => {
                return Ok(CatalogObservation {
                    version: None,
                    stamps: None,
                    data: CatalogData::Ready(data),
                });
            }
            // No data wave carried the version (for example, an empty read).
            None => (
                attempt.read_catalog_version().await?,
                CatalogData::Ready(data),
            ),
        },
    };
    let stamps =
        crate::dynamo_catalog::observe_catalog_stamps(attempt, candidates.clone(), version).await?;
    let confirmed = candidates
        .zip(&stamps)
        .all(|((_, candidate), stamp)| candidate.map(|candidate| candidate.stamp) == *stamp);
    Ok(CatalogObservation {
        version,
        stamps: Some(stamps),
        data: if confirmed {
            data
        } else {
            CatalogData::Unconfirmed
        },
    })
}
