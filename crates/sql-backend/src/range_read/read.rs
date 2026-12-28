//! One SQL range lowerer for SQLite, Turso, and Postgres.

use storage_provider::{
    BoundRangeReadPage, BoundRangeReadPlan, PrimaryStateRow, PrimaryStateScan,
    PrimaryStateScanAttempt, RangeReadItem, RangeReadPage,
};
use storage_types::{BoundTableInfo, StorageResult};

use super::{
    decode::{RangeDecode, decode_range_rows},
    projection::{PrimaryState, PublicImage, RangeProjection},
    sql_statements::{GsiRowShape, RangeStatementInput, ordered_columns, range_statement},
};
use crate::{
    SqlAttempt, SqlLayout,
    catalog::SqlCatalogAttempt,
    constants::{RANGE_PAGE_READ_BYTES, TERMINAL_RANGE_READ_BYTES},
};

impl<A: SqlAttempt, L: SqlLayout> PrimaryStateScanAttempt for SqlCatalogAttempt<'_, A, L> {
    async fn scan_primary_state(
        &mut self,
        scan: &PrimaryStateScan,
    ) -> StorageResult<RangeReadPage<PrimaryStateRow>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let bound = scan.bind()?;
            let page = scan.page(&bound)?;
            catalog
                .read_projected_range::<PrimaryState>(scan.table(), &bound, &page, None)
                .await
        })
    }
}

impl<A: SqlAttempt, L: SqlLayout> SqlCatalogAttempt<'_, A, L> {
    pub(crate) async fn statistics_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> StorageResult<storage_provider::table_statistics::StatisticsPage> {
        let gsi = bound
            .index
            .as_ref()
            .map(|index| GsiRowShape::for_index(table, index, self.has_table_stamps));
        // INCLUDE needs the selected attributes. KEYS_ONLY is already covered
        // by the regular key projection. ALL shares the base item's stored
        // length.
        if (self.engine.engine() == crate::SqlEngine::Postgres
            && bound.index.is_none()
            && page.condition.is_none())
            || super::ordered_projection::uses_ordered_projection(table, bound)
            || matches!(&gsi, Some(shape) if !matches!(shape, GsiRowShape::All))
        {
            let result = self
                .read_projected_range::<PublicImage>(table, bound, page, None)
                .await?;
            return Ok(storage_provider::table_statistics::StatisticsPage {
                count: result.progress.evaluated_count,
                bytes: result.progress.evaluated_bytes,
                after: result.continuation,
            });
        }
        let columns = ordered_columns(table, bound)?;
        let input = RangeStatementInput {
            table,
            bound,
            page,
            columns: &columns,
            gsi: gsi.as_ref(),
        };
        let statement =
            super::sql_statements::select_range(self.engine, &input, &["__aux_evaluated_bytes"])?;
        let result = self
            .attempt
            .query(
                statement,
                crate::ReadProtection::Snapshot,
                RANGE_PAGE_READ_BYTES,
            )
            .await?;
        let rows = &result.rows[..result.rows.len().min(page.budget.max_items as usize)];
        let mut bytes = 0u64;
        for row in rows {
            let crate::SqlValue::Integer(size) =
                row.value(crate::ColumnIndex::new(columns.len()))?
            else {
                return Err(storage_types::StorageError::internal(
                    "invalid stored logical size",
                ));
            };
            bytes += u64::from(storage_types::LogicalItemSize::try_from(*size)?);
        }
        let after = if result.more || rows.len() < result.rows.len() {
            let last = rows.last().ok_or_else(|| {
                storage_types::StorageError::internal("statistics scan failed to advance")
            })?;
            Some(
                super::decode::decode_row_key(self.engine, &input, last)?
                    .0
                    .next_page_token()?,
            )
        } else {
            None
        };
        Ok(storage_provider::table_statistics::StatisticsPage {
            count: rows.len() as u32,
            bytes,
            after,
        })
    }

    pub(crate) async fn read_combined_range(
        &mut self,
        candidate: storage_provider::TableReadCandidate<'_>,
        range: Option<(&BoundRangeReadPlan<'_>, &BoundRangeReadPage<'_>)>,
    ) -> StorageResult<storage_provider::ReadObservationResult<Option<RangeReadPage<RangeReadItem>>>>
    {
        let names = [&candidate.table.info.table_name];
        let mut statements = vec![(
            crate::catalog::terminal_catalog_statement(self.engine, &names),
            crate::ReadProtection::Snapshot,
        )];
        if let Some((bound, page)) = range {
            let statement =
                if super::ordered_projection::uses_ordered_projection(candidate.table, bound) {
                    crate::ordered_index::projection_range_statement(
                        self.engine,
                        candidate.table,
                        bound,
                        page,
                    )?
                } else {
                    let columns = ordered_columns(candidate.table, bound)?;
                    let gsi = bound.index.as_ref().map(|index| {
                        GsiRowShape::for_index(candidate.table, index, self.has_table_stamps)
                    });
                    let input = RangeStatementInput {
                        table: candidate.table,
                        bound,
                        page,
                        columns: &columns,
                        gsi: gsi.as_ref(),
                    };
                    if self.engine.engine() == crate::SqlEngine::Postgres
                        && bound.index.is_none()
                        && page.condition.is_none()
                    {
                        super::sql_statements::primary_scan_statement::<PublicImage>(
                            self.engine,
                            &input,
                            crate::ReadProtection::Snapshot,
                        )?
                    } else {
                        range_statement::<PublicImage>(self.engine, &input)?
                    }
                };
            let guarded = crate::item_observation::guard_observation_statement(
                self.engine,
                statement,
                &[(names[0], Some(candidate))],
            )?;
            statements.push((guarded, crate::ReadProtection::Snapshot));
        }
        // The first range page and COMMIT share one wave. A page that needs
        // more physical rows ends early with a continuation key.
        let observation = statements.remove(0).0;
        let observed = self
            .attempt
            .finish_read_batch(observation, statements, TERMINAL_RANGE_READ_BYTES)
            .await?;
        let stamps = observed
            .observation
            .map(|page| crate::catalog::decode_terminal_catalog(&names, page))
            .transpose()?;
        let matches = stamps
            .as_ref()
            .is_some_and(|stamps| *stamps == [Some(candidate.stamp)]);
        let result = match observed.reads {
            Err(failure) => Err(if range.is_some() && failure.statement_index == 1 {
                failure.error
            } else {
                failure.outside_candidates()
            }),
            Ok(pages) => {
                if matches {
                    match range {
                        Some((bound, page)) => self
                            .read_projected_range::<PublicImage>(
                                candidate.table,
                                bound,
                                page,
                                pages.into_single(),
                            )
                            .await
                            .map(Some),
                        None => Ok(None),
                    }
                } else {
                    Ok(None)
                }
            }
        };
        Ok(storage_provider::ReadObservationResult {
            catalog_version: None,
            stamps,
            result,
        })
    }

    /// `terminal`: the first page came from a read that committed the
    /// attempt, so no further page can be read in it.
    pub(crate) async fn read_projected_range<P: RangeProjection>(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
        mut first: Option<crate::SqlQueryPage>,
    ) -> StorageResult<RangeReadPage<P::Item>> {
        if super::ordered_projection::uses_ordered_projection(table, bound) {
            let fetched = match first.take() {
                Some(fetched) => fetched,
                None => {
                    self.attempt
                        .query(
                            crate::ordered_index::projection_range_statement(
                                self.engine,
                                table,
                                bound,
                                page,
                            )?,
                            crate::ReadProtection::Snapshot,
                            TERMINAL_RANGE_READ_BYTES,
                        )
                        .await?
                }
            };
            return super::ordered_projection::decode_projection_page::<P>(
                self.engine,
                table,
                bound,
                page,
                fetched,
            );
        }
        let terminal = first.is_some();
        let columns = ordered_columns(table, bound)?;
        let gsi = bound
            .index
            .as_ref()
            .map(|index| GsiRowShape::for_index(table, index, self.has_table_stamps));
        let mut result = RangeReadPage::<P::Item>::default();
        let mut start = page.start.clone();
        loop {
            let physical_page = BoundRangeReadPage {
                condition: page.condition,
                start,
                budget: page.budget,
                forward: page.forward,
            };
            let input = RangeStatementInput {
                table,
                bound,
                page: &physical_page,
                columns: &columns,
                gsi: gsi.as_ref(),
            };
            let primary_scan = self.engine.engine() == crate::SqlEngine::Postgres
                && bound.index.is_none()
                && page.condition.is_none();
            let mut fetched = match first.take() {
                Some(fetched) => fetched,
                None => {
                    self.attempt
                        .query(
                            if primary_scan {
                                super::sql_statements::primary_scan_statement::<P>(
                                    self.engine,
                                    &input,
                                    self.protection,
                                )?
                            } else {
                                range_statement::<P>(self.engine, &input)?
                            },
                            if primary_scan {
                                crate::ReadProtection::Snapshot
                            } else {
                                self.protection
                            },
                            RANGE_PAGE_READ_BYTES,
                        )
                        .await?
                }
            };
            if primary_scan {
                super::ordered_projection::strip_primary_key_evidence(
                    self.engine,
                    &input,
                    &mut fetched,
                )?;
            }
            let bytes = if terminal {
                TERMINAL_RANGE_READ_BYTES
            } else {
                RANGE_PAGE_READ_BYTES
            };
            let decoded =
                self.decode_range_batch::<P>(&input, fetched, bytes.get(), &mut result)?;
            if matches!(decoded, RangeDecode::Exhausted) {
                return result.finish();
            }
            if matches!(decoded, RangeDecode::BudgetStop)
                || result.progress.evaluated_count >= page.budget.max_items
                || terminal
            {
                return result.finish_with_more();
            }
            start = Some(result.progress.last_evaluated_key.clone().ok_or_else(|| {
                storage_types::StorageError::internal(
                    "SQL range continuation lacks an admitted row",
                )
            })?);
        }
    }

    fn decode_range_batch<P: RangeProjection>(
        &mut self,
        input: &RangeStatementInput<'_, '_>,
        mut fetched: crate::SqlQueryPage,
        max_bytes: usize,
        result: &mut RangeReadPage<P::Item>,
    ) -> StorageResult<RangeDecode> {
        let image = match input.gsi {
            Some(shape) => shape.reads_image().then_some(input.columns.len()),
            None => Some(input.columns.len() + 1),
        };
        let hydrated = if let Some(offset) = image {
            crate::item_read::decode_image_page(self, input.table, &mut fetched, offset, max_bytes)?
        } else {
            fetched.rows.iter().map(|_| None).collect()
        };
        decode_range_rows::<P>(self.engine, input, (fetched, hydrated), result)
    }
}
