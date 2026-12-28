use std::{num::NonZeroUsize, sync::Arc};

use storage_types::StorageResult;

use super::transaction::{Reply, Session, Statement};
use crate::{AttemptMode, ReadProtection, SqlAttempt, SqlQueryPage, SqlStatement};

/// A transaction-scoped SQLite statement executor; construction is private.
pub struct SqliteAttempt {
    settlement: storage_types::NativeAttemptSettlement,
    session: Session,
    mode: AttemptMode,
    // Any execute call or query that is not read-only registers this attempt
    // as a pending durable writer before its commit, even if it fails.
    durable_write: DurableWriteSlot,
    /// `None` in production.
    fault_probe: Option<Arc<dyn crate::SqlFaultProbe>>,
}

impl SqliteAttempt {
    pub(super) fn new(
        session: Session,
        execution: (AttemptMode, Option<storage_types::NativeWorkLimits>),
        durable_write: DurableWriteSlot,
        fault_probe: Option<Arc<dyn crate::SqlFaultProbe>>,
    ) -> Self {
        let (mode, limits) = execution;
        Self {
            settlement: storage_types::NativeAttemptSettlement::new(limits),
            session,
            mode,
            durable_write,
            fault_probe,
        }
    }
}

/// The attempt's registration as a pending durable writer. The driver takes
/// it after the native commit or failure and settles durability with it.
#[derive(Clone)]
pub(super) struct DurableWriteSlot {
    registration: Option<Arc<DurableRegistration>>,
}

struct DurableRegistration {
    batch: Arc<storage_common::durability::DurabilityBatch>,
    write: std::sync::Mutex<Option<storage_common::durability::PendingDurableWrite>>,
}

impl DurableWriteSlot {
    pub(super) fn new(batch: Option<Arc<storage_common::durability::DurabilityBatch>>) -> Self {
        Self {
            registration: batch.map(|batch| {
                Arc::new(DurableRegistration {
                    batch,
                    write: std::sync::Mutex::new(None),
                })
            }),
        }
    }

    fn register(&self) {
        if let Some(registration) = &self.registration {
            registration
                .pending()
                .get_or_insert_with(|| registration.batch.begin_write());
        }
    }

    pub(super) fn is_registered(&self) -> bool {
        self.registration
            .as_ref()
            .is_some_and(|registration| registration.pending().is_some())
    }

    /// On the writer thread, right after the native commit returned success.
    pub(super) fn record_commit(&self) {
        if let Some(registration) = &self.registration
            && let Some(write) = registration.pending().as_ref()
        {
            write.record_commit();
        }
    }

    pub(super) fn take(&self) -> Option<storage_common::durability::PendingDurableWrite> {
        self.registration.as_ref()?.pending().take()
    }
}

impl DurableRegistration {
    fn pending(
        &self,
    ) -> std::sync::MutexGuard<'_, Option<storage_common::durability::PendingDurableWrite>> {
        self.write
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl SqlAttempt for SqliteAttempt {
    fn fault_probe(&self) -> Option<&dyn crate::SqlFaultProbe> {
        self.fault_probe.as_deref()
    }

    fn reject_settlement(&mut self) {
        self.settlement.reject();
    }
    fn reject_settlement_error(&mut self, error: &storage_types::StorageError) {
        self.settlement.reject_error(error);
    }
    fn require_settlement(&self) -> StorageResult<()> {
        self.settlement.require_open()
    }

    async fn query_batch_protected(
        &mut self,
        statements: Vec<(SqlStatement, ReadProtection)>,
        max_bytes: NonZeroUsize,
    ) -> StorageResult<Vec<SqlQueryPage>> {
        storage_types::with_native_call!(self.settlement, async {
            let pages = {
                SqlStatement::charge_batch_work(
                    &self.settlement,
                    statements.iter().map(|(statement, _)| statement),
                )?;
                for (_, protection) in &statements {
                    protection.validate(self.mode)?;
                }
                let wave = match self.fault_probe.as_deref() {
                    Some(probe) => {
                        let sql = statements
                            .iter()
                            .map(|(statement, _)| statement.sql())
                            .collect::<Vec<_>>();
                        crate::fault_injection::SqlWave::start_plain(Some(probe), &sql).await?
                    }
                    None => None,
                };
                let Reply::Pages(pages, wrote) = self
                    .session
                    .call(Statement::QueryBatch(statements, max_bytes))
                    .await
                else {
                    unreachable!("SQLite query_batch_protected received another statement's reply")
                };
                crate::fault_injection::end_wave(wave);
                if wrote {
                    self.durable_write.register();
                }
                pages
            }?;
            SqlQueryPage::charge_batch_work(&pages, &self.settlement)?;
            Ok(pages)
        })
    }

    async fn execute_batch(&mut self, statements: Vec<SqlStatement>) -> StorageResult<Vec<u64>> {
        storage_types::with_native_call!(self.settlement, async {
            let counts = {
                SqlStatement::charge_batch_work(&self.settlement, statements.iter())?;
                self.mode.require_write()?;
                if !statements.is_empty() {
                    self.durable_write.register();
                }
                let wave = match self.fault_probe.as_deref() {
                    Some(probe) => {
                        let sql = statements.iter().map(SqlStatement::sql).collect::<Vec<_>>();
                        crate::fault_injection::SqlWave::start_plain(Some(probe), &sql).await?
                    }
                    None => None,
                };
                let Reply::Counts(counts) =
                    self.session.call(Statement::ExecuteBatch(statements)).await
                else {
                    unreachable!("SQLite execute_batch received another statement's reply")
                };
                crate::fault_injection::end_wave(wave);
                counts
            }?;
            SqlStatement::charge_write_counts(&self.settlement, counts.len())?;
            Ok(counts)
        })
    }

    async fn query(
        &mut self,
        statement: SqlStatement,
        protection: ReadProtection,
        max_bytes: NonZeroUsize,
    ) -> StorageResult<SqlQueryPage> {
        storage_types::with_native_call!(self.settlement, async {
            let page = {
                statement.charge_work(&self.settlement)?;
                protection.validate(self.mode)?;
                let wave = crate::fault_injection::SqlWave::start_plain(
                    self.fault_probe.as_deref(),
                    &[statement.sql()],
                )
                .await?;
                let Reply::Page(page, wrote) = self
                    .session
                    .call(Statement::Query(statement, max_bytes))
                    .await
                else {
                    unreachable!("SQLite query received another statement's reply")
                };
                crate::fault_injection::end_wave(wave);
                if wrote {
                    self.durable_write.register();
                }
                page
            }?;
            page.charge_work(&self.settlement)?;
            Ok(page)
        })
    }

    async fn execute(&mut self, statement: SqlStatement) -> StorageResult<u64> {
        storage_types::with_native_call!(self.settlement, async {
            let count = {
                statement.charge_work(&self.settlement)?;
                self.mode.require_write()?;
                self.durable_write.register();
                let wave = crate::fault_injection::SqlWave::start_plain(
                    self.fault_probe.as_deref(),
                    &[statement.sql()],
                )
                .await?;
                let Reply::Count(count) = self.session.call(Statement::Execute(statement)).await
                else {
                    unreachable!("SQLite execute received another statement's reply")
                };
                crate::fault_injection::end_wave(wave);
                count
            }?;
            self.settlement.charge_data(std::mem::size_of::<u64>())?;
            Ok(count)
        })
    }
}
