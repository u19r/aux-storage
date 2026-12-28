// The scheduled-job boundary and native read lifetime are identical in both
// families. Expand them with each driver's attempt type, keeping the existing
// boxed native callback and avoiding another boxed dispatch layer.
#[doc(hidden)]
#[macro_export]
macro_rules! implement_native_job_store {
    ($store:ident, $backend:ident, $read_range:path, [$($capture:ident),*], $attempt:ident => $commit:expr) => {
        impl<B: $backend + 'static> $store<B> {
            pub(super) async fn read<R: Send + 'static>(
                &self,
                operation: impl for<'a> FnOnce(
                    &'a mut B::Attempt,
                ) -> ::futures::future::BoxFuture<
                    'a,
                    ::storage_types::StorageResult<R>,
                > + Send
                + 'static,
            ) -> Result<R, $crate::RawOrderedJobStoreError> {
                let backend = ::std::sync::Arc::clone(&self.backend);
                $crate::job_store::run_native_job_read(
                    self.capabilities.max_transaction_duration(),
                    self.admission.get().cloned(),
                    move || async move {
                        backend
                            .with_attempt(
                                ::storage_types::AttemptPlan::new(
                                    ::storage_types::AttemptMode::ReadOnly,
                                    ::storage_types::DeadlineClass::BackgroundPage,
                                )
                                .start(backend.attempt_deadlines()),
                                operation,
                            )
                            .await
                    },
                )
                .await
            }
        }

        #[::async_trait::async_trait]
        impl<B: $backend + 'static> $crate::RawOrderedJobStore for $store<B> {
            fn bind_native_admission(
                &self,
                admission: ::std::sync::Arc<
                    dyn ::storage_common::native_admission::NativeAdmission,
                >,
            ) -> ::storage_types::StorageResult<()> {
                self.admission.set(admission).map_err(|_| {
                    ::storage_types::StorageError::internal(
                        "scheduled-job native admission is already bound",
                    )
                })
            }

            fn capabilities(&self) -> ::scheduled_bg_jobs::store::StoreCapabilities {
                self.capabilities
            }

            async fn bootstrap(&self) -> Result<(), $crate::RawOrderedJobStoreError> {
                Ok(())
            }

            async fn get(
                &self,
                key: ::scheduled_bg_jobs::store::StoreKey,
            ) -> Result<Option<::bytes::Bytes>, $crate::RawOrderedJobStoreError> {
                self.load_one(key).await
            }

            async fn get_many(
                &self,
                keys: &[::scheduled_bg_jobs::store::StoreKey],
            ) -> Result<Vec<Option<::bytes::Bytes>>, $crate::RawOrderedJobStoreError> {
                if keys.is_empty() {
                    return Ok(Vec::new());
                }
                self.load_points(keys).await
            }

            async fn read_range(
                &self,
                request: &::scheduled_bg_jobs::store::RangeRequest,
            ) -> Result<::scheduled_bg_jobs::store::RangePage, $crate::RawOrderedJobStoreError>
            {
                $read_range(self, request).await
            }

            async fn transact(
                &self,
                transaction: &::scheduled_bg_jobs::store::StoreTransaction,
            ) -> Result<::scheduled_bg_jobs::store::CommitOutcome, $crate::RawOrderedJobStoreError>
            {
                $(let $capture = self.$capture;)*
                $crate::job_store::commit_native_job(
                    &self.backend,
                    &self.capabilities,
                    &self.admission,
                    transaction.clone(),
                    move |backend, transaction, slot, max_value_bytes| async move {
                        backend
                            .with_attempt(
                                ::storage_types::AttemptPlan::new(
                                    ::storage_types::AttemptMode::ReadWrite,
                                    ::storage_types::DeadlineClass::BackgroundPage,
                                )
                                .start(backend.attempt_deadlines()),
                                move |$attempt| {
                                    ::std::boxed::Box::pin(async move {
                                        let mut commit = $commit;
                                        slot.preserve(
                                            $crate::job_store::execute_commit(
                                                &mut commit,
                                                &transaction,
                                                max_value_bytes,
                                            )
                                            .await,
                                        )
                                    })
                                },
                            )
                            .await
                    },
                )
                .await
            }
        }
    };
}
