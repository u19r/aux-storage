//! Backend lowering on a caller-owned native attempt; no workflow decisions.

use storage_types::{ReadProtection, StorageResult};

use crate::{
    batch::RecordBatch,
    limits::InfrastructureLimits,
    page::{RecordPage, RecordPageRequest},
    record::{ConditionalWriteResult, DurableRecord, DurableRecordKey},
};

// Opaque records have composite byte addresses and CAS revisions; Dynamo item
// ports cannot represent them without an extra encoding/conversion layer.
pub trait PhysicalRecordAttempt: Send {
    /// The outer operation's native mode determines its baseline protection.
    /// Read-only attempts provide a coherent snapshot; write attempts protect
    /// dependent observations even when the engine uses statement snapshots.
    fn read_protection(&self) -> ReadProtection;

    /// Reject the complete native attempt after a workflow failure. Earlier
    /// effects cannot settle even if an outer caller catches that failure.
    fn reject_settlement(&mut self);

    /// Preserve a returned native cause even when the workflow caller catches
    /// it.
    fn reject_settlement_error(&mut self, error: &storage_types::StorageError);

    /// Observe namespace occupancy without decoding payloads. Conflict
    /// protection covers the empty namespace observation within this
    /// caller-owned attempt.
    fn has_records_in_namespace(
        &mut self,
        namespace: &str,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<bool>> + Send;

    /// Find the first existing generation at or above `minimum` for this
    /// key's namespace/resource. Its generation and suffix do not select the
    /// read. Observe only native keys, without reading record values/chunks.
    fn find_record_generation(
        &mut self,
        resource_of: &DurableRecordKey,
        minimum: u64,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<Option<u64>>> + Send;

    /// Shared protects stable existing rows; Conflict protects an update
    /// decision. Observing a missing row does not establish a writer
    /// takeover barrier.
    /// Return one observation per requested key in request order. The batch
    /// allowance includes every requested logical key and each returned
    /// payload.
    fn load_records(
        &mut self,
        keys: &[DurableRecordKey],
        protection: ReadProtection,
        limits: InfrastructureLimits,
    ) -> impl Future<Output = StorageResult<Vec<Option<DurableRecord>>>> + Send;

    fn scan_records(
        &mut self,
        request: RecordPageRequest,
        limits: InfrastructureLimits,
    ) -> impl Future<Output = StorageResult<RecordPage>> + Send;

    fn store_records(
        &mut self,
        batch: &RecordBatch<'_>,
    ) -> impl Future<Output = StorageResult<ConditionalWriteResult>> + Send;
}

/// Own nonacceptance until a complete protected-record operation returns
/// success. Native effects and external I/O remain inside the caller's existing
/// attempt.
pub struct PhysicalRecordOperation<'attempt, A: PhysicalRecordAttempt + ?Sized> {
    attempt: &'attempt mut A,
    completed: bool,
}

impl<'attempt, A: PhysicalRecordAttempt + ?Sized> PhysicalRecordOperation<'attempt, A> {
    pub fn new(attempt: &'attempt mut A) -> Self {
        Self {
            attempt,
            completed: false,
        }
    }

    pub fn complete<R>(mut self, result: StorageResult<R>) -> StorageResult<R> {
        if let Err(error) = &result {
            self.attempt.reject_settlement_error(error);
        }
        self.completed = true;
        result
    }
}

impl<A: PhysicalRecordAttempt + ?Sized> AsMut<A> for PhysicalRecordOperation<'_, A> {
    fn as_mut(&mut self) -> &mut A {
        self.attempt
    }
}

impl<A: PhysicalRecordAttempt + ?Sized> Drop for PhysicalRecordOperation<'_, A> {
    fn drop(&mut self) {
        if !self.completed {
            self.attempt.reject_settlement();
        }
    }
}

/// Reject the current attempt on cancellation or a returned error, including
/// when the caller catches that error. Use the await form for a single native
/// future, so the guard does not add a second future around it.
#[macro_export]
macro_rules! with_physical_record_attempt {
    ($attempt:expr, $operation:ident, $body:block) => {
        $crate::with_physical_record_attempt!(@complete $attempt, $operation, async $body.await)
    };
    ($attempt:expr, $operation:ident, await $future:expr) => {
        $crate::with_physical_record_attempt!(@complete $attempt, $operation, $future.await)
    };
    ($attempt:expr, $operation:ident, sync $body:block) => {
        $crate::with_physical_record_attempt!(@complete $attempt, $operation, (|| $body)())
    };
    (@complete $attempt:expr, $operation:ident, $work:expr) => {{
        let mut guard = $crate::physical_attempt::PhysicalRecordOperation::new($attempt);
        let $operation = guard.as_mut();
        let result = $work;
        guard.complete(result)
    }};
}

/// Declare the domain port for native calls that share a signature.
#[doc(hidden)]
#[macro_export]
macro_rules! declare_native_attempt_methods {
    (() $(
        $(#[$doc:meta])* fn $name:ident($($args:tt)*) -> $output:ty
            => $timing:ident $module:ident $(:: $native:ident)? ($($call:tt)*);
    )*) => {$(
        $(#[$doc])*
        fn $name($($args)*) -> impl ::std::future::Future<
            Output = ::storage_types::StorageResult<$output>,
        > + Send;
    )*};
}

/// Forward to the native functions without changing when the call takes place.
/// SQL supplies its engine field after the native attempt. A protected call
/// also supplies the attempt's read protection. A catalog call uses the whole
/// catalog attempt instead of its fields.
#[doc(hidden)]
#[macro_export]
macro_rules! impl_native_attempt_methods {
    ($fields:tt $(
        $(#[$doc:meta])* fn $name:ident(&mut $receiver:ident $(, $param:ident: $arg:ty)* $(,)?)
            -> $output:ty => $timing:ident $module:ident $(:: $native:ident)? ($($call:tt)*);
    )+) => {$(
        $crate::impl_native_attempt_methods!(
            @method $timing $name($receiver $(, $param: $arg)*) -> $output,
            $fields $module [$name $($native)?] ($($call)*)
        );
    )+};
    (@method direct $name:ident($receiver:ident $(, $param:ident: $arg:ty)*) -> $output:ty,
        $fields:tt $module:ident $native:tt $call:tt
    ) => {
        fn $name(&mut $receiver $(, $param: $arg)*) -> impl ::std::future::Future<
            Output = ::storage_types::StorageResult<$output>,
        > + Send {
            $crate::impl_native_attempt_methods!(@call $fields $receiver $module $native $call)
        }
    };
    (@method $timing:ident $name:ident($receiver:ident $(, $param:ident: $arg:ty)*) -> $output:ty,
        $fields:tt $module:ident $native:tt $call:tt
    ) => {
        async fn $name(&mut $receiver $(, $param: $arg)*) -> ::storage_types::StorageResult<$output> {
            $crate::impl_native_attempt_methods!(@await $timing $fields $receiver $module $native $call)
        }
    };
    (@await await $fields:tt $receiver:ident $module:ident $native:tt $call:tt) => {
        $crate::impl_native_attempt_methods!(@call $fields $receiver $module $native $call).await
    };
    (@await guarded $fields:tt $receiver:ident $module:ident $native:tt $call:tt) => {
        $crate::with_physical_record_attempt!($receiver, catalog, {
            $crate::impl_native_attempt_methods!(@call $fields catalog $module $native $call).await
        })
    };
    (@await guarded_await $fields:tt $receiver:ident $module:ident $native:tt $call:tt) => {
        $crate::with_physical_record_attempt!(
            $receiver, catalog,
            await $crate::impl_native_attempt_methods!(@call $fields catalog $module $native $call)
        )
    };
    (@call $fields:tt $receiver:ident $module:ident [$name:ident $native:ident] $call:tt) => {
        $crate::impl_native_attempt_methods!(@call $fields $receiver $module [$native] $call)
    };
    (@call [$root:ident $(, $engine:ident)?] $receiver:ident $module:ident [$name:ident]
        (native $(, $arg:expr)*)
    ) => {
        $root::$module::$name($receiver.attempt $(, $receiver.$engine)? $(, $arg)*)
    };
    (@call [$root:ident $(, $engine:ident)?] $receiver:ident $module:ident [$name:ident]
        (protected $(, $arg:expr)*)
    ) => {
        $root::$module::$name($receiver.attempt $(, $receiver.$engine)?, $receiver.protection $(, $arg)*)
    };
    (@call [$root:ident $(, $engine:ident)?] $receiver:ident $module:ident [$name:ident]
        (catalog $(, $arg:expr)*)
    ) => {
        $root::$module::$name($receiver $(, $arg)*)
    };
}
