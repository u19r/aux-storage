//! Physical GSI I/O joined to the initialized catalog attempt.

use storage_provider::maintenance::GsiPort;

use crate::{SqlAttempt, SqlLayout, catalog::SqlCatalogAttempt};

impl<A: SqlAttempt, L: SqlLayout> GsiPort for SqlCatalogAttempt<'_, A, L> {
    const NATIVE_TTL_INDEX: bool = true;
    storage_provider::gsi_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate, engine]
    );
}
