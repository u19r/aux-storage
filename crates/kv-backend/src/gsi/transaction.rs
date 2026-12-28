//! Physical GSI I/O joined to the initialized catalog attempt.

use storage_provider::maintenance::GsiPort;

use crate::{KvAttempt, catalog::KvCatalogAttempt};

impl<A: KvAttempt> GsiPort for KvCatalogAttempt<'_, A> {
    storage_provider::gsi_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate]
    );
}
