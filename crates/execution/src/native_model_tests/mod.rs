//! Every replay gets a fresh database so fixed model keys cannot overlap.
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "rocksdb")]
mod rocksdb;
#[cfg(feature = "turso")]
mod turso;
