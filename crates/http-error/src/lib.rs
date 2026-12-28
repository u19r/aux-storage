//! Internal HTTP error mapping helpers for aux-storage services.
//!
//! This crate is not a supported downstream API.
#![doc(hidden)]

mod api_error;
mod query_xml;

pub use query_xml::QueryXml;

pub use crate::api_error::*;
