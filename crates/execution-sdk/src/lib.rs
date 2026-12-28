//! Durable execution as a library: start executions, and define the handlers
//! that run them.

mod durable_future;
mod executions;
mod handler_attempt;
mod handler_context;
mod handler_endpoint;
mod handler_error;
mod hosted_endpoints;
mod payload;
mod replay;
#[cfg(test)]
mod replay_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use durable_future::DurableFuture;
pub use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, EndpointName, TransportKind},
    errors::{ExecutionError, InvalidName, InvalidRequest},
    execution_id::{CallbackId, EndpointId, ExecutionId},
    execution_store::{CompletedResult, Control, ControlOutcome, RegisterFlags},
    namespace::NamespaceName,
    rules::ConcurrencyRule,
    service_definition::{
        HandlerName, RetryLimitAction, RetryPolicy, ServiceKind, ServiceName, ServiceOptions,
    },
    wire::Failure,
};
pub use executions::{
    EndpointSummary, Executions, HandlerTarget, RegisteredEndpoint, ResumeOn, ServiceSummary,
    StartRequest, Started,
};
pub use handler_context::{CallHandle, DurablePromise, HandlerContext, Step};
pub use handler_endpoint::{
    HandlerEndpoint, HandlerEndpointBuilder, InvalidEndpoint, ServiceHandlers,
};
pub use handler_error::HandlerError;
pub use hosted_endpoints::HostedEndpoints;
pub use payload::{InvalidPayload, Json, Payload};
