mod discovery;
pub use discovery::DISCOVERY_ACCEPT;
mod commands;
mod errors;
mod frame;
#[cfg(test)]
mod frame_tests;
mod handler_messages;
#[cfg(test)]
mod handler_messages_tests;
mod identity;
#[cfg(test)]
mod identity_tests;
mod manifest;
#[cfg(test)]
mod manifest_tests;
#[expect(
    clippy::enum_variant_names,
    reason = "Generated Restate protocol identifiers preserve the upstream schema names"
)]
mod messages;
mod models;
mod negotiation;
mod text_ids;
#[cfg(test)]
mod text_ids_tests;

pub use commands::{MessageKind, WireMessage};
pub use errors::ProtocolFault;
pub use frame::{Frame, FrameHeader, FrameReader};
pub use handler_messages::{
    AttemptInput, HandlerCommand, HandlerControl, HandlerMessage, NotificationValue, RecordedRead,
};
pub use identity::signing_input;
pub use models::{EndpointManifest, ProtocolMode};
pub use negotiation::ProtocolVersion;
mod stateless;
pub use stateless::{
    AttachCommand, CallCommand, Failure, Message, NotificationId, PromiseCommand, PromiseOperation,
    StartInfo, StateCommand, decode_message,
};
mod notifications;
#[cfg(test)]
mod stateless_tests;
