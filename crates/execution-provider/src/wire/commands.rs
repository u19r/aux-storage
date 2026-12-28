//! The numeric registry is shared by header checks and message codecs.
//! Generated protobuf types remain private to the wire boundary.

use bytes::Bytes;
use prost::Message as _;

use super::{ProtocolFault, ProtocolVersion, messages};

macro_rules! wire_types {
    ($($name:ident = $tag:literal => $message:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u16)]
        pub enum MessageKind {
            $($name = $tag,)+
        }

        impl TryFrom<u16> for MessageKind {
            type Error = ProtocolFault;

            fn try_from(value: u16) -> Result<Self, ProtocolFault> {
                match value {
                    $($tag => Ok(Self::$name),)+
                    _ => Err(ProtocolFault::UnknownKind),
                }
            }
        }

        #[derive(Clone, PartialEq)]
        pub(super) enum Decoded {
            $($name(messages::$message),)+
        }

        #[derive(PartialEq)]
        pub struct WireMessage(pub(super) Decoded);

        impl WireMessage {
            pub(super) fn decode(kind: MessageKind, payload: Bytes) -> Result<Self, ProtocolFault> {
                let message = match kind {
                    $(MessageKind::$name => messages::$message::decode(payload)
                        .map(Decoded::$name).map(Self),)+
                }.map_err(|_| ProtocolFault::InvalidMessage)?;
                message.validate()?;
                Ok(message)
            }

            #[must_use]
            pub fn kind(&self) -> MessageKind {
                match &self.0 {
                    $(Decoded::$name(_) => MessageKind::$name,)+
                }
            }

            pub fn encode_frame(&self) -> Result<super::Frame, ProtocolFault> {
                match &self.0 {
                    $(Decoded::$name(message) => {
                        super::Frame::encode_message(MessageKind::$name, message)
                    })+
                }
            }

            #[must_use]
            pub fn encode(&self) -> Bytes {
                match &self.0 {
                    $(Decoded::$name(message) => message.encode_to_vec().into(),)+
                }
            }
        }
    };
}

wire_types! {
    Start = 0x0000 => StartMessage,
    Suspension = 0x0001 => SuspensionMessage,
    Error = 0x0002 => ErrorMessage,
    End = 0x0003 => EndMessage,
    CommandAck = 0x0004 => CommandAckMessage,
    ProposeRunCompletion = 0x0005 => ProposeRunCompletionMessage,
    AwaitingOn = 0x0006 => AwaitingOnMessage,
    ProposeRunCompletionAck = 0x0007 => ProposeRunCompletionAckMessage,
    GetStateEphemeral = 0x0200 => GetStateEphemeralCommandMessage,
    EphemeralState = 0x0300 => GetStateEphemeralNotificationMessage,
    Input = 0x0400 => InputCommandMessage,
    Output = 0x0401 => OutputCommandMessage,
    GetLazyState = 0x0402 => GetLazyStateCommandMessage,
    SetState = 0x0403 => SetStateCommandMessage,
    ClearState = 0x0404 => ClearStateCommandMessage,
    ClearAllState = 0x0405 => ClearAllStateCommandMessage,
    GetLazyStateKeys = 0x0406 => GetLazyStateKeysCommandMessage,
    GetEagerState = 0x0407 => GetEagerStateCommandMessage,
    GetEagerStateKeys = 0x0408 => GetEagerStateKeysCommandMessage,
    GetPromise = 0x0409 => GetPromiseCommandMessage,
    PeekPromise = 0x040a => PeekPromiseCommandMessage,
    CompletePromise = 0x040b => CompletePromiseCommandMessage,
    Sleep = 0x040c => SleepCommandMessage,
    Call = 0x040d => CallCommandMessage,
    OneWayCall = 0x040e => OneWayCallCommandMessage,
    SendSignal = 0x0410 => SendSignalCommandMessage,
    Run = 0x0411 => RunCommandMessage,
    AttachExecution = 0x0412 => AttachInvocationCommandMessage,
    GetExecutionOutput = 0x0413 => GetInvocationOutputCommandMessage,
    CompleteCallback = 0x0414 => CompleteAwakeableCommandMessage,
    StateValue = 0x8002 => GetLazyStateCompletionNotificationMessage,
    StateKeys = 0x8006 => GetLazyStateKeysCompletionNotificationMessage,
    PromiseValue = 0x8009 => GetPromiseCompletionNotificationMessage,
    PromisePeek = 0x800a => PeekPromiseCompletionNotificationMessage,
    PromiseCompleted = 0x800b => CompletePromiseCompletionNotificationMessage,
    TimerFired = 0x800c => SleepCompletionNotificationMessage,
    CallResult = 0x800d => CallCompletionNotificationMessage,
    ChildId = 0x800e => CallInvocationIdCompletionNotificationMessage,
    RunResult = 0x8011 => RunCompletionNotificationMessage,
    Attached = 0x8012 => AttachInvocationCompletionNotificationMessage,
    ExecutionOutput = 0x8013 => GetInvocationOutputCompletionNotificationMessage,
    Signal = 0xfbff => SignalNotificationMessage,
}

impl MessageKind {
    pub(super) fn allows_ack(self) -> bool {
        self == Self::ProposeRunCompletion || self.is_command()
    }

    /// Commands are journaled. Other handler messages only drive the attempt.
    #[must_use]
    pub fn is_command(self) -> bool {
        (0x400..0x800).contains(&(self as u16))
    }

    #[must_use]
    pub fn is_notification(self) -> bool {
        self as u16 >= 0x8000
    }

    #[must_use]
    pub const fn minimum_version(self) -> ProtocolVersion {
        match self {
            Self::GetStateEphemeral | Self::EphemeralState => ProtocolVersion::V8,
            _ => ProtocolVersion::V7,
        }
    }
}

impl WireMessage {
    pub(super) fn check_version(&self, version: ProtocolVersion) -> Result<(), ProtocolFault> {
        let affinity = match &self.0 {
            Decoded::Call(call) => call.affinity,
            Decoded::OneWayCall(call) => call.affinity,
            _ => return Ok(()),
        };
        if affinity != 0 && version < ProtocolVersion::V9 {
            return Err(ProtocolFault::UnsupportedVersion);
        }
        messages::DeploymentAffinity::try_from(affinity)
            .map_err(|_| ProtocolFault::InvalidMessage)?;
        Ok(())
    }
}

// Proto3 accepts missing oneofs and empty payloads. Reject them where the
// protocol requires a result, target or identifier before execution.
impl WireMessage {
    fn validate(&self) -> Result<(), ProtocolFault> {
        use Decoded as D;
        let valid = match &self.0 {
            D::Start(m) => m.id.len() == 24,
            D::Suspension(m) => m.awaiting_on.is_some(),
            D::ProposeRunCompletion(m) => m.result.is_some(),
            D::EphemeralState(m) => m.result.is_some(),
            D::Output(m) => m.result.is_some(),
            D::SetState(m) => m.value.is_some(),
            D::GetEagerState(m) => m.result.is_some(),
            D::GetEagerStateKeys(m) => m.value.is_some(),
            D::CompletePromise(m) => m.completion.is_some(),
            D::Call(m) => !m.service_name.is_empty() && !m.handler_name.is_empty(),
            D::OneWayCall(m) => !m.service_name.is_empty() && !m.handler_name.is_empty(),
            D::SendSignal(m) => {
                !m.target_invocation_id.is_empty() && m.signal_id.is_some() && m.result.is_some()
            }
            D::AttachExecution(m) => m.target.is_some(),
            D::GetExecutionOutput(m) => m.target.is_some(),
            D::CompleteCallback(m) => !m.awakeable_id.is_empty() && m.result.is_some(),
            D::StateValue(m) => m.result.is_some(),
            D::StateKeys(m) => m.state_keys.is_some(),
            D::PromiseValue(m) => m.result.is_some(),
            D::PromisePeek(m) => m.result.is_some(),
            D::PromiseCompleted(m) => m.result.is_some(),
            D::TimerFired(m) => m.void.is_some(),
            D::CallResult(m) => m.result.is_some(),
            D::ChildId(m) => !m.invocation_id.is_empty(),
            D::RunResult(m) => m.result.is_some(),
            D::Attached(m) => m.result.is_some(),
            D::ExecutionOutput(m) => m.result.is_some(),
            D::Signal(m) => m.signal_id.is_some() && m.result.is_some(),
            _ => true,
        };
        valid.then_some(()).ok_or(ProtocolFault::InvalidMessage)
    }
}
