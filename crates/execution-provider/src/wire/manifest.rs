use std::{collections::HashSet, time::Duration};

use serde_json::value::RawValue;

use super::{
    ProtocolFault, ProtocolVersion,
    models::{
        EndpointManifest, InputPayload, ManifestHandler, ManifestHandlerAccess, ManifestOptions,
        ManifestRetryLimitAction, ManifestService, ManifestServiceKind, OutputPayload,
        ProtocolMode,
    },
};
use crate::service_definition::{
    HandlerAccess, HandlerDefinition, HandlerInput, HandlerName, HandlerOutput, RetryLimitAction,
    RetryPolicy, ServiceDefinition, ServiceKind, ServiceName, ServiceOptions,
};

impl EndpointManifest {
    pub fn parse(input: &[u8]) -> Result<Self, ProtocolFault> {
        let manifest: Self =
            serde_json::from_slice(input).map_err(|_| ProtocolFault::InvalidManifest)?;
        Ok(manifest)
    }

    /// The discovery response of an endpoint that hosts these services.
    pub fn encode(services: &[ServiceDefinition]) -> Result<Vec<u8>, ProtocolFault> {
        let manifest = Self {
            sdk_version: None,
            min_protocol_version: ProtocolVersion::V7 as u32,
            max_protocol_version: ProtocolVersion::V9 as u32,
            protocol_mode: Some(ProtocolMode::BidiStream),
            services: services
                .iter()
                .map(ManifestService::try_from)
                .collect::<Result<_, _>>()?,
        };
        serde_json::to_vec(&manifest).map_err(|_| ProtocolFault::InvalidManifest)
    }

    pub fn into_services(self) -> Result<Vec<ServiceDefinition>, ProtocolFault> {
        self.into_catalog().map(|(_, services)| services)
    }

    pub(crate) fn into_catalog(
        self,
    ) -> Result<(ProtocolVersion, Vec<ServiceDefinition>), ProtocolFault> {
        let version =
            ProtocolVersion::negotiate(self.min_protocol_version, self.max_protocol_version)?;
        check_unique(self.services.iter().map(|service| service.name.as_str()))?;
        let services = self
            .services
            .into_iter()
            .map(|service| {
                let kind = match service.ty {
                    ManifestServiceKind::Service => ServiceKind::Stateless,
                    ManifestServiceKind::VirtualObject => ServiceKind::Keyed,
                    ManifestServiceKind::Workflow => ServiceKind::Workflow,
                };
                check_unique(service.handlers.iter().map(|handler| handler.name.as_str()))?;
                let handlers = service
                    .handlers
                    .into_iter()
                    .map(|handler| handler.into_definition(kind))
                    .collect::<Result<Vec<_>, _>>()?;
                if kind == ServiceKind::Workflow
                    && handlers
                        .iter()
                        .filter(|handler| handler.access == Some(HandlerAccess::WorkflowRun))
                        .count()
                        != 1
                {
                    return Err(ProtocolFault::InvalidManifest);
                }
                Ok(ServiceDefinition {
                    name: ServiceName::parse(service.name)
                        .map_err(|_| ProtocolFault::InvalidManifest)?,
                    kind,
                    handlers,
                    options: service.options.into_options()?,
                    ingress_private: service.ingress_private,
                })
            })
            .collect::<Result<_, ProtocolFault>>()?;
        Ok((version, services))
    }
}

impl ManifestOptions {
    fn into_options(self) -> Result<ServiceOptions, ProtocolFault> {
        if self
            .retry_policy_exponentiation_factor
            .is_some_and(|factor| !factor.is_finite() || factor < 1.0)
        {
            return Err(ProtocolFault::InvalidManifest);
        }
        let retry = RetryPolicy {
            initial_interval: self
                .retry_policy_initial_interval
                .map(Duration::from_millis),
            max_interval: self.retry_policy_max_interval.map(Duration::from_millis),
            max_attempts: self.retry_policy_max_attempts,
            exponentiation_factor: self.retry_policy_exponentiation_factor,
            on_max_attempts: self
                .retry_policy_on_max_attempts
                .map(|action| match action {
                    ManifestRetryLimitAction::Pause => RetryLimitAction::Pause,
                    ManifestRetryLimitAction::Kill => RetryLimitAction::Kill,
                }),
        };
        let retry = (retry != RetryPolicy::default()).then_some(retry);
        Ok(ServiceOptions {
            inactivity_timeout: self.inactivity_timeout.map(Duration::from_millis),
            abort_timeout: self.abort_timeout.map(Duration::from_millis),
            journal_retention: self.journal_retention.map(Duration::from_millis),
            idempotency_retention: self.idempotency_retention.map(Duration::from_millis),
            workflow_retention: self
                .workflow_completion_retention
                .map(Duration::from_millis),
            lazy_state: self.enable_lazy_state,
            retry,
        })
    }
}

fn check_unique<'a>(mut names: impl Iterator<Item = &'a str>) -> Result<(), ProtocolFault> {
    let mut seen = HashSet::new();
    if names.all(|name| seen.insert(name)) {
        Ok(())
    } else {
        Err(ProtocolFault::InvalidManifest)
    }
}

impl ManifestHandler {
    fn into_definition(self, kind: ServiceKind) -> Result<HandlerDefinition, ProtocolFault> {
        let access = match (kind, self.ty) {
            (ServiceKind::Stateless, None) => None,
            (ServiceKind::Keyed, None | Some(ManifestHandlerAccess::Exclusive)) => {
                Some(HandlerAccess::Exclusive)
            }
            (ServiceKind::Keyed | ServiceKind::Workflow, Some(ManifestHandlerAccess::Shared)) => {
                Some(HandlerAccess::Shared)
            }
            (ServiceKind::Workflow, None | Some(ManifestHandlerAccess::Workflow)) => {
                Some(HandlerAccess::WorkflowRun)
            }
            _ => return Err(ProtocolFault::InvalidManifest),
        };
        if (access == Some(HandlerAccess::WorkflowRun)
            && self.options.idempotency_retention.is_some())
            || (access != Some(HandlerAccess::WorkflowRun)
                && self.options.workflow_completion_retention.is_some())
        {
            return Err(ProtocolFault::InvalidManifest);
        }
        Ok(HandlerDefinition {
            name: HandlerName::parse(self.name).map_err(|_| ProtocolFault::InvalidManifest)?,
            access,
            input: self.input.map(|input| HandlerInput {
                required: input.required,
                content_type: input.content_type,
                json_schema: input.json_schema.map(Into::into),
            }),
            output: self.output.map(|output| HandlerOutput {
                set_content_type_if_empty: output.set_content_type_if_empty,
                content_type: output.content_type,
                json_schema: output.json_schema.map(Into::into),
            }),
            options: self.options.into_options()?,
        })
    }
}

impl TryFrom<&ServiceDefinition> for ManifestService {
    type Error = ProtocolFault;

    fn try_from(service: &ServiceDefinition) -> Result<Self, ProtocolFault> {
        Ok(Self {
            name: service.name.as_str().to_owned(),
            ty: match service.kind {
                ServiceKind::Stateless => ManifestServiceKind::Service,
                ServiceKind::Keyed => ManifestServiceKind::VirtualObject,
                ServiceKind::Workflow => ManifestServiceKind::Workflow,
            },
            handlers: service
                .handlers
                .iter()
                .map(ManifestHandler::try_from)
                .collect::<Result<_, _>>()?,
            options: (&service.options).into(),
            ingress_private: service.ingress_private,
        })
    }
}

impl TryFrom<&HandlerDefinition> for ManifestHandler {
    type Error = ProtocolFault;

    fn try_from(handler: &HandlerDefinition) -> Result<Self, ProtocolFault> {
        let schema = |schema: &Option<Box<str>>| {
            schema
                .as_deref()
                .map(|schema| RawValue::from_string(schema.to_owned()))
                .transpose()
                .map_err(|_| ProtocolFault::InvalidManifest)
        };
        Ok(Self {
            name: handler.name.as_str().to_owned(),
            ty: handler.access.map(|access| match access {
                HandlerAccess::Exclusive => ManifestHandlerAccess::Exclusive,
                HandlerAccess::Shared => ManifestHandlerAccess::Shared,
                HandlerAccess::WorkflowRun => ManifestHandlerAccess::Workflow,
            }),
            input: handler
                .input
                .as_ref()
                .map(|input| {
                    Ok(InputPayload {
                        required: input.required,
                        content_type: input.content_type.clone(),
                        json_schema: schema(&input.json_schema)?,
                    })
                })
                .transpose()?,
            output: handler
                .output
                .as_ref()
                .map(|output| {
                    Ok(OutputPayload {
                        set_content_type_if_empty: output.set_content_type_if_empty,
                        content_type: output.content_type.clone(),
                        json_schema: schema(&output.json_schema)?,
                    })
                })
                .transpose()?,
            options: (&handler.options).into(),
        })
    }
}

impl From<&ServiceOptions> for ManifestOptions {
    fn from(options: &ServiceOptions) -> Self {
        let millis = |duration: Option<Duration>| {
            duration.map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        };
        let retry = options.retry.as_ref();
        Self {
            inactivity_timeout: millis(options.inactivity_timeout),
            abort_timeout: millis(options.abort_timeout),
            journal_retention: millis(options.journal_retention),
            idempotency_retention: millis(options.idempotency_retention),
            workflow_completion_retention: millis(options.workflow_retention),
            enable_lazy_state: options.lazy_state,
            retry_policy_initial_interval: millis(retry.and_then(|retry| retry.initial_interval)),
            retry_policy_max_interval: millis(retry.and_then(|retry| retry.max_interval)),
            retry_policy_max_attempts: retry.and_then(|retry| retry.max_attempts),
            retry_policy_exponentiation_factor: retry.and_then(|retry| retry.exponentiation_factor),
            retry_policy_on_max_attempts: retry.and_then(|retry| retry.on_max_attempts).map(
                |action| match action {
                    RetryLimitAction::Pause => ManifestRetryLimitAction::Pause,
                    RetryLimitAction::Kill => ManifestRetryLimitAction::Kill,
                },
            ),
        }
    }
}
