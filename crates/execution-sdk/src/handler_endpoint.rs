use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use execution_provider::{
    endpoint::EndpointName,
    errors::InvalidName,
    service_definition::{
        HandlerAccess, HandlerDefinition, HandlerName, HandlerOutput, ServiceDefinition,
        ServiceKind, ServiceName, ServiceOptions,
    },
    wire::{AttemptInput, EndpointManifest, Frame, ProtocolFault, WireMessage},
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::{
    HandlerContext, HandlerError, Payload,
    handler_attempt::{HandlerFuture, drive},
    handler_context::Attempt,
    replay::Replay,
};

type Handler = Box<dyn Fn(HandlerContext, Bytes) -> HandlerFuture + Send + Sync>;

#[derive(Debug, thiserror::Error)]
pub enum InvalidEndpoint {
    #[error("invalid name {0:?}")]
    Name(String),
    #[error("{0:?} is defined twice")]
    Duplicate(String),
    #[error("handler options name an unknown handler {0:?}")]
    UnknownHandler(String),
    #[error("a service has handlers or options that its kind does not allow")]
    Definition(#[from] ProtocolFault),
}

/// The durable handlers that one process hosts under one name.
pub struct HandlerEndpoint {
    name: EndpointName,
    definitions: Vec<ServiceDefinition>,
    handlers: HashMap<String, HashMap<String, Handler>>,
}

impl HandlerEndpoint {
    /// Keep the name the same across builds. An execution continues on any
    /// process that hosts the name it started on.
    pub fn builder(name: &str) -> HandlerEndpointBuilder {
        HandlerEndpointBuilder {
            name: name.to_owned(),
            services: Vec::new(),
        }
    }

    pub fn name(&self) -> &EndpointName {
        &self.name
    }

    pub fn definitions(&self) -> &[ServiceDefinition] {
        &self.definitions
    }

    pub fn hosts(&self, service: &str, handler: &str) -> bool {
        self.handlers
            .get(service)
            .is_some_and(|handlers| handlers.contains_key(handler))
    }

    /// Runs one attempt until it ends or suspends.
    ///
    /// `frames` carries what follows the journal. Closing it asks the handler
    /// to suspend. Returns nothing if this endpoint has no such handler.
    pub fn attempt(
        &self,
        service: &str,
        handler: &str,
        mut input: AttemptInput,
        frames: UnboundedReceiver<Vec<Frame>>,
        messages: UnboundedSender<WireMessage>,
    ) -> Result<Option<impl Future<Output = ()> + Send + use<>>, ProtocolFault> {
        let Some(handler) = self
            .handlers
            .get(service)
            .and_then(|handlers| handlers.get(handler))
        else {
            return Ok(None);
        };
        let mut entries = std::mem::take(&mut input.entries).into_iter();
        let (headers, body) = entries
            .next()
            .ok_or(ProtocolFault::InvalidMessage)?
            .input_parts()?;
        let replay = Replay::try_new(&mut input, entries)?;
        let context = HandlerContext(Arc::new(Attempt {
            id: input.id,
            key: input.key,
            headers,
            random_seed: input.random_seed,
            retries: input.retries,
            replay: Mutex::new(replay),
        }));
        let attempt = context.0.clone();
        let running = handler(context, body);
        Ok(Some(drive(attempt, running, frames, messages)))
    }
}

pub struct HandlerEndpointBuilder {
    name: String,
    services: Vec<ServiceHandlers>,
}

impl HandlerEndpointBuilder {
    pub fn service(mut self, service: ServiceHandlers) -> Self {
        self.services.push(service);
        self
    }

    pub fn build(self) -> Result<HandlerEndpoint, InvalidEndpoint> {
        let name = EndpointName::parse(self.name.clone())
            .map_err(|InvalidName| InvalidEndpoint::Name(self.name))?;
        let mut definitions = Vec::with_capacity(self.services.len());
        let mut handlers = HashMap::with_capacity(self.services.len());
        for service in self.services {
            let (definition, functions) = service.build()?;
            let name = definition.name.as_str().to_owned();
            if handlers.insert(name.clone(), functions).is_some() {
                return Err(InvalidEndpoint::Duplicate(name));
            }
            definitions.push(definition);
        }
        // Apply the rules that a discovered endpoint must also meet.
        let manifest = EndpointManifest::encode(&definitions)?;
        let definitions = EndpointManifest::parse(&manifest)?.into_services()?;
        Ok(HandlerEndpoint {
            name,
            definitions,
            handlers,
        })
    }
}

struct HandlerEntry {
    name: String,
    access: Option<HandlerAccess>,
    content_type: Option<&'static str>,
    options: ServiceOptions,
    function: Handler,
}

/// The handlers of one service.
pub struct ServiceHandlers {
    name: String,
    kind: ServiceKind,
    handlers: Vec<HandlerEntry>,
    options: ServiceOptions,
    handler_options: Vec<(String, ServiceOptions)>,
    ingress_private: bool,
}

impl ServiceHandlers {
    fn new(name: &str, kind: ServiceKind) -> Self {
        Self {
            name: name.to_owned(),
            kind,
            handlers: Vec::new(),
            options: ServiceOptions::default(),
            handler_options: Vec::new(),
            ingress_private: false,
        }
    }

    /// Independent executions without state. Add them with `handler`.
    pub fn stateless(name: &str) -> Self {
        Self::new(name, ServiceKind::Stateless)
    }

    /// State per key. `exclusive` handlers of one key run one at a time.
    /// `shared` handlers run at once and only read.
    pub fn keyed(name: &str) -> Self {
        Self::new(name, ServiceKind::Keyed)
    }

    /// One `run` per key, and `shared` handlers that interact with it.
    pub fn workflow(name: &str) -> Self {
        Self::new(name, ServiceKind::Workflow)
    }

    pub fn handler<I, O, F, Fut>(self, name: &str, function: F) -> Self
    where
        I: Payload,
        O: Payload,
        F: Fn(HandlerContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, HandlerError>> + Send + 'static,
    {
        self.add(name, None, function)
    }

    pub fn exclusive<I, O, F, Fut>(self, name: &str, function: F) -> Self
    where
        I: Payload,
        O: Payload,
        F: Fn(HandlerContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, HandlerError>> + Send + 'static,
    {
        self.add(name, Some(HandlerAccess::Exclusive), function)
    }

    pub fn shared<I, O, F, Fut>(self, name: &str, function: F) -> Self
    where
        I: Payload,
        O: Payload,
        F: Fn(HandlerContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, HandlerError>> + Send + 'static,
    {
        self.add(name, Some(HandlerAccess::Shared), function)
    }

    pub fn run<I, O, F, Fut>(self, name: &str, function: F) -> Self
    where
        I: Payload,
        O: Payload,
        F: Fn(HandlerContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, HandlerError>> + Send + 'static,
    {
        self.add(name, Some(HandlerAccess::WorkflowRun), function)
    }

    pub fn options(mut self, options: ServiceOptions) -> Self {
        self.options = options;
        self
    }

    /// Overrides the service options for one handler.
    pub fn handler_options(mut self, handler: &str, options: ServiceOptions) -> Self {
        self.handler_options.push((handler.to_owned(), options));
        self
    }

    /// Only other handlers can call this service.
    pub fn private(mut self) -> Self {
        self.ingress_private = true;
        self
    }

    fn add<I, O, F, Fut>(mut self, name: &str, access: Option<HandlerAccess>, function: F) -> Self
    where
        I: Payload,
        O: Payload,
        F: Fn(HandlerContext, I) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, HandlerError>> + Send + 'static,
    {
        let function = Arc::new(function);
        // Everything runs in the attempt's task, which contains a panic.
        let function = move |context, body| -> HandlerFuture {
            let function = function.clone();
            Box::pin(async move {
                // A retry cannot repair input that does not decode.
                let input = I::decode(body)
                    .map_err(|error| HandlerError::terminal(400, error.to_string()))?;
                Ok(function(context, input).await?.encode()?)
            })
        };
        self.handlers.push(HandlerEntry {
            name: name.to_owned(),
            access,
            content_type: O::CONTENT_TYPE,
            options: ServiceOptions::default(),
            function: Box::new(function),
        });
        self
    }

    fn build(mut self) -> Result<(ServiceDefinition, HashMap<String, Handler>), InvalidEndpoint> {
        for (name, options) in self.handler_options {
            let entry = self
                .handlers
                .iter_mut()
                .find(|entry| entry.name == name)
                .ok_or(InvalidEndpoint::UnknownHandler(name))?;
            entry.options = options;
        }
        let mut definitions = Vec::with_capacity(self.handlers.len());
        let mut functions = HashMap::with_capacity(self.handlers.len());
        for entry in self.handlers {
            definitions.push(HandlerDefinition {
                name: HandlerName::parse(entry.name.clone())
                    .map_err(|InvalidName| InvalidEndpoint::Name(entry.name.clone()))?,
                access: entry.access,
                input: None,
                output: entry.content_type.map(|content_type| HandlerOutput {
                    set_content_type_if_empty: false,
                    content_type: Some(content_type.to_owned()),
                    json_schema: None,
                }),
                options: entry.options,
            });
            if functions
                .insert(entry.name.clone(), entry.function)
                .is_some()
            {
                return Err(InvalidEndpoint::Duplicate(entry.name));
            }
        }
        let definition = ServiceDefinition {
            name: ServiceName::parse(self.name.clone())
                .map_err(|InvalidName| InvalidEndpoint::Name(self.name))?,
            kind: self.kind,
            handlers: definitions,
            options: self.options,
            ingress_private: self.ingress_private,
        };
        Ok((definition, functions))
    }
}
