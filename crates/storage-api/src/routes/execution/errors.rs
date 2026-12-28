use axum::{
    Json,
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use execution_provider::{
    constants::ERROR_CODE_HEADER,
    errors::{ExecutionError, InvalidRequest},
};
use serde::Serialize;

pub(super) struct ExecutionApiError(pub ExecutionError);

impl From<ExecutionError> for ExecutionApiError {
    fn from(error: ExecutionError) -> Self {
        Self(error)
    }
}

impl From<InvalidRequest> for ExecutionApiError {
    fn from(error: InvalidRequest) -> Self {
        Self(error.into())
    }
}

#[derive(Serialize)]
struct ErrorBody {
    message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    restate_code: Option<&'static str>,
}

impl IntoResponse for ExecutionApiError {
    fn into_response(self) -> Response {
        use ExecutionError as E;
        if let E::Storage(error) = &self.0 {
            tracing::warn!(label = error.label(), class = ?error.class(), kind = ?error.attempt_kind(), phase = ?error.deadline_phase(),
                reason = error.attempt_failure().map(|failure| failure.reason()), "execution storage request failed");
        }
        let error_code = self.0.code();
        let (status, message, code) = match self.0 {
            E::NotFound => (StatusCode::NOT_FOUND, "invocation not found", None),
            E::ServiceNotFound | E::HandlerNotFound => {
                (StatusCode::NOT_FOUND, "handler not found", None)
            }
            E::JournalMismatch => (StatusCode::INTERNAL_SERVER_ERROR, "invalid journal", None),
            E::Fenced | E::Capacity => (
                StatusCode::SERVICE_UNAVAILABLE,
                "execution unavailable",
                None,
            ),
            E::EntryTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "journal limit exceeded",
                None,
            ),
            E::NamespaceNotFound => (StatusCode::NOT_FOUND, "namespace not found", None),
            E::EndpointNotFound => (StatusCode::NOT_FOUND, "deployment not found", None),
            E::InvalidRequest(InvalidRequest::BreakingChange) => (
                StatusCode::CONFLICT,
                "[META0006] Service type cannot be changed across revisions.",
                Some("META0006"),
            ),
            E::InvalidRequest(InvalidRequest::Deleting) => {
                (StatusCode::CONFLICT, "namespace is being deleted", None)
            }
            E::InvalidRequest(InvalidRequest::StillRunning) => {
                (StatusCode::CONFLICT, "invocation has not completed", None)
            }
            E::InvalidRequest(InvalidRequest::WorkflowRestart) => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "workflow runs cannot be restarted",
                None,
            ),
            E::InvalidRequest(_) => (StatusCode::BAD_REQUEST, "invalid request", None),
            E::ProtocolViolation(_) => {
                (StatusCode::BAD_REQUEST, "invalid discovery response", None)
            }
            E::EndpointUnavailable(_) => {
                (StatusCode::BAD_GATEWAY, "endpoint discovery failed", None)
            }
            E::UnknownOutcome | E::Storage(_) => {
                (StatusCode::SERVICE_UNAVAILABLE, "storage unavailable", None)
            }
            E::SecondWaveUnplanned | E::Codec(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid catalog state",
                None,
            ),
        };
        (
            status,
            [
                ("x-restate-error-source", "restate"),
                (ERROR_CODE_HEADER, error_code),
            ],
            Json(ErrorBody {
                message,
                restate_code: code,
            }),
        )
            .into_response()
    }
}

#[derive(Serialize)]
struct IngressErrorBody {
    code: u16,
    message: String,
    source: &'static str,
}

pub(super) fn ingress_error(status: StatusCode, message: impl Into<String>) -> Response {
    let body = IngressErrorBody {
        code: status.as_u16(),
        message: message.into(),
        source: "ingress",
    };
    (
        status,
        [("x-restate-error-source", body.source)],
        Json(body),
    )
        .into_response()
}

pub(super) fn ingress_failure(error: ExecutionError) -> Response {
    use ExecutionError as E;
    let code = error.code();
    let response = match error {
        E::NotFound => ingress_error(StatusCode::NOT_FOUND, "invocation not found"),
        E::InvalidRequest(InvalidRequest::DelayOnCall) => ingress_error(
            StatusCode::BAD_REQUEST,
            "cannot use the delay query parameter with calls. The delay is supported only with \
             sends",
        ),
        E::InvalidRequest(_) | E::ProtocolViolation(_) => {
            ingress_error(StatusCode::BAD_REQUEST, "invalid invocation request")
        }
        E::EntryTooLarge => ingress_error(StatusCode::PAYLOAD_TOO_LARGE, "journal entry too large"),
        other => ExecutionApiError(other).into_response(),
    };
    with_error_code(response, code)
}

pub(super) fn with_error_code(mut response: Response, code: &'static str) -> Response {
    response
        .headers_mut()
        .insert(ERROR_CODE_HEADER, HeaderValue::from_static(code));
    response
}
