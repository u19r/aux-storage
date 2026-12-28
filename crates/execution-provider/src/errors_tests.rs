use super::errors::{ExecutionError, InvalidRequest};

#[test]
fn given_each_error_when_it_crosses_a_process_then_its_kind_survives() {
    let codes = [
        "not-found",
        "fenced",
        "entry-too-large",
        "journal-mismatch",
        "capacity",
        "service-not-found",
        "handler-not-found",
        "endpoint-unavailable",
        "namespace-not-found",
        "endpoint-not-found",
        "unknown-outcome",
        "protocol-violation",
        "codec",
        "second-wave",
        "storage",
    ];
    for code in codes {
        let error = ExecutionError::from_code(code);
        assert_eq!(error.map(|error| error.code()), Some(code));
    }
    assert!(ExecutionError::from_code("later-version").is_none());
}

#[test]
fn given_each_invalid_request_when_it_crosses_a_process_then_it_is_the_same() {
    use InvalidRequest as I;
    // This match fails to compile when a new variant needs a code.
    let next = |request: I| match request {
        I::Body => Some(I::Path),
        I::Path => Some(I::Delay),
        I::Delay => Some(I::DelayOnCall),
        I::DelayOnCall => Some(I::Namespace),
        I::Namespace => Some(I::Address),
        I::Address => Some(I::HostedEndpoint),
        I::HostedEndpoint => Some(I::Headers),
        I::Headers => Some(I::BreakingChange),
        I::BreakingChange => Some(I::CatalogLimit),
        I::CatalogLimit => Some(I::Deleting),
        I::Deleting => Some(I::StillRunning),
        I::StillRunning => Some(I::WorkflowRestart),
        I::WorkflowRestart => None,
    };
    for request in std::iter::successors(Some(I::Body), |request| next(*request)) {
        let code = ExecutionError::from(request).code();
        assert!(matches!(
            ExecutionError::from_code(code),
            Some(ExecutionError::InvalidRequest(same)) if same == request
        ));
    }
}
