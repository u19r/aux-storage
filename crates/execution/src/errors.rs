use execution_provider::errors::RunFailure;

pub(crate) enum AttemptError {
    Failed,
    Reported(RunFailure),
    Abandoned,
}
