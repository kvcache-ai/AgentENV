use agentenv_domain::BuildErrorReason;
use anyhow::Error as AnyhowError;
use thiserror::Error;

use crate::repository::RepositoryError;

pub type TemplateBuildResult<T> = Result<T, TemplateBuildError>;

#[derive(Debug, Error)]
#[error("{reason}")]
pub(super) struct TemplateBuildFailure {
    pub reason: BuildErrorReason,
}

impl TemplateBuildFailure {
    pub(super) fn new(message: impl Into<String>) -> Self {
        Self {
            reason: BuildErrorReason::new(message),
        }
    }

    pub(super) fn with_step(message: impl Into<String>, step: impl Into<String>) -> Self {
        Self {
            reason: BuildErrorReason::with_step(message, step),
        }
    }
}

pub(super) fn command_output_suffix(stdout: &str, stderr: &str) -> String {
    let stderr = stderr.trim();
    if !stderr.is_empty() {
        return format!("; stderr: {stderr}");
    }
    let stdout = stdout.trim();
    if !stdout.is_empty() {
        return format!("; stdout: {stdout}");
    }
    String::new()
}

/// Failure returned by the template snapshot baking engine ([`super::TemplateBuilder`]).
#[derive(Debug, Error)]
pub enum TemplateBuildError {
    #[error("invalid template build input: {0}")]
    InvalidInput(String),

    #[error("template build failed: {0}")]
    Failed(BuildErrorReason),

    #[error(transparent)]
    Repository(#[from] RepositoryError),

    #[error("template build failed: {0}")]
    Internal(#[source] AnyhowError),
}

impl TemplateBuildError {
    pub fn invalid_input(reason: impl Into<String>) -> Self {
        Self::InvalidInput(reason.into())
    }

    pub(super) fn from_runner(error: AnyhowError, operation: &'static str) -> Self {
        if let Some(failure) = error
            .chain()
            .find_map(|cause| cause.downcast_ref::<TemplateBuildFailure>())
        {
            return Self::Failed(failure.reason.clone());
        }
        Self::Internal(error.context(operation))
    }
}
