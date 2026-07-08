use serde::de::DeserializeOwned;
use serde::{Serialize, Serializer};
use std::time::Duration;

use rand::Rng;

#[derive(Debug, thiserror::Error)]
pub enum HandlerError {
    #[error("invalid payload: {0}")]
    InvalidPayload(String),
    #[error("handler execution failed: {0}")]
    ExecutionFailed(#[from] anyhow::Error),
    #[error("transient failure, safe to retry: {0}")]
    Transient(String),
    #[error("permanent failure, do not retry: {0}")]
    Permanent(String),
}

impl Clone for HandlerError {
    fn clone(&self) -> Self {
        match self {
            Self::InvalidPayload(message) => Self::InvalidPayload(message.clone()),
            Self::ExecutionFailed(error) => {
                Self::ExecutionFailed(anyhow::anyhow!(error.to_string()))
            }
            Self::Transient(message) => Self::Transient(message.clone()),
            Self::Permanent(message) => Self::Permanent(message.clone()),
        }
    }
}

impl Serialize for HandlerError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct ErrorBody<'a> {
            kind: &'a str,
            message: String,
            retryable: bool,
        }

        let (kind, retryable) = match self {
            Self::InvalidPayload(_) => ("invalid_payload", false),
            Self::ExecutionFailed(_) => ("execution_failed", false),
            Self::Transient(_) => ("transient", true),
            Self::Permanent(_) => ("permanent", false),
        };

        ErrorBody {
            kind,
            message: self.to_string(),
            retryable,
        }
        .serialize(serializer)
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskOutput(pub serde_json::Value);

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    /// Maximum number of attempts total, including the first attempt.
    /// A value of 1 means "try once, never retry."
    pub max_attempts: u32,
    /// Base delay for exponential backoff.
    pub base_delay: Duration,
    /// Maximum deterministic delay cap.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_delay: Duration::from_secs(5),
            max_delay: Duration::from_secs(3600),
        }
    }
}

impl RetryPolicy {
    /// Calculates exponential backoff for `attempt` (0 = after first failure).
    ///
    /// The deterministic part is `min(base_delay * 2^attempt, max_delay)`.
    /// Random jitter in `[0, base_delay)` is then added after that cap, so the
    /// deterministic delay is capped but the total delay may exceed `max_delay`
    /// by less than one base delay. Jitter prevents simultaneous failures from
    /// retrying in lockstep against a recovering downstream service.
    pub fn backoff_duration(&self, attempt: u32) -> Duration {
        let multiplier = if attempt >= u32::BITS {
            u32::MAX
        } else {
            1_u32 << attempt
        };
        let deterministic = self
            .base_delay
            .saturating_mul(multiplier)
            .min(self.max_delay);
        let base_nanos = self.base_delay.as_nanos();
        let jitter = if base_nanos == 0 {
            Duration::ZERO
        } else {
            let jitter_nanos = rand::thread_rng().gen_range(0..base_nanos);
            Duration::from_nanos(jitter_nanos.min(u64::MAX as u128) as u64)
        };

        deterministic.saturating_add(jitter)
    }
}

/// Type-safe handler API for implementors.
///
/// `TaskHandler` lets each handler declare the concrete payload it expects,
/// while `ErasedHandler` below is the object-safe trait stored as `dyn` in the
/// registry because associated payload types are not suitable for heterogeneous
/// runtime storage.
#[async_trait::async_trait]
pub trait TaskHandler: Send + Sync {
    type Payload: DeserializeOwned + Send;

    async fn execute(&self, payload: Self::Payload) -> Result<TaskOutput, HandlerError>;

    fn retry_policy(&self) -> RetryPolicy {
        RetryPolicy::default()
    }
}

/// Dyn-compatible handler API used by the registry.
///
/// This trait erases each handler's concrete payload type at the storage
/// boundary. The blanket impl deserializes JSON into the typed payload, then
/// calls the implementor's `TaskHandler::execute`.
#[async_trait::async_trait]
pub trait ErasedHandler: Send + Sync {
    async fn execute_erased(&self, payload: serde_json::Value) -> Result<TaskOutput, HandlerError>;

    fn retry_policy_erased(&self) -> RetryPolicy;
}

#[async_trait::async_trait]
impl<T> ErasedHandler for T
where
    T: TaskHandler + Send + Sync,
{
    async fn execute_erased(&self, payload: serde_json::Value) -> Result<TaskOutput, HandlerError> {
        let payload = serde_json::from_value::<T::Payload>(payload)
            .map_err(|error| HandlerError::InvalidPayload(error.to_string()))?;

        self.execute(payload).await
    }

    fn retry_policy_erased(&self) -> RetryPolicy {
        self.retry_policy()
    }
}
