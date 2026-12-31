use std::cell::Cell;
use std::fmt::Display;
use std::future::Future;
use tokio::task_local;
use tracing::{Instrument as _, Span};

task_local! {
  static AWS_OPERATION: OperationState;
}

struct OperationState {
  service: &'static str,
  expected: Cell<bool>,
  requests: Cell<u32>,
}

pub fn mark_expected_outcome() {
  let _ = AWS_OPERATION.try_with(|state| state.expected.set(true));
}

#[must_use]
pub fn next_request_index() -> u32 {
  AWS_OPERATION
    .try_with(|state| {
      let index = state.requests.get().saturating_add(1);
      state.requests.set(index);
      index
    })
    .unwrap_or(1)
}

/// Trace the final store result, including response decoding and application retries.
/// Nested helpers in the same service contribute to the outer operation.
pub async fn instrument_operation<F, T, E, Expected>(
  service: &'static str,
  operation: &'static str,
  region: &str,
  resource: &str,
  future: F,
  expected: Expected,
) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
  E: Display,
  Expected: Fn(&E) -> bool,
{
  if AWS_OPERATION
    .try_with(|active| active.service == service)
    .unwrap_or(false)
  {
    return future.await;
  }
  // Separate selectors let workflows independently head sample the two services. Keep the
  // existing exported name for trace queries.
  macro_rules! operation_span {
    ($callsite:literal) => {
      bd_log::otel_info_span_if_parent!(
        $callsite,
        otel.name = "blob_stream.aws",
        rpc.system = "aws-api",
        rpc.service = service,
        blob_stream.operation = operation,
        aws.region = region,
        aws.resource = resource,
        aws.outcome = tracing::field::Empty,
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        aws.details_json = tracing::field::Empty,
      )
    };
  }
  let span = if service == "S3" {
    operation_span!("blob_stream.aws.s3")
  } else {
    operation_span!("blob_stream.aws.dynamodb")
  };
  let state = OperationState {
    service,
    expected: Cell::new(false),
    requests: Cell::new(0),
  };
  // Workflows can select a terminal result without treating retries or expected AWS
  // responses as operation failures. A cancelled operation still closes its span.
  let mut completion = Completion {
    span: span.clone(),
    outcome: "cancelled",
  };
  AWS_OPERATION
    .scope(state, async {
      let result = future.await;
      let expected_error = result.as_ref().err().is_some_and(expected);
      if let Err(error) = &result
        && !expected_error
      {
        completion.outcome = "failure";
        if !span.is_disabled() {
          span.record("otel.status_code", "ERROR");
          span.record(
            "otel.status_description",
            error.to_string().chars().take(1024).collect::<String>(),
          );
        }
      } else {
        completion.outcome = if expected_error || AWS_OPERATION.with(|state| state.expected.get()) {
          "expected"
        } else {
          "success"
        };
        span.record("otel.status_code", "OK");
      }
      result
    })
    .instrument(span.clone())
    .await
}

struct Completion {
  span: Span,
  outcome: &'static str,
}

impl Drop for Completion {
  fn drop(&mut self) {
    self.span.record("aws.outcome", self.outcome);
  }
}

/// Bound an individual diagnostic string without emitting a misleading partial support ID.
#[must_use]
pub fn bounded_diagnostic(value: &str) -> &str {
  if value.len() <= 1_024 {
    value
  } else {
    "[oversized diagnostic omitted]"
  }
}
