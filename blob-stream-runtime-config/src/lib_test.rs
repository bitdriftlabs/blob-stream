use super::aws_tracing::{instrument_operation, mark_expected_outcome};
use bd_log::test::TraceCapture;
use std::future::{Future as _, pending, poll_fn};
use std::task::Poll;
use tracing::Instrument as _;

#[tokio::test]
async fn parentless_aws_operation_keeps_its_exported_name_and_outcome() {
  let capture = TraceCapture::builder().default_off_roots(true).build();
  let result = capture
    .scope(instrument_operation(
      "S3",
      "GetObject",
      "region",
      "bucket",
      async { Err::<(), _>("failure") },
      |_| false,
    ))
    .await;
  assert_eq!(result, Err("failure"));
  let spans = capture.finish();
  assert_eq!(spans.len(), 1);
  assert_eq!(spans[0].name, "blob_stream.aws");
  assert_eq!(spans[0].parent_span_id.to_bytes(), [0; 8]);
  assert!(
    spans[0]
      .attributes
      .iter()
      .any(|attr| { attr.key.as_str() == "aws.outcome" && attr.value.as_str() == "failure" })
  );
}

#[tokio::test]
async fn aws_operation_records_final_outcome_and_preserves_parentage() {
  for (result, expected_outcome) in [
    (Ok(7), "success"),
    (Err("expected"), "expected"),
    (Err("failure"), "failure"),
  ] {
    let capture = TraceCapture::new();
    let parent = capture.in_scope(|| bd_log::otel_info_span!("handoff"));
    let operation = instrument_operation(
      "DynamoDB",
      "outer",
      "region",
      "table",
      async {
        instrument_operation(
          "DynamoDB",
          "inner",
          "region",
          "table",
          async {
            if result == Err("expected") {
              mark_expected_outcome();
            }
            drop(bd_log::otel_info_span_if_parent!("request"));
            result
          },
          |_| false,
        )
        .await
      },
      |error| *error == "expected",
    );
    assert_eq!(
      capture.scope(operation.instrument(parent.clone())).await,
      result
    );
    drop(parent);
    let spans = capture.finish();
    assert_eq!(spans.len(), 3, "{spans:?}");
    let parent = spans.iter().find(|span| span.name == "handoff").unwrap();
    let root = spans
      .iter()
      .find(|span| span.name == "blob_stream.aws")
      .unwrap();
    let request = spans.iter().find(|span| span.name == "request").unwrap();
    assert_eq!(root.parent_span_id, parent.span_context.span_id());
    assert_eq!(request.parent_span_id, root.span_context.span_id());
    assert_eq!(root.span_context.trace_id(), parent.span_context.trace_id());
    assert!(root.attributes.iter().any(|attr| {
      attr.key.as_str() == "aws.outcome" && attr.value.as_str() == expected_outcome
    }));
    assert_eq!(
      format!("{:?}", root.status).starts_with("Error"),
      expected_outcome == "failure"
    );
  }
}

#[tokio::test]
async fn aws_operation_records_cancellation_on_the_span() {
  let capture = TraceCapture::new();
  let parent = capture.in_scope(|| bd_log::otel_info_span!("caller"));
  {
    let mut operation = std::pin::pin!(
      capture.scope(
        instrument_operation(
          "S3",
          "GetObject",
          "region",
          "bucket",
          pending::<Result<(), &str>>(),
          |_| false,
        )
        .instrument(parent.clone()),
      ),
    );
    assert_eq!(
      poll_fn(|task| Poll::Ready(operation.as_mut().poll(task))).await,
      Poll::Pending
    );
  }
  drop(parent);
  let spans = capture.finish();
  assert_eq!(spans.len(), 2);
  let operation = spans
    .iter()
    .find(|span| span.name == "blob_stream.aws")
    .unwrap();
  assert!(
    operation
      .attributes
      .iter()
      .any(|attr| { attr.key.as_str() == "aws.outcome" && attr.value.as_str() == "cancelled" })
  );
}
