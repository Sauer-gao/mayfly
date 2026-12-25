//! The Lambda Runtime API, version 2018-06-01, as AWS's runtimes call it, with the two calls of the snapshot protocol
//! that its Python, Java and .NET runtimes make when `AWS_LAMBDA_INITIALIZATION_TYPE` is `snap-start`.
//! <https://docs.aws.amazon.com/lambda/latest/dg/runtimes-api.html>

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use bytes::Bytes;
use http_body_util::{BodyExt, LengthLimitError, Limited};
use mayfly_wire::MOST_PAYLOAD;
use mayfly_wire::v1::Failure;

use crate::inside::{Inside, Outcome, failure};

const ERROR_TYPE: &str = "lambda-runtime-function-error-type";

pub fn router(inside: Arc<Inside>) -> Router {
    Router::new()
        .route("/2018-06-01/runtime/invocation/next", get(next))
        .route("/2018-06-01/runtime/invocation/{id}/response", post(response))
        .route("/2018-06-01/runtime/invocation/{id}/error", post(error))
        .route("/2018-06-01/runtime/init/error", post(init_error))
        .route("/2018-06-01/runtime/restore/next", get(restore_next))
        .route("/2018-06-01/runtime/restore/error", post(init_error))
        .layer(DefaultBodyLimit::disable())
        .with_state(inside)
}

async fn next(State(inside): State<Arc<Inside>>) -> Response {
    inside.settle(false);
    let event = inside.next().await;
    let deadline = SystemTime::now() + Duration::from_millis(event.start.timeout_ms);
    let deadline = deadline.duration_since(UNIX_EPOCH).unwrap_or_default();
    let mut answer = Response::new(Body::from(event.payload));
    let headers = answer.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert("lambda-runtime-deadline-ms", (deadline.as_millis() as u64).into());
    for (name, value) in [
        ("lambda-runtime-aws-request-id", event.start.request_id),
        ("lambda-runtime-invoked-function-arn", event.start.function_arn),
        ("lambda-runtime-trace-id", event.start.trace_id),
        ("lambda-runtime-client-context", event.start.client_context),
    ] {
        if !value.is_empty()
            && let Ok(value) = HeaderValue::try_from(value)
        {
            headers.insert(HeaderName::from_static(name), value);
        }
    }
    answer
}

async fn response(
    State(inside): State<Arc<Inside>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let content_type = text(&headers, header::CONTENT_TYPE.as_str())
        .unwrap_or_else(|| "application/json".to_owned());
    match Limited::new(body, MOST_PAYLOAD).collect().await {
        Ok(whole) => {
            let payload = whole.to_bytes();
            said(inside.answer(&id, Outcome::Answered { payload, content_type }))
        }
        Err(problem) if problem.is::<LengthLimitError>() => {
            let kind = "Function.ResponseSizeTooLarge";
            let message = format!(
                "Response payload size exceeded maximum allowed payload size ({MOST_PAYLOAD} bytes)."
            );
            inside.answer(&id, Outcome::Failed(failure(kind, message.clone())));
            refuse(StatusCode::PAYLOAD_TOO_LARGE, "RequestEntityTooLarge", &message)
        }
        Err(problem) => refuse(StatusCode::BAD_REQUEST, "InvalidRequest", &problem.to_string()),
    }
}

async fn error(
    State(inside): State<Arc<Inside>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    said(inside.answer(&id, Outcome::Failed(theirs(&headers, body))))
}

/// The function could not start, or could not go on after it was forked.
async fn init_error(
    State(inside): State<Arc<Inside>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    inside.fail(theirs(&headers, body));
    said(true)
}

/// Holds the function from the end of its own before-snapshot hooks until its machine is a fork.
async fn restore_next(State(inside): State<Arc<Inside>>) -> Response {
    inside.settle(true);
    let mut restored = inside.restored.subscribe();
    let _ = restored.wait_for(|restored| *restored).await;
    StatusCode::OK.into_response()
}

fn text(headers: &HeaderMap, name: &str) -> Option<String> {
    Some(headers.get(name)?.to_str().ok()?.to_owned())
}

fn theirs(headers: &HeaderMap, body: Bytes) -> Failure {
    Failure {
        kind: text(headers, ERROR_TYPE).unwrap_or_else(|| "Unhandled".to_owned()),
        body: body.into(),
    }
}

fn said(accepted: bool) -> Response {
    if accepted {
        return (
            StatusCode::ACCEPTED,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"status":"OK"}"#,
        )
            .into_response();
    }
    refuse(StatusCode::BAD_REQUEST, "InvalidRequestID", "Invalid request ID")
}

fn refuse(status: StatusCode, kind: &str, message: &str) -> Response {
    let body = serde_json::json!({ "errorType": kind, "errorMessage": message }).to_string();
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}
