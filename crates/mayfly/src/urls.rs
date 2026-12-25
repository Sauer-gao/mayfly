//! A function's own URL: `/_/NAME/…` takes any HTTP request, gives it to the function in Lambda's payload format 2.0,
//! and makes an HTTP answer of what it returns. <https://docs.aws.amazon.com/lambda/latest/dg/urls-invocation.html>

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header, request::Parts};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use http_body_util::{BodyExt, Limited};
use mayfly_wire::MOST_PAYLOAD;
use percent_encoding::percent_decode_str;
use serde_json::{Map, Value, json};
use time::OffsetDateTime;

use crate::server::{Daemon, log, refused, start};

pub async fn call(State(daemon): State<Arc<Daemon>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let Ok(body) = Limited::new(body, MOST_PAYLOAD).collect().await else {
        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
    };
    let whole = parts.uri.path().trim_start_matches("/_/");
    let (name, path) = whole.split_at(whole.find('/').unwrap_or(whole.len()));
    let start = start(&parts.headers, name);
    let id = start.request_id.clone();
    let event = event(&parts, path, &body.to_bytes(), &id, OffsetDateTime::now_utc());
    match daemon.pool.invoke(name, start, event.to_string().as_bytes()).await {
        Err(why) => refused(name, why),
        Ok(reply) if reply.answer.end.failure.is_some() => {
            eprint!("{}", log(&id, &reply));
            (StatusCode::BAD_GATEWAY, "Internal Server Error").into_response()
        }
        Ok(reply) => {
            let mut answer = answer(&reply.answer.payload);
            let restore = reply.waited.as_micros() as u64;
            answer.headers_mut().insert("x-mayfly-restore-us", restore.into());
            answer.headers_mut().insert("x-mayfly-function-us", reply.answer.end.micros.into());
            answer
        }
    }
}

fn joined(headers: &HeaderMap) -> Map<String, Value> {
    let mut all: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (name, value) in headers {
        if let Ok(value) = value.to_str()
            && name != header::COOKIE
        {
            all.entry(name.as_str()).or_default().push(value);
        }
    }
    all.into_iter().map(|(name, values)| (name.to_owned(), values.join(",").into())).collect()
}

fn event(parts: &Parts, path: &str, body: &[u8], id: &str, now: OffsetDateTime) -> Value {
    let path = if path.is_empty() { "/" } else { path };
    let query = parts.uri.query().unwrap_or_default();
    let mut asked: BTreeMap<String, String> = BTreeMap::new();
    for pair in query.split('&').filter(|pair| !pair.is_empty()) {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let plain = |text: &str| {
            let text = text.replace('+', " ");
            percent_decode_str(&text).decode_utf8_lossy().into_owned()
        };
        let value = plain(value);
        asked
            .entry(plain(name))
            .and_modify(|had| *had = format!("{had},{value}"))
            .or_insert(value);
    }
    let cookies = parts.headers.get_all(header::COOKIE).iter().filter_map(|all| all.to_str().ok());
    let cookies: Vec<_> = cookies.flat_map(|all| all.split("; ")).collect();
    let agent = parts.headers.get(header::USER_AGENT).and_then(|agent| agent.to_str().ok());
    let mut event = json!({
        "version": "2.0",
        "routeKey": "$default",
        "rawPath": path,
        "rawQueryString": query,
        "headers": joined(&parts.headers),
        "requestContext": {
            "accountId": "anonymous",
            "http": {
                "method": parts.method.as_str(),
                "path": path,
                "protocol": "HTTP/1.1",
                "userAgent": agent,
            },
            "requestId": id,
            "routeKey": "$default",
            "stage": "$default",
            "timeEpoch": (now.unix_timestamp_nanos() / 1_000_000) as i64,
        },
        "isBase64Encoded": false,
    });
    if !cookies.is_empty() {
        event["cookies"] = json!(cookies);
    }
    if !asked.is_empty() {
        event["queryStringParameters"] = json!(asked);
    }
    match std::str::from_utf8(body) {
        Ok("") => {}
        Ok(text) => event["body"] = text.into(),
        Err(_) => {
            event["body"] = BASE64_STANDARD.encode(body).into();
            event["isBase64Encoded"] = true.into();
        }
    }
    event
}

/// An object with a `statusCode` says the whole answer. Anything else is the body of a good one.
fn answer(payload: &[u8]) -> Response {
    let returned: Value = serde_json::from_slice(payload).unwrap_or_default();
    let Some(status) = returned.get("statusCode") else {
        let body = match returned {
            Value::String(text) => text.into_bytes(),
            _ => payload.to_vec(),
        };
        return ([(header::CONTENT_TYPE, "application/json")], body).into_response();
    };
    let status = status.as_u64().and_then(|status| StatusCode::from_u16(status as u16).ok());
    let body = match (&returned["body"], &returned["isBase64Encoded"]) {
        (Value::String(text), Value::Bool(true)) => BASE64_STANDARD.decode(text).ok(),
        (Value::String(text), _) => Some(text.clone().into_bytes()),
        (Value::Null, _) => Some(Vec::new()),
        (other, _) => Some(other.to_string().into_bytes()),
    };
    let (Some(status), Some(body)) = (status, body) else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let mut answer = Response::new(Body::from(body));
    *answer.status_mut() = status;
    let headers = answer.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    for (name, value) in returned["headers"].as_object().into_iter().flatten() {
        if let (Ok(name), Ok(value)) = (HeaderName::try_from(name), HeaderValue::try_from(text(value))) {
            headers.insert(name, value);
        }
    }
    for cookie in returned["cookies"].as_array().into_iter().flatten() {
        if let Ok(cookie) = HeaderValue::try_from(text(cookie)) {
            headers.append(header::SET_COOKIE, cookie);
        }
    }
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_becomes_an_event() {
        let request = Request::post("/_/f/a%20b?x=1&x=2&y=a+b%21")
            .header("cookie", "a=1; b=2")
            .header("x-one", "1")
            .header("x-one", "2")
            .body(())
            .unwrap();
        let (parts, ()) = request.into_parts();
        let event = event(&parts, "/a%20b", b"\xff\x00", "id", OffsetDateTime::UNIX_EPOCH);
        assert_eq!(event["rawPath"], "/a%20b");
        assert_eq!(event["queryStringParameters"], json!({ "x": "1,2", "y": "a b!" }));
        assert_eq!(event["cookies"], json!(["a=1", "b=2"]));
        assert_eq!(event["headers"], json!({ "x-one": "1,2" }));
        assert_eq!(event["requestContext"]["http"]["method"], "POST");
        assert_eq!((&event["body"], &event["isBase64Encoded"]), (&json!("/wA="), &json!(true)));
    }

    #[test]
    fn what_a_function_returns_becomes_an_answer() {
        let whole = answer(
            br#"{"statusCode":404,"headers":{"X-A":1,"content-type":"text/plain"},"cookies":["a=1","b=2"],"body":"no"}"#,
        );
        assert_eq!(whole.status(), 404);
        assert_eq!(whole.headers()["x-a"], "1");
        assert_eq!(whole.headers()["content-type"], "text/plain");
        assert_eq!(whole.headers().get_all("set-cookie").iter().count(), 2);
        assert_eq!(answer(br#""hi""#).status(), 200);
        assert_eq!(answer(br#"{"statusCode":99999}"#).status(), 502);
        assert_eq!(answer(br#"{"statusCode":200,"isBase64Encoded":true,"body":"*"}"#).status(), 502);
    }
}
