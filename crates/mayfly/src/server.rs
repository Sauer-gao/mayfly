//! The part of AWS Lambda's HTTP API that makes, changes, invokes, lists and removes functions, as the AWS CLI, the SDKs
//! and Terraform call it when they are given this daemon as their endpoint. <https://docs.aws.amazon.com/lambda/latest/api/>

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post, put};
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use mayfly_wire::MOST_PAYLOAD;
use mayfly_wire::v1::InvokeStart;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use uuid::Uuid;
use virtax::NetworkId;

use crate::functions::{self, Function, KEEPS, Spec, Starts, arn};
use crate::pool::{Making, Pool, Refused, Reply};
use crate::{sigv4, urls};

/// A function's code comes in its request, in base64: up to 50 MB of it, as Lambda has it.
const MOST_REQUEST: usize = 70 * 1024 * 1024;

/// How much of a function's log an answer carries, as Lambda has it.
const MOST_TAIL: usize = 4096;

pub struct Settings {
    pub keys: Option<sigv4::Keys>,
    pub network: Option<NetworkId>,
    pub urls: bool,
}

pub struct Daemon {
    pub pool: Arc<Pool>,
    pub settings: Settings,
}

type Shared = State<Arc<Daemon>>;

pub fn router(daemon: Arc<Daemon>) -> Router {
    let functions = "/2015-03-31/functions";
    let api = Router::new()
        .route(functions, get(list).post(create))
        .route("/2015-03-31/functions/", get(list).post(create))
        .route("/2015-03-31/functions/{name}", get(describe).delete(remove))
        .route(
            "/2015-03-31/functions/{name}/configuration",
            get(configuration).put(update_configuration),
        )
        .route("/2015-03-31/functions/{name}/versions", get(versions))
        .route("/2020-06-30/functions/{name}/code-signing-config", get(code_signing))
        .route("/2017-03-31/tags/{arn}", get(tags).post(tag).delete(untag))
        .route("/2015-03-31/functions/{name}/code", put(update_code))
        .route("/2015-03-31/functions/{name}/invocations", post(invoke))
        .layer(middleware::from_fn_with_state(daemon.clone(), signed));
    let mut router = Router::new().route("/healthz", get(async || "ok\n")).merge(api);
    if daemon.settings.urls {
        router = router
            .route("/_/{name}", any(urls::call))
            .route("/_/{name}/", any(urls::call))
            .route("/_/{name}/{*path}", any(urls::call));
    }
    router.layer(DefaultBodyLimit::max(MOST_REQUEST)).with_state(daemon)
}

/// Passes on a request only when it is signed with the daemon's keys, when it has any.
async fn signed(State(daemon): Shared, request: Request, next: Next) -> Response {
    let Some(keys) = &daemon.settings.keys else { return next.run(request).await };
    let (parts, body) = request.into_parts();
    let body = match Limited::new(body, MOST_REQUEST).collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return too_large(MOST_REQUEST),
    };
    let now = OffsetDateTime::now_utc();
    match sigv4::check(keys, &parts.method, &parts.uri, &parts.headers, &body, now) {
        Ok(()) => next.run(Request::from_parts(parts, Body::from(body))).await,
        Err(why) => refuse(StatusCode::FORBIDDEN, "InvalidSignatureException", why),
    }
}

/// A failure as Lambda's API gives one.
pub fn refuse(status: StatusCode, kind: &'static str, message: &str) -> Response {
    let who = if status.is_server_error() { "Service" } else { "User" };
    let mut answer = axum::Json(json!({ "Type": who, "Message": message })).into_response();
    *answer.status_mut() = status;
    answer.headers_mut().insert("x-amzn-errortype", HeaderValue::from_static(kind));
    answer
}

fn too_large(most: usize) -> Response {
    let message = format!("Request must be smaller than {most} bytes for this operation");
    refuse(StatusCode::PAYLOAD_TOO_LARGE, "RequestTooLargeException", &message)
}

fn no_function(name: &str) -> Response {
    let message = format!("Function not found: {}", arn(name));
    refuse(StatusCode::NOT_FOUND, "ResourceNotFoundException", &message)
}

fn invalid(message: &str) -> Response {
    refuse(StatusCode::BAD_REQUEST, "InvalidParameterValueException", message)
}

/// How a request that got no answer from a function is refused.
pub fn refused(name: &str, refused: Refused) -> Response {
    match refused {
        Refused::NoSuchFunction => no_function(name),
        Refused::NotReady(making) => {
            let state = if making.failed.is_some() { "Failed" } else { "Pending" };
            let message = format!(
                "The operation cannot be performed at this time. The function is currently in the \
                 following state: {state}"
            );
            refuse(StatusCode::CONFLICT, "ResourceConflictException", &message)
        }
        Refused::TooMany => {
            refuse(StatusCode::TOO_MANY_REQUESTS, "TooManyRequestsException", "Rate Exceeded.")
        }
        Refused::Problem(problem) => {
            eprintln!("mayfly: {name}: {problem}");
            let status = StatusCode::INTERNAL_SERVER_ERROR;
            refuse(status, "ServiceException", &problem.to_string())
        }
    }
}

/// A function may be named by its name, its ARN or a part of it, each with a version after it or not. There is one
/// version to call: the newest.
fn plain(name: &str) -> &str {
    let name = name.rsplit_once("function:").map_or(name, |(_, name)| name);
    name.split_once(':').map_or(name, |(name, _)| name)
}

fn is_name(name: &str) -> bool {
    let fits = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
    (1..=40).contains(&name.len()) && name.bytes().all(fits)
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Code {
    zip_file: Option<String>,
    image_uri: Option<String>,
    s3_bucket: Option<String>,
    /// A version of the function that has the code already, and the image it is in.
    #[serde(skip)]
    had: Option<(String, functions::Code)>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Environment {
    variables: BTreeMap<String, String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct ImageConfig {
    entry_point: Vec<String>,
    command: Vec<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct Create {
    function_name: String,
    runtime: String,
    handler: String,
    code: Code,
    timeout: Option<u64>,
    memory_size: Option<u64>,
    environment: Environment,
    image_config: ImageConfig,
    layers: Vec<String>,
    snap_start: SnapStart,
    tags: BTreeMap<String, String>,
    role: String,
    description: String,
    architectures: Vec<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
struct SnapStart {
    apply_on: String,
}

/// The tag that says how many forks of a function wait ahead of requests: `2`, or `1-6` for as many as its requests
/// make worth it.
const STANDBY: &str = "mayfly:standby";

/// The tag that says how many failed requests of a function are kept to be run again. 0 keeps none.
const FAILURES: &str = "mayfly:keep-failures";

/// The tag with which a function is not started once ahead, for one whose start is not to be repeated.
const REHEARSES: (&str, &str) = ("mayfly:rehearse", "no");

/// What SnapStart applies to when it is on. Every version is a published one here.
const PUBLISHED: &str = "PublishedVersions";

/// The tag without which a Node function has no SnapStart, and the value it takes.
const REPEATS: (&str, &str) = ("mayfly:repeats-randomness", "accepted");

/// Node seeds its random numbers as it starts, in its own memory, and nothing in it asks for new ones after a restore.
const NODE_REPEATS: &str = "With SnapStart, every request of a Node function would get the same crypto.randomUUID(), \
    crypto.randomBytes(), crypto.getRandomValues(), Math.random() and TLS secrets. Lambda has no SnapStart for Node. \
    If the function needs none of these, say so with the tag mayfly:repeats-randomness=accepted";

/// The image AWS publishes for a runtime of Lambda's.
fn base_image(runtime: &str) -> Option<String> {
    let (language, version) = match runtime.strip_suffix(".x").unwrap_or(runtime) {
        custom if custom.starts_with("provided.") => ("provided", custom.split_once('.')?.1),
        named => named.split_at(named.find(|c: char| c.is_ascii_digit())?),
    };
    let known = ["python", "nodejs", "java", "dotnet", "ruby", "provided"];
    known.contains(&language).then(|| format!("public.ecr.aws/lambda/{language}:{version}"))
}

fn unzip(text: &str) -> Result<Vec<u8>, &'static str> {
    BASE64_STANDARD.decode(text).map_err(|_| "Could not unzip uploaded file. It is not base64.")
}

fn range(text: &str) -> Option<(usize, usize)> {
    let (least, most) = text.split_once('-').unwrap_or((text, text));
    let (least, most) = (least.trim().parse().ok()?, most.trim().parse().ok()?);
    (least <= most).then_some((least, most))
}

fn spec(asks: Create, network: Option<NetworkId>) -> Result<Spec, String> {
    if !is_name(&asks.function_name) {
        return Err("FunctionName is 1 to 40 letters, digits, - and _".into());
    }
    if !asks.layers.is_empty() || asks.code.s3_bucket.is_some() {
        return Err("mayfly takes code as ZipFile or ImageUri, and no layers".into());
    }
    if asks.architectures.iter().any(|it| it != "x86_64") {
        return Err("mayfly runs functions for x86_64".into());
    }
    let (image, zip, code) = match (asks.code.image_uri, asks.code.zip_file, asks.code.had) {
        (None, None, Some((image, code))) => (image, Vec::new(), code),
        (Some(image), None, _) => (image, Vec::new(), functions::Code::default()),
        (None, Some(zip), _) => {
            let image = base_image(&asks.runtime).ok_or_else(|| {
                format!("mayfly knows no image for the runtime {:?}", asks.runtime)
            })?;
            let zip = unzip(&zip)?;
            let sha256 = BASE64_STANDARD.encode(Sha256::digest(&zip));
            let bytes = zip.len() as u64;
            (image, zip, functions::Code { sha256, bytes, on: None })
        }
        _ => return Err("Code is either a ZipFile or an ImageUri".into()),
    };
    let memory_mib = asks.memory_size.unwrap_or(128);
    let timeout = asks.timeout.unwrap_or(3);
    if !(128..=10240).contains(&memory_mib) || !(1..=900).contains(&timeout) {
        return Err("MemorySize is 128 to 10240 and Timeout is 1 to 900".into());
    }
    let number = |tag: &str, or: usize| {
        let given = asks.tags.get(tag).map_or(Ok(or), |text| text.parse());
        given.map_err(|_| format!("the tag {tag} is a number"))
    };
    let keeps = number(FAILURES, KEEPS)?;
    let (standby, standby_most) = match asks.tags.get(STANDBY).map(|tag| range(tag)) {
        None => (0, 0),
        Some(Some(range)) => range,
        Some(None) => return Err(format!("the tag {STANDBY} is a number, or two as in 1-6")),
    };
    let starts = match asks.snap_start.apply_on.as_str() {
        "" | "None" => Starts::InFork,
        PUBLISHED => Starts::BeforePoint,
        other => return Err(format!("SnapStart applies on {PUBLISHED} or None, not {other:?}")),
    };
    let accepted = asks.tags.get(REPEATS.0).is_some_and(|tag| tag == REPEATS.1);
    if starts == Starts::BeforePoint && asks.runtime.starts_with("nodejs") && !accepted {
        return Err(NODE_REPEATS.into());
    }
    let command = match asks.image_config.command {
        command if command.is_empty() && !asks.handler.is_empty() => vec![asks.handler.clone()],
        command => command,
    };
    Ok(Spec {
        name: asks.function_name,
        image,
        command,
        entrypoint: asks.image_config.entry_point,
        zip,
        env: asks.environment.variables,
        memory_mib,
        // Lambda gives a function one processor for each 1,769 MB.
        cpus: memory_mib.div_ceil(1769) as u32,
        timeout: Duration::from_secs(timeout),
        standby,
        standby_most,
        keeps,
        network,
        starts,
        rehearses: asks.tags.get(REHEARSES.0).is_none_or(|tag| tag != REHEARSES.1),
        runtime: asks.runtime,
        handler: asks.handler,
        role: asks.role,
        description: asks.description,
        tags: asks.tags,
        code,
    })
}

/// What is the same for every function, or follows from its name and runtime. Clients that compare what they asked for
/// with what they got look for these.
fn and_always(shown: &mut Value, name: &str, runtime: &str) {
    shown["PackageType"] = if runtime.is_empty() { "Image" } else { "Zip" }.into();
    shown["Architectures"] = json!(["x86_64"]);
    shown["EphemeralStorage"] = json!({ "Size": 512 });
    shown["TracingConfig"] = json!({ "Mode": "PassThrough" });
    shown["LoggingConfig"] =
        json!({ "LogFormat": "Text", "LogGroup": format!("/aws/lambda/{name}") });
}

/// What a function that is being made shows of itself.
fn of_making(making: &Making) -> Value {
    let spec = &making.spec;
    let (state, reason) = match &making.failed {
        None => ("Pending", "The function is being created."),
        Some(why) => ("Failed", why.as_str()),
    };
    let mut shown = json!({
        "FunctionName": spec.name,
        "FunctionArn": arn(&spec.name),
        "Role": spec.role,
        "Description": spec.description,
        "CodeSha256": spec.code.sha256,
        "CodeSize": spec.code.bytes,
        "Environment": { "Variables": spec.env },
        "Runtime": spec.runtime,
        "Handler": spec.handler,
        "MemorySize": spec.memory_mib,
        "Timeout": spec.timeout.as_secs(),
        "SnapStart": snap_start(spec.starts),
        "State": state,
        "StateReason": reason,
        "Version": "$LATEST",
    });
    and_always(&mut shown, &spec.name, &spec.runtime);
    shown
}

fn snap_start(starts: Starts) -> Value {
    match starts {
        Starts::BeforePoint => json!({ "ApplyOn": PUBLISHED, "OptimizationStatus": "On" }),
        Starts::InFork => json!({ "ApplyOn": "None", "OptimizationStatus": "Off" }),
    }
}

fn of_function(daemon: &Daemon, function: &Function) -> Value {
    let modified = function.made.map(OffsetDateTime::from);
    let making = daemon.pool.making(&function.name);
    let (update, reason) = match making.map(|making| making.failed) {
        None => ("Successful", None),
        Some(None) => ("InProgress", None),
        Some(Some(why)) => ("Failed", Some(why)),
    };
    let mut shown = json!({
        "FunctionName": function.name,
        "FunctionArn": function.arn(),
        "Role": function.role,
        "Description": function.description,
        "CodeSha256": function.sha256,
        "CodeSize": function.bytes,
        "RevisionId": function.point.to_string(),
        "Runtime": function.runtime,
        "Handler": function.handler,
        "MemorySize": function.memory_mib,
        "Timeout": function.timeout_ms / 1000,
        "LastModified": modified.and_then(|at| at.format(&Rfc3339).ok()),
        "Environment": { "Variables": function.env },
        "SnapStart": snap_start(function.starts),
        "State": "Active",
        "LastUpdateStatus": update,
        "Version": function.version.to_string(),
    });
    if let Some(reason) = reason {
        shown["LastUpdateStatusReason"] = reason.into();
    }
    and_always(&mut shown, &function.name, &function.runtime);
    shown
}

async fn create(State(daemon): Shared, body: Bytes) -> Response {
    let asks: Create = match serde_json::from_slice(&body) {
        Ok(asks) => asks,
        Err(error) => return invalid(&format!("Could not parse request body: {error}")),
    };
    if daemon.pool.get(&asks.function_name).is_some() {
        let message = format!("Function already exist: {}", asks.function_name);
        return refuse(StatusCode::CONFLICT, "ResourceConflictException", &message);
    }
    let spec = match spec(asks, daemon.settings.network.clone()) {
        Ok(spec) => spec,
        Err(why) => return invalid(&why),
    };
    make(&daemon, spec, StatusCode::CREATED)
}

fn make(daemon: &Daemon, spec: Spec, status: StatusCode) -> Response {
    let name = spec.name.clone();
    if !daemon.pool.make(spec) {
        let message = format!("An update is in progress for resource: {}", arn(&name));
        return refuse(StatusCode::CONFLICT, "ResourceConflictException", &message);
    }
    match daemon.pool.look(&name) {
        (Some(function), _) => (status, axum::Json(of_function(daemon, &function))).into_response(),
        (None, Some(making)) => (status, axum::Json(of_making(&making))).into_response(),
        (None, None) => no_function(&name),
    }
}

/// What a function was asked to be: one that is there, with its code, or one that could not be made.
fn asked_before(daemon: &Daemon, name: &str) -> Option<Create> {
    let of = |old: Spec| Create {
        function_name: old.name,
        // The handler is the command of code that comes in a zip file.
        image_config: match old.runtime.is_empty() {
            true => ImageConfig { entry_point: old.entrypoint, command: old.command },
            false => ImageConfig { entry_point: old.entrypoint, ..ImageConfig::default() },
        },
        runtime: old.runtime,
        handler: old.handler,
        timeout: Some(old.timeout.as_secs()),
        memory_size: Some(old.memory_mib),
        environment: Environment { variables: old.env },
        snap_start: SnapStart {
            apply_on: match old.starts {
                Starts::BeforePoint => PUBLISHED.to_owned(),
                Starts::InFork => String::new(),
            },
        },
        tags: old.tags,
        role: old.role,
        description: old.description,
        code: Code {
            had: old.code.on.is_some().then_some((old.image, old.code)),
            ..Code::default()
        },
        ..Create::default()
    };
    match daemon.pool.look(name) {
        (Some(function), _) => Some(of(function.spec())),
        (None, making) => Some(of((*making?.spec).clone())),
    }
}

async fn update_code(State(daemon): Shared, Path(name): Path<String>, body: Bytes) -> Response {
    let name = plain(&name);
    let Some(mut asks) = asked_before(&daemon, name) else { return no_function(name) };
    let code: Code = match serde_json::from_slice(&body) {
        Ok(code) => code,
        Err(error) => return invalid(&format!("Could not parse request body: {error}")),
    };
    if code.image_uri.is_none() && asks.runtime.is_empty() {
        return invalid("The function is an image. Its code is an ImageUri");
    }
    asks.code = code;
    match spec(asks, daemon.settings.network.clone()) {
        Ok(spec) => make(&daemon, spec, StatusCode::OK),
        Err(why) => invalid(&why),
    }
}

/// What may be changed of a function without its code. What is not there stays.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Changes {
    runtime: Option<String>,
    handler: Option<String>,
    timeout: Option<u64>,
    memory_size: Option<u64>,
    environment: Option<Environment>,
    image_config: Option<ImageConfig>,
    #[serde(default)]
    layers: Vec<String>,
    snap_start: Option<SnapStart>,
    role: Option<String>,
    description: Option<String>,
}

/// A new version with the code of the one before: the machine it is made in starts with a copy of that one's disk.
async fn update_configuration(
    State(daemon): Shared,
    Path(name): Path<String>,
    body: Bytes,
) -> Response {
    let changes: Changes = match serde_json::from_slice(&body) {
        Ok(changes) => changes,
        Err(error) => return invalid(&format!("Could not parse request body: {error}")),
    };
    change(&daemon, plain(&name), StatusCode::OK, |old| {
        if changes.runtime.is_some_and(|runtime| runtime != old.runtime) {
            return Err("Another runtime is another image, without the function's code. Make the \
                        function again"
                .into());
        }
        Ok(Create {
            handler: changes.handler.unwrap_or(old.handler),
            timeout: changes.timeout.or(old.timeout),
            memory_size: changes.memory_size.or(old.memory_size),
            environment: changes.environment.unwrap_or(old.environment),
            image_config: changes.image_config.unwrap_or(old.image_config),
            snap_start: changes.snap_start.unwrap_or(old.snap_start),
            role: changes.role.unwrap_or(old.role),
            description: changes.description.unwrap_or(old.description),
            layers: changes.layers,
            ..old
        })
    })
}

fn change(
    daemon: &Daemon,
    name: &str,
    status: StatusCode,
    changed: impl FnOnce(Create) -> Result<Create, String>,
) -> Response {
    let Some(old) = asked_before(daemon, name) else { return no_function(name) };
    if old.code.had.is_none() {
        return invalid("The function could not be made, so there is no code to keep");
    }
    match changed(old).and_then(|asks| spec(asks, daemon.settings.network.clone())) {
        Ok(spec) => make(daemon, spec, status),
        Err(why) => invalid(&why),
    }
}

async fn tags(State(daemon): Shared, Path(arn): Path<String>) -> Response {
    match asked_before(&daemon, plain(&arn)) {
        Some(function) => axum::Json(json!({ "Tags": function.tags })).into_response(),
        None => no_function(plain(&arn)),
    }
}

/// Tags are kept with the function's point, and mayfly's own say how it is run. So other tags are another version.
async fn tag(State(daemon): Shared, Path(arn): Path<String>, body: Bytes) -> Response {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct Tags {
        tags: BTreeMap<String, String>,
    }
    match serde_json::from_slice(&body) {
        Ok(Tags { tags }) => change(&daemon, plain(&arn), StatusCode::NO_CONTENT, |mut old| {
            old.tags.extend(tags);
            Ok(old)
        }),
        Err(error) => invalid(&format!("Could not parse request body: {error}")),
    }
}

async fn untag(
    State(daemon): Shared,
    Path(arn): Path<String>,
    Query(asks): Query<Vec<(String, String)>>,
) -> Response {
    change(&daemon, plain(&arn), StatusCode::NO_CONTENT, |mut old| {
        old.tags.retain(|name, _| !asks.iter().any(|(is, key)| is == "tagKeys" && key == name));
        Ok(old)
    })
}

/// There is one version to call.
async fn versions(State(daemon): Shared, Path(name): Path<String>) -> Response {
    match shown(&daemon, plain(&name)) {
        Some(shown) => axum::Json(json!({ "Versions": [shown] })).into_response(),
        None => no_function(plain(&name)),
    }
}

/// Nobody signs code here, which AWS says like this.
async fn code_signing(State(daemon): Shared, Path(name): Path<String>) -> Response {
    let name = plain(&name);
    if shown(&daemon, name).is_none() {
        return no_function(name);
    }
    axum::Json(json!({ "FunctionName": name, "CodeSigningConfigArn": "" })).into_response()
}

async fn list(State(daemon): Shared) -> Response {
    let all = daemon.pool.all();
    let all: Vec<_> = all.iter().map(|function| of_function(&daemon, function)).collect();
    axum::Json(json!({ "Functions": all })).into_response()
}

fn shown(daemon: &Daemon, name: &str) -> Option<Value> {
    match daemon.pool.look(name) {
        (Some(function), _) => Some(of_function(daemon, &function)),
        (None, making) => Some(of_making(&making?)),
    }
}

async fn configuration(State(daemon): Shared, Path(name): Path<String>) -> Response {
    match shown(&daemon, plain(&name)) {
        Some(shown) => axum::Json(shown).into_response(),
        None => no_function(plain(&name)),
    }
}

async fn describe(State(daemon): Shared, Path(name): Path<String>) -> Response {
    let name = plain(&name);
    let Some(shown) = shown(&daemon, name) else { return no_function(name) };
    let mut answer = json!({ "Configuration": shown });
    if let Some(function) = daemon.pool.get(name) {
        answer["Code"] = match function.runtime.is_empty() {
            true => json!({ "RepositoryType": "ECR", "ImageUri": function.image }),
            false => json!({ "RepositoryType": "S3" }),
        };
        answer["Tags"] = json!(function.tags);
        // Beyond AWS's API: what this function is on virtax.
        answer["Mayfly"] = json!({
            "Point": function.point.to_string(),
            "Image": function.image,
            "InitMicros": function.init_micros,
            "Steps": function.steps,
            "Starts": function.starts,
            "Standby": [function.standby, function.standby_most],
            "KeepsFailures": function.keeps,
            "Waiting": daemon.pool.waiting(name),
        });
    }
    axum::Json(answer).into_response()
}

async fn remove(State(daemon): Shared, Path(name): Path<String>) -> Response {
    let name = plain(&name);
    match daemon.pool.remove(name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(why) => refused(name, why),
    }
}

/// The lines Lambda writes around what a function wrote.
pub fn log(id: &str, reply: &Reply) -> String {
    let (function, end) = (&reply.function, &reply.answer.end);
    let wrote = String::from_utf8_lossy(&end.log);
    let gap = if wrote.is_empty() || wrote.ends_with('\n') { "" } else { "\n" };
    let ms = end.micros as f64 / 1000.0;
    // As Lambda does, this says nothing of a wait when there was none.
    let waited = match (function.starts, reply.waited().as_secs_f64() * 1000.0) {
        (_, 0.0) => String::new(),
        (Starts::BeforePoint, ms) => format!("Restore Duration: {ms:.2} ms\t"),
        (Starts::InFork, ms) => format!("Init Duration: {ms:.2} ms\t"),
    };
    format!(
        "START RequestId: {id} Version: {}\n{wrote}{gap}END RequestId: {id}\nREPORT RequestId: {id}\t\
         Duration: {ms:.2} ms\tBilled Duration: {} ms\tMemory Size: {} MB\tMax Memory Used: {} MB\t\
         {waited}\n",
        function.version,
        ms.ceil(),
        function.memory_mib,
        end.memory_used / (1024 * 1024),
    )
}

/// A start for a request, with an id of its own.
pub fn start(headers: &HeaderMap, name: &str) -> InvokeStart {
    let text = |name: &str| Some(headers.get(name)?.to_str().ok()?.to_owned());
    let id = Uuid::new_v4();
    let trace = || {
        let at = OffsetDateTime::now_utc().unix_timestamp();
        let (root, parent) = id.simple().to_string().split_at_checked(24).map_or_else(
            || (String::new(), String::new()),
            |(root, _)| (root.to_owned(), Uuid::new_v4().simple().to_string()[..16].to_owned()),
        );
        format!("Root=1-{at:08x}-{root};Parent={parent};Sampled=0")
    };
    let context = text("x-amz-client-context").and_then(|text| BASE64_STANDARD.decode(text).ok());
    InvokeStart {
        request_id: id.to_string(),
        timeout_ms: 0,
        function_arn: arn(name),
        trace_id: text("x-amzn-trace-id").unwrap_or_else(trace),
        client_context: context.and_then(|c| String::from_utf8(c).ok()).unwrap_or_default(),
        clock_micros: 0,
    }
}

async fn invoke(
    State(daemon): Shared,
    Path(name): Path<String>,
    headers: HeaderMap,
    payload: Bytes,
) -> Response {
    let name = plain(&name).to_owned();
    if payload.len() > MOST_PAYLOAD {
        return too_large(MOST_PAYLOAD);
    }
    let payload = if payload.is_empty() { Bytes::from_static(b"{}") } else { payload };
    if let Err(error) = serde_json::from_slice::<serde::de::IgnoredAny>(&payload) {
        let message = format!("Could not parse request body into json: {error}");
        return refuse(StatusCode::BAD_REQUEST, "InvalidRequestContentException", &message);
    }
    let start = start(&headers, &name);
    let id = start.request_id.clone();
    let says = |name: &str, what: &str| headers.get(name).is_some_and(|value| value == what);
    if says("x-amz-invocation-type", "DryRun") {
        return match daemon.pool.get(&name) {
            Some(_) => StatusCode::NO_CONTENT.into_response(),
            None => no_function(&name),
        };
    }
    if says("x-amz-invocation-type", "Event") {
        if let (None, making) = daemon.pool.look(&name) {
            return refused(&name, making.map_or(Refused::NoSuchFunction, Refused::NotReady));
        }
        let accepted = (StatusCode::ACCEPTED, [("x-amzn-requestid", id.clone())]).into_response();
        tokio::spawn(async move {
            match daemon.pool.invoke(name.clone(), start, payload).await {
                Ok(reply) => print!("{}", log(&id, &reply)),
                Err(why) => _ = refused(&name, why),
            }
        });
        return accepted;
    }
    let reply = match daemon.pool.invoke(name.clone(), start, payload).await {
        Ok(reply) => reply,
        Err(why) => return refused(&name, why),
    };
    let mut answer = StatusCode::OK.into_response();
    let mut set = |name: &'static str, value: String| {
        if let Ok(value) = HeaderValue::try_from(value) {
            answer.headers_mut().insert(HeaderName::from_static(name), value);
        }
    };
    set("content-type", "application/json".to_owned());
    set("x-amzn-requestid", id.clone());
    set("x-amz-executed-version", reply.function.version.to_string());
    for (name, value) in reply.says() {
        set(name, value);
    }
    if says("x-amz-log-type", "Tail") {
        let log = log(&id, &reply).into_bytes();
        let tail = &log[log.len().saturating_sub(MOST_TAIL)..];
        set("x-amz-log-result", BASE64_STANDARD.encode(tail));
    }
    *answer.body_mut() = match reply.answer.end.failure {
        Some(failure) => {
            set("x-amz-function-error", "Unhandled".to_owned());
            Body::from(failure.body)
        }
        None => Body::from(reply.answer.payload),
    };
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(plain("hello"), "hello");
        assert_eq!(plain("hello:3"), "hello");
        assert_eq!(plain("arn:aws:lambda:local:000000000000:function:hello"), "hello");
        assert_eq!(plain("arn:aws:lambda:local:000000000000:function:hello:$LATEST"), "hello");
        assert_eq!(plain("000000000000:function:hello"), "hello");
        assert!(is_name("a-b_C9") && !is_name("") && !is_name("a b") && !is_name(&"a".repeat(41)));
    }

    #[test]
    fn images_of_runtimes() {
        let image = |runtime| base_image(runtime);
        assert_eq!(image("python3.13").as_deref(), Some("public.ecr.aws/lambda/python:3.13"));
        assert_eq!(image("nodejs22.x").as_deref(), Some("public.ecr.aws/lambda/nodejs:22"));
        assert_eq!(image("java21").as_deref(), Some("public.ecr.aws/lambda/java:21"));
        let custom = Some("public.ecr.aws/lambda/provided:al2023");
        assert_eq!(image("provided.al2023").as_deref(), custom);
        assert_eq!(image("cobol85"), None);
        assert_eq!(image(""), None);
    }

    #[test]
    fn what_is_asked_of_a_function() {
        let asks = |text: &str| spec(serde_json::from_str(text).unwrap(), None);
        let made = asks(
            r#"{"FunctionName":"f","Runtime":"python3.13","Handler":"app.handler","Role":"r",
                "Code":{"ZipFile":"UEsFBg=="},"MemorySize":2048,"Tags":{"mayfly:standby":"2"}}"#,
        )
        .unwrap();
        assert_eq!((made.cpus, made.standby, made.timeout.as_secs()), (2, 2, 3));
        assert_eq!(made.command, ["app.handler"]);
        assert_eq!(made.zip, b"PK\x05\x06");
        assert_eq!((made.role.as_str(), made.code.bytes), ("r", 4));
        assert_eq!(made.code.sha256.len(), 44);
        assert!(made.code.on.is_none());
        assert_eq!(made.starts, Starts::InFork);
        assert_eq!((range("2"), range("1-6")), (Some((2, 2)), Some((1, 6))));
        assert_eq!((range("6-1"), range("many"), range("-")), (None, None, None));
        assert!(asks(r#"{"FunctionName":"f","Code":{"S3Bucket":"b"}}"#).is_err());
        assert!(asks(r#"{"FunctionName":"f","Code":{}}"#).is_err());
        let arm = r#"{"FunctionName":"f","Code":{"ImageUri":"i"},"Architectures":["arm64"]}"#;
        assert!(asks(arm).is_err());
        assert!(asks(r#"{"FunctionName":"f","Code":{"ImageUri":"i"},"MemorySize":64}"#).is_err());
        assert!(asks(r#"{"FunctionName":"f","Code":{"ImageUri":"i"}}"#).is_ok());
    }

    #[test]
    fn a_point_of_node_is_only_for_who_knows_it_repeats() {
        let asks = |runtime: &str, on: &str, tags: Value| {
            let asks = json!({ "FunctionName": "f", "Runtime": runtime, "Handler": "h", "Tags": tags,
                "Code": { "ZipFile": "UEsFBg==" }, "SnapStart": { "ApplyOn": on } });
            spec(serde_json::from_value(asks).unwrap(), None).map(|spec| spec.starts)
        };
        assert_eq!(asks("python3.13", PUBLISHED, json!({})), Ok(Starts::BeforePoint));
        assert_eq!(asks("python3.13", "None", json!({})), Ok(Starts::InFork));
        assert!(asks("python3.13", "Always", json!({})).is_err());
        assert_eq!(asks("nodejs22.x", "None", json!({})), Ok(Starts::InFork));
        assert_eq!(asks("nodejs22.x", PUBLISHED, json!({})), Err(NODE_REPEATS.to_owned()));
        let accepted = json!({ REPEATS.0: REPEATS.1 });
        assert_eq!(asks("nodejs22.x", PUBLISHED, accepted), Ok(Starts::BeforePoint));
    }
}
