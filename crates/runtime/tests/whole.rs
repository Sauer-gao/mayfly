//! The guest service and the function's parent as a machine runs them, without a machine: two processes of the program
//! itself, a function that is a shell script on curl, and mayflyd's side of the socket. The Runtime API's address is
//! one for the whole host, so the cases run one after another in one test.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use mayfly_wire::init::HookRequest;
use mayfly_wire::init::Moment;
use mayfly_wire::init::guest_client::GuestClient;
use mayfly_wire::v1::function_client::FunctionClient;
use mayfly_wire::v1::{
    BeginRequest, InvokeEnd, InvokeRequest, InvokeStart, ReadyAnswer, ReadyRequest, RecallRequest,
    Recalled, invoke_answer, invoke_request, recall_answer,
};
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tonic::transport::{Channel, Endpoint};

const PROGRAM: &str = env!("CARGO_BIN_EXE_mayfly-runtime");

/// What every function here begins with: how a runtime talks to Lambda.
const LIBRARY: &str = r#"
api=http://$AWS_LAMBDA_RUNTIME_API/2018-06-01/runtime
next() { curl -sS -D "$TMP/headers" -o "$TMP/event" "$api/invocation/next"; }
id() { tr -d '\r' < "$TMP/headers" | sed -n 's/^lambda-runtime-aws-request-id: //p'; }
"#;

struct Machine {
    processes: [Child; 2],
    _place: tempfile::TempDir,
    place: PathBuf,
    channel: Channel,
}

async fn reach(socket: PathBuf) -> Channel {
    let connect = move |_| {
        let socket = socket.clone();
        async move { UnixStream::connect(socket).await.map(hyper_util::rt::TokioIo::new) }
    };
    let endpoint = Endpoint::from_static("http://machine");
    for _ in 0..200 {
        if let Ok(channel) =
            endpoint.connect_with_connector(tower::service_fn(connect.clone())).await
        {
            return channel;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the service did not start");
}

impl Machine {
    async fn boot(script: &str) -> Self {
        let place = tempfile::tempdir().unwrap();
        let (dir, socket) = (place.path().to_owned(), place.path().join("mayfly.sock"));
        std::fs::write(dir.join("bootstrap"), format!("{LIBRARY}{script}")).unwrap();
        std::fs::create_dir(dir.join("tmp")).unwrap();
        let start = |command: &mut Command| {
            // A proxy of the host's is no part of a machine.
            for name in ["http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"] {
                command.env_remove(name);
            }
            command.env("TMP", &dir).env("LAMBDA_TASK_ROOT", dir.join("task"));
            command.env("TMPDIR", dir.join("tmp"));
            command.stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true).spawn().unwrap()
        };
        let parent =
            start(Command::new(PROGRAM).args(["run", "--", "sh"]).arg(dir.join("bootstrap")));
        let service = start(Command::new(PROGRAM).arg(&socket));
        let channel = reach(socket).await;
        Self { processes: [service, parent], place: dir, _place: place, channel }
    }

    async fn begin(&self, zip: Vec<Vec<u8>>) -> Result<u32, tonic::Status> {
        let parts = zip.into_iter().map(|zip| BeginRequest { zip, ..BeginRequest::default() });
        let begun =
            FunctionClient::new(self.channel.clone()).begin(tokio_stream::iter(parts)).await?;
        Ok(begun.into_inner().files)
    }

    async fn hold(&self) {
        let held = [BeginRequest { hold: true, ..BeginRequest::default() }];
        FunctionClient::new(self.channel.clone()).begin(tokio_stream::iter(held)).await.unwrap();
    }

    async fn ready(&self) -> ReadyAnswer {
        let mut client = FunctionClient::new(self.channel.clone());
        let ready = client.ready(ReadyRequest {});
        tokio::time::timeout(Duration::from_secs(10), ready).await.unwrap().unwrap().into_inner()
    }

    async fn start(script: &str) -> Self {
        let machine = Self::boot(script).await;
        machine.begin(Vec::new()).await.unwrap();
        machine
    }

    async fn invoke(
        &self,
        payload: &[u8],
        timeout: u64,
    ) -> Result<(Vec<u8>, InvokeEnd), tonic::Status> {
        let start = InvokeStart {
            request_id: "the-id".into(),
            timeout_ms: timeout,
            function_arn: "arn:f".into(),
            trace_id: "Root=1".into(),
            ..InvokeStart::default()
        };
        let said = std::iter::once(invoke_request::Is::Start(start))
            .chain(payload.chunks(1 << 20).map(|part| invoke_request::Is::Payload(part.to_vec())))
            .map(|is| InvokeRequest { is: Some(is) })
            .collect::<Vec<_>>();
        let mut client = FunctionClient::new(self.channel.clone());
        let mut answers = client.invoke(tokio_stream::iter(said)).await?.into_inner();
        let mut whole = Vec::new();
        while let Some(answer) = answers.message().await? {
            match answer.is.unwrap() {
                invoke_answer::Is::Payload(part) => whole.extend(part),
                invoke_answer::Is::End(end) => return Ok((whole, end)),
            }
        }
        panic!("no end")
    }
}

impl Machine {
    async fn recall(&self) -> Result<(Recalled, Vec<u8>), tonic::Status> {
        let mut client = FunctionClient::new(self.channel.clone());
        let mut answers = client.recall(RecallRequest {}).await?.into_inner();
        let (mut recalled, mut event) = (Recalled::default(), Vec::new());
        while let Some(answer) = answers.message().await? {
            match answer.is.unwrap() {
                recall_answer::Is::Recalled(it) => recalled = it,
                recall_answer::Is::Payload(part) => event.extend(part),
            }
        }
        Ok((recalled, event))
    }
}

fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).unwrap()
}

#[tokio::test]
async fn a_function_in_its_machine() {
    answers_its_one_event().await;
    says_its_own_errors().await;
    fails_before_it_starts().await;
    keeps_its_first_reason().await;
    dies_at_work().await;
    runs_out_of_time().await;
    waits_to_be_restored().await;
    carries_six_megabytes_and_no_more().await;
    unpacks_its_code().await;
    starts_only_when_told().await;
    rehearses_its_start().await;
}

/// The program runs once and is ended when it asks for work, with whatever it started and left behind. Its real start is
/// as if there had been none before.
async fn rehearses_its_start() {
    let machine = Machine::boot(
        r#"echo started; echo $$ >> "$TMP/starts"; echo left > "$TMPDIR/left.$$"; sleep 60 & echo $! >> "$TMP/children"
           next
           curl -sS -o /dev/null -X POST --data-binary "$(ls "$TMPDIR" | wc -l)" "$api/invocation/$(id)/response"; next"#,
    )
    .await;
    let lines = |name| std::fs::read_to_string(machine.place.join(name)).unwrap().lines().count();
    let ahead = BeginRequest { hold: true, rehearse: true, ..BeginRequest::default() };
    let begun =
        FunctionClient::new(machine.channel.clone()).begin(tokio_stream::iter([ahead])).await;
    begun.unwrap();
    assert_eq!(lines("starts"), 1);
    assert_eq!(std::fs::read_dir(machine.place.join("tmp")).unwrap().count(), 0);
    let child = std::fs::read_to_string(machine.place.join("children")).unwrap();
    let state = std::fs::read_to_string(format!("/proc/{}/stat", child.trim()));
    assert!(state.is_err() || state.unwrap().contains(") Z "));
    machine.begin(Vec::new()).await.unwrap();
    let ready = machine.ready().await;
    assert_eq!((ready.failure, text(&ready.log)), (None, "started\n"));
    assert_eq!(lines("starts"), 2);
    let (answer, _) = machine.invoke(b"{}", 5000).await.unwrap();
    assert_eq!(text(&answer).trim(), "1");
}

async fn starts_only_when_told() {
    let machine = Machine::boot("next; sleep 60").await;
    machine.hold().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!machine.place.join("headers").exists());
    let mut client = FunctionClient::new(machine.channel.clone());
    let ready = client.ready(ReadyRequest {});
    assert!(tokio::time::timeout(Duration::from_millis(100), ready).await.is_err());
    machine.begin(Vec::new()).await.unwrap();
    assert_eq!(machine.ready().await.failure, None);
}

async fn answers_its_one_event() {
    let machine = Machine::start(
        r#"echo starting; next
           for i in $(seq 2000); do echo "line $i"; done; echo "to stderr" >&2
           curl -sS -o /dev/null -X POST --data-binary "{\"got\":$(cat "$TMP/event")}" "$api/invocation/$(id)/response"
           next"#,
    )
    .await;
    let ready = machine.ready().await;
    assert_eq!((ready.failure, ready.restores), (None, false));
    assert_eq!(text(&ready.log), "starting\n");
    let (answer, end) = machine.invoke(br#"{"a":1}"#, 5000).await.unwrap();
    assert_eq!(text(&answer), r#"{"got":{"a":1}}"#);
    assert_eq!(end.failure, None);
    // Everything it wrote before it answered is there, and what it wrote while it started is not.
    let log = text(&end.log);
    assert!(
        log.starts_with("line 1\n") && log.contains("line 2000\n") && log.contains("to stderr")
    );
    let headers = std::fs::read_to_string(machine.place.join("headers")).unwrap();
    assert!(headers.contains("lambda-runtime-invoked-function-arn: arn:f"), "{headers}");
    let deadline =
        headers.lines().find_map(|l| l.strip_prefix("lambda-runtime-deadline-ms: ")).unwrap();
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
    assert!((deadline.trim().parse::<i64>().unwrap() - now).abs() < 5100);
    // It asks for a second event, and there is none for it to have.
    let refused = machine.invoke(b"{}", 5000).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
}

async fn says_its_own_errors() {
    let machine = Machine::start(
        r#"next; curl -sS -o /dev/null -X POST -H 'Lambda-Runtime-Function-Error-Type: Bad.Thing' \
              -d '{"errorType":"Bad","errorMessage":"no"}' "$api/invocation/$(id)/error"; sleep 60"#,
    )
    .await;
    assert_eq!(machine.recall().await.unwrap_err().code(), tonic::Code::FailedPrecondition);
    let (_, end) = machine.invoke(br#"{"b":2}"#, 5000).await.unwrap();
    let (recalled, event) = machine.recall().await.unwrap();
    assert_eq!(text(&event), r#"{"b":2}"#);
    assert!(std::path::Path::new(&format!("/proc/{}", recalled.process)).exists());
    assert_ne!(recalled.process, 0);
    assert_eq!(recalled.start.unwrap().request_id, "the-id");
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap().as_micros() as u64;
    assert!((now - 5_000_000..=now).contains(&recalled.came_micros));
    assert_eq!(recalled.end.as_ref(), Some(&end));
    let failure = end.failure.unwrap();
    assert_eq!(failure.kind, "Bad.Thing");
    assert_eq!(text(&failure.body), r#"{"errorType":"Bad","errorMessage":"no"}"#);
}

async fn fails_before_it_starts() {
    let machine = Machine::start("echo 'no module'; exit 3").await;
    let ready = machine.ready().await;
    let failure = ready.failure.unwrap();
    assert_eq!(failure.kind, "Runtime.ExitError");
    assert!(text(&failure.body).contains("Runtime exited with error: exit status 3"));
    assert_eq!(text(&ready.log), "no module\n");
}

/// One that says why it cannot start, and exits. Whoever sends it an event later is told why, and not that it exited.
async fn keeps_its_first_reason() {
    let mut machine = Machine::start(
        r#"curl -sS -o /dev/null -H 'Lambda-Runtime-Function-Error-Type: No.Module' \
              -d '{"errorType":"NoModule"}' "$api/init/error"; exit 1"#,
    )
    .await;
    assert_eq!(machine.ready().await.failure.unwrap().kind, "No.Module");
    let ended = machine.processes[1].wait();
    assert!(tokio::time::timeout(Duration::from_secs(1), ended).await.is_err());
    let (_, end) = machine.invoke(b"{}", 5000).await.unwrap();
    assert_eq!(end.failure.unwrap().kind, "No.Module");
}

async fn dies_at_work() {
    let mut machine = Machine::start("next; echo last words; kill -9 $$").await;
    let began = Instant::now();
    let (_, end) = machine.invoke(b"{}", 5000).await.unwrap();
    assert!(began.elapsed() < Duration::from_secs(2));
    let failure = end.failure.unwrap();
    assert!(
        text(&failure.body)
            .contains("RequestId: the-id Error: Runtime exited with error: signal 9")
    );
    assert_eq!(text(&end.log), "last words\n");
    // The parent is the machine's command, and virtax stops a machine when that ends: it has to outlive the answer.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(machine.processes[1].try_wait().unwrap().is_none());
}

async fn runs_out_of_time() {
    let machine = Machine::start("next; echo working; sleep 60").await;
    let (_, end) = machine.invoke(b"{}", 300).await.unwrap();
    let failure = end.failure.unwrap();
    assert_eq!(failure.kind, "Sandbox.Timedout");
    assert!(text(&failure.body).contains("Task timed out after 0.30 seconds"));
    assert_eq!(text(&end.log), "working\n");
}

async fn waits_to_be_restored() {
    let machine = Machine::start(
        r#"echo before; curl -sS "$api/restore/next"; echo after; next
           curl -sS -o /dev/null -X POST -d 1 "$api/invocation/$(id)/response"; sleep 60"#,
    )
    .await;
    let ready = machine.ready().await;
    assert!(ready.restores);
    assert_eq!(text(&ready.log), "before\n");
    // It is held until virtax says that its machine is a fork.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!machine.place.join("headers").exists());
    let moment = Moment::HookAfterStartFromPoint.into();
    GuestClient::new(machine.channel.clone()).hook(HookRequest { moment }).await.unwrap();
    let (answer, end) = machine.invoke(b"{}", 5000).await.unwrap();
    assert_eq!((text(&answer), text(&end.log)), ("1", "after\n"));
}

async fn carries_six_megabytes_and_no_more() {
    let echo = r#"next; curl -sS -o /dev/null -X POST -H 'Expect:' --data-binary "@$TMP/event" \
                    "$api/invocation/$(id)/response"; sleep 60"#;
    let machine = Machine::start(echo).await;
    let most = vec![b'7'; 6 * 1024 * 1024];
    let (answer, _) = machine.invoke(&most, 10000).await.unwrap();
    assert!(answer == most);
    drop(machine);
    let grows = r#"next; head -c 7000000 /dev/zero | curl -sS -o /dev/null -X POST -H 'Expect:' --data-binary @- \
                     "$api/invocation/$(id)/response"; sleep 60"#;
    let machine = Machine::start(grows).await;
    let (_, end) = machine.invoke(b"{}", 10000).await.unwrap();
    assert_eq!(end.failure.unwrap().kind, "Function.ResponseSizeTooLarge");
}

fn zipped(files: &[(&str, &str)]) -> Vec<u8> {
    use std::io::Write;
    let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, text) in files {
        zip.start_file(*name, zip::write::SimpleFileOptions::default()).unwrap();
        zip.write_all(text.as_bytes()).unwrap();
    }
    zip.finish().unwrap().into_inner()
}

async fn unpacks_its_code() {
    let machine = Machine::boot(
        r#"next; . "$LAMBDA_TASK_ROOT/lib/answer.sh"
           curl -sS -o /dev/null -X POST -d "$answer" "$api/invocation/$(id)/response"; sleep 60"#,
    )
    .await;
    let zip = zipped(&[("lib/answer.sh", "answer=42"), ("other", "")]);
    let parts = zip.chunks(100).map(<[u8]>::to_vec).collect();
    assert_eq!(machine.begin(parts).await.unwrap(), 2);
    assert_eq!(text(&machine.invoke(b"{}", 5000).await.unwrap().0), "42");
    drop(machine);
    // Code that would be put outside its root is refused, and so is what is no zip file.
    let machine = Machine::boot("next").await;
    assert!(machine.begin(vec![zipped(&[("../outside", "x")])]).await.is_err());
    assert!(!Path::new(&machine.place).join("outside").exists());
    assert!(machine.begin(vec![b"no zip".to_vec()]).await.is_err());
}
