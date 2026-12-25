//! Functions as the cluster has them. A function's version is a point: a machine taken at the moment its program had
//! started and asked for its first event. What mayfly has to know of it is in the point's labels, so the cluster is
//! the only store there is. A daemon that starts again, or a second one, finds every function there.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant, SystemTime};

use mayfly_wire::v1::{
    BeginAnswer, BeginRequest, Failure, InvokeAnswer, InvokeEnd, InvokeRequest, InvokeStart,
    ReadyAnswer, ReadyRequest, RecallAnswer, RecallRequest, Recalled, invoke_answer,
    invoke_request, recall_answer,
};
use mayfly_wire::{BEGIN, CHUNK, INVOKE, PROGRAM, READY, RECALL, SERVICE};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_stream::StreamExt;
use virtax::{
    Arrival, Bytes as Memory, Client, DiskId, DiskState, MachineId, Net, NetworkId, PointId,
    PointState, RemoveDisks, Size, UsesService,
};

/// The label every machine, disk and point of mayfly's carries, and what it is for.
const ROLE: &str = "mayfly";
const FUNCTION: &str = "function";
const BUILD: &str = "build";
const FORK: &str = "fork";
/// A point of a machine whose request failed, and a machine made from one for somebody to look at.
const FAILURE: &str = "failure";
const OPEN: &str = "open";

/// How many failed requests are kept of a function that does not say.
pub const KEEPS: usize = 3;

/// The longest a function may take to start before its point is taken, as Lambda has it for SnapStart.
const MOST_INIT: Duration = Duration::from_secs(130);

/// What a machine may take to start, to be captured or to go, before something is wrong with the cluster.
const PATIENCE: Duration = Duration::from_secs(120);

#[derive(Debug)]
pub enum Problem {
    /// The function's own program could not start.
    Function(Failure),
    Virtax(virtax::Error),
    Other(String),
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Function(failure) => {
                let body = String::from_utf8_lossy(&failure.body);
                write!(f, "the function did not start: {}: {body}", failure.kind)
            }
            Self::Virtax(error) => write!(f, "virtax: {error}"),
            Self::Other(what) => f.write_str(what),
        }
    }
}

impl std::error::Error for Problem {}

impl From<virtax::Error> for Problem {
    fn from(error: virtax::Error) -> Self {
        Self::Virtax(error)
    }
}

fn other(what: impl Into<String>) -> Problem {
    Problem::Other(what.into())
}

/// Where a function's program starts: in every fork, or once, before its point is taken. The second is Lambda's
/// SnapStart, and asked for as such.
///
/// Started before, a fork has nothing left to do but answer. It also has everything else the program had then: the state
/// of a random number generator in its memory too, which gives the same numbers in every fork. A program that starts in
/// its fork shares nothing but the machine's own start.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Starts {
    BeforePoint,
    #[default]
    InFork,
}

/// What a function is made of.
#[derive(Clone, Debug, Default)]
pub struct Spec {
    pub name: String,
    pub image: String,
    /// In place of the image's own command: the handler, for AWS's base images.
    pub command: Vec<String>,
    pub entrypoint: Vec<String>,
    pub zip: Vec<u8>,
    pub env: BTreeMap<String, String>,
    pub memory_mib: u64,
    pub cpus: u32,
    pub timeout: Duration,
    /// How many forks always wait for a request that has not come yet, and how many may when many come.
    pub standby: usize,
    pub standby_most: usize,
    /// How many of its failed requests are kept.
    pub keeps: usize,
    pub network: Option<NetworkId>,
    pub starts: Starts,
    /// Whether its program is started once before the point is taken and ended again, when it starts in its forks. The
    /// files it reads are in the point's memory then, and a fork has not to read them from its disk.
    pub rehearses: bool,
    /// What AWS's API calls it, given back as it came.
    pub runtime: String,
    pub handler: String,
    pub role: String,
    pub description: String,
    pub tags: BTreeMap<String, String>,
    pub code: Code,
}

/// Where a function's code comes from when it is not in its image or its zip file: a version of it that has it on its
/// disk. And what is told of the code, which is no more than what came of its upload.
#[derive(Clone, Debug, Default)]
pub struct Code {
    pub on: Option<(DiskId, Says)>,
    pub sha256: String,
    pub bytes: u64,
}

/// What an image runs: its entrypoint and its command. The copy of a disk does not say.
type Says = (Vec<String>, Vec<String>);

/// What a point says of the function it is of, in its labels. The cluster keeps the points, and nothing else is kept.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Kept {
    pub name: String,
    pub version: u64,
    pub image: String,
    pub entrypoint: Vec<String>,
    pub command: Vec<String>,
    /// The names of the variables the function was given. The machine has their values.
    pub env: Vec<String>,
    pub memory_mib: u64,
    pub timeout_ms: u64,
    pub standby: usize,
    #[serde(default)]
    pub standby_most: usize,
    #[serde(default)]
    pub keeps: usize,
    pub starts: Starts,
    pub runtime: String,
    pub handler: String,
    #[serde(default)]
    pub role: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub bytes: u64,
    #[serde(default)]
    pub says: Says,
    /// How long its program took to start: what every request is spared when it started before the point.
    pub init_micros: u64,
    pub steps: Made,
}

/// The longest value of a label, in characters, and the most labels these may take of the 64 a point has.
const LONGEST: usize = 255;
const PARTS: usize = 48;

impl Kept {
    /// It in labels: its JSON, cut into as many as it takes.
    fn labels(&self) -> Result<Vec<(String, String)>, Problem> {
        let text: Vec<char> = json!(self).to_string().chars().collect();
        let parts = text.chunks(LONGEST).map(|part| part.iter().collect());
        let labels: Vec<_> =
            parts.enumerate().map(|(n, part)| (format!("mayfly-kept-{n}"), part)).collect();
        match labels.len() {
            0..=PARTS => Ok(labels),
            _ => Err(other(format!(
                "the function's command, its tags and the names of its variables take over {} \
                 characters",
                PARTS * LONGEST
            ))),
        }
    }

    fn read(labels: &BTreeMap<String, String>) -> Option<Self> {
        let parts = (0..PARTS).map_while(|n| labels.get(&format!("mayfly-kept-{n}")));
        serde_json::from_str(&parts.map(String::as_str).collect::<String>()).ok()
    }
}

/// One version of a function, ready to be forked.
#[derive(Clone, Debug)]
pub struct Function {
    pub kept: Kept,
    pub point: PointId,
    boot: DiskId,
    network: Option<NetworkId>,
    pub made: Option<SystemTime>,
    pub env: BTreeMap<String, String>,
}

impl std::ops::Deref for Function {
    type Target = Kept;

    fn deref(&self) -> &Kept {
        &self.kept
    }
}

impl Function {
    pub fn arn(&self) -> String {
        arn(&self.name)
    }

    /// What it was made of. Its code is on its disk.
    pub fn spec(&self) -> Spec {
        Spec {
            name: self.name.clone(),
            image: self.image.clone(),
            command: self.command.clone(),
            entrypoint: self.entrypoint.clone(),
            zip: Vec::new(),
            env: self.env.clone(),
            memory_mib: self.memory_mib,
            cpus: 0,
            timeout: Duration::from_millis(self.timeout_ms),
            standby: self.standby,
            standby_most: self.standby_most,
            keeps: self.keeps,
            network: self.network.clone(),
            starts: self.starts,
            rehearses: false,
            runtime: self.runtime.clone(),
            handler: self.handler.clone(),
            role: self.role.clone(),
            description: self.description.clone(),
            tags: self.tags.clone(),
            code: Code {
                on: Some((self.boot.clone(), self.says.clone())),
                sha256: self.sha256.clone(),
                bytes: self.bytes,
            },
        }
    }

    fn of(point: virtax::Point) -> Option<Self> {
        let kept = Kept::read(&point.labels)?;
        let boot = point.disk("boot")?.clone();
        let network = point.shape.nets().next().map(|net| net.network.clone());
        let text = |value: &virtax::EnvValue| match value {
            virtax::EnvValue::Text(text) => Some(text.clone()),
            _ => None,
        };
        // The machine has the image's variables and Lambda's too. The function's own are the ones it was given.
        let env = point.inside.as_ref().map(|inside| {
            let vars = inside.environment.env.iter().filter(|(name, _)| kept.env.contains(name));
            vars.filter_map(|(name, value)| Some((name.clone(), text(value)?))).collect()
        });
        Some(Self {
            boot,
            network,
            made: point.made,
            env: env.unwrap_or_default(),
            point: point.id,
            kept,
        })
    }
}

/// A request that failed, kept: a point of its machine, taken right after. The machine still had the event and what came
/// of it, its files, and the function's process unless that had ended. So nothing is written down of a request that goes
/// well, and nothing but this point of one that does not.
#[derive(Clone, Debug)]
pub struct Failed {
    pub request: String,
    pub function: String,
    pub version: u64,
    pub kind: String,
    pub message: String,
    pub made: Option<SystemTime>,
    point: PointId,
    boot: DiskId,
    network: Option<NetworkId>,
}

impl Failed {
    fn labels(
        request: &str,
        function: &Function,
        failure: &Failure,
    ) -> [(&'static str, String); 6] {
        [
            (ROLE, FAILURE.to_owned()),
            ("mayfly-name", function.name.clone()),
            ("mayfly-version", function.version.to_string()),
            ("mayfly-request", request.to_owned()),
            ("mayfly-kind", line(&failure.kind)),
            ("mayfly-message", line(&message(failure))),
        ]
    }

    fn of(point: virtax::Point) -> Option<Self> {
        let label = |name: &str| point.labels.get(name).cloned();
        Some(Self {
            request: label("mayfly-request")?,
            function: label("mayfly-name")?,
            version: label("mayfly-version")?.parse().ok()?,
            kind: label("mayfly-kind").unwrap_or_default(),
            message: label("mayfly-message").unwrap_or_default(),
            made: point.made,
            boot: point.disk("boot")?.clone(),
            network: point.shape.nets().next().map(|net| net.network.clone()),
            point: point.id,
        })
    }
}

/// What a failure says, in the words of the function: `ValueError: as asked`. Lambda's own begin with the request's id,
/// which is left out.
pub fn message(failure: &Failure) -> String {
    let body: serde_json::Value = serde_json::from_slice(&failure.body).unwrap_or_default();
    let text = |name: &str| body[name].as_str().unwrap_or_default().to_owned();
    let said = text("errorMessage");
    let said = match said.strip_prefix("RequestId: ").and_then(|rest| rest.split_once(' ')) {
        Some((_, rest)) => rest.to_owned(),
        None => said,
    };
    match (text("errorType"), said) {
        (kind, message) if kind.is_empty() && message.is_empty() => {
            String::from_utf8_lossy(&failure.body).into_owned()
        }
        (kind, message) if kind.is_empty() || kind == failure.kind => message,
        (kind, message) => format!("{kind}: {message}"),
    }
}

/// A text as a label can have it: one line, and not too long.
fn line(text: &str) -> String {
    let plain = |c: char| if c.is_control() { ' ' } else { c };
    text.chars().map(plain).take(LONGEST).collect()
}

pub fn arn(name: &str) -> String {
    format!("arn:aws:lambda:local:000000000000:function:{name}")
}

/// A fork of a function that waits for its one request.
#[derive(Debug)]
pub struct Fork {
    pub machine: MachineId,
    /// What the copy of the function's disk took, and then the machine's start from the point.
    pub disk: Duration,
    pub start: Duration,
    /// What the function's program took to start, when it starts in its fork.
    pub init: Duration,
}

impl Fork {
    /// All that making it took.
    pub fn took(&self) -> Duration {
        self.disk + self.start + self.init
    }
}

/// What came of one request.
#[derive(Debug)]
pub struct Answer {
    pub payload: Vec<u8>,
    pub end: InvokeEnd,
}

/// The steps of making a function, as they are done. A request that had no point to start from would wait for all of
/// them but the last.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Made {
    pub image_ms: u64,
    pub boot_ms: u64,
    pub code_ms: u64,
    pub init_ms: u64,
    /// Not known yet when the point gets its labels.
    #[serde(skip)]
    pub capture_ms: u64,
}

#[derive(Clone)]
pub struct Functions {
    client: Client,
}

async fn in_time<T, E: Into<Problem>>(
    what: &str,
    does: impl Future<Output = Result<T, E>>,
) -> Result<T, Problem> {
    match tokio::time::timeout(PATIENCE, does).await {
        Ok(done) => done.map_err(Into::into),
        Err(_) => Err(other(format!("{what} took over {} s", PATIENCE.as_secs()))),
    }
}

fn arrived(arrival: Arrival) -> Result<virtax::Machine, Problem> {
    match arrival {
        Arrival::Arrived(machine) => Ok(machine),
        Arrival::CalledOff { machine, why, .. } => Err(other(format!("{}: {why}", machine.id))),
        Arrival::Overtaken(machine) => {
            Err(other(format!("{} is now wanted {}", machine.id, machine.wanted)))
        }
    }
}

impl Functions {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// Every function, the newest version of each.
    pub async fn list(&self) -> Result<Vec<Function>, Problem> {
        let points = self.client.points().list().label(ROLE, FUNCTION).await?;
        let mut newest: BTreeMap<String, Function> = BTreeMap::new();
        for point in points {
            if !matches!(point.state, PointState::Ready) {
                continue;
            }
            let Some(function) = Function::of(point) else { continue };
            match newest.get(&function.name) {
                Some(known) if known.version >= function.version => {}
                _ => _ = newest.insert(function.name.clone(), function),
            }
        }
        Ok(newest.into_values().collect())
    }

    /// Makes a version of a function: boots its image, gives it its code, lets it start, and takes a point of it the
    /// moment it asks for work.
    pub async fn make(&self, spec: &Spec) -> Result<(Function, Made), Problem> {
        let version = 1 + self.versions(&spec.name).await?.iter().map(|v| v.0).max().unwrap_or(0);
        let mut made = Made::default();
        let name = format!("mayfly-{}-{version}", spec.name);
        let began = Instant::now();
        let boot = match &spec.code.on {
            // Whatever the function wrote to its disk before its point was taken is there too.
            Some((disk, _)) => {
                let copy = self.client.disk(disk).copy().name(&name).label(ROLE, BUILD);
                in_time("copying the function's disk", copy.wait()).await?
            }
            None => {
                let image = self.client.disks().from_image(&spec.image);
                let image = image.name(&name).label(ROLE, BUILD);
                in_time("making a disk of the image", image.wait()).await?
            }
        };
        let says = match &spec.code.on {
            Some((_, says)) => says.clone(),
            None => boot.says.clone().map(|says| (says.command, says.args)).unwrap_or_default(),
        };
        if let DiskState::Failed { why } = &boot.state {
            let _ = self.client.disk(&boot.id).remove().await;
            return Err(other(format!("no disk could be made of {}: {why}", spec.image)));
        }
        made.image_ms = since(began);
        let machine = self.boot(spec, &name, version, &boot.id, &says, &mut made).await;
        let machine = match machine {
            Ok(machine) => machine,
            Err(problem) => {
                let _ = self.client.disk(&boot.id).remove().await;
                return Err(problem);
            }
        };
        let point = self.start_and_capture(spec, &name, version, &machine, says, &mut made).await;
        self.discard(&machine).await?;
        let point = point?;
        let id = point.id.clone();
        let function = Function::of(point)
            .ok_or_else(|| other(format!("the point {id} lacks the labels it was given")))?;
        self.forget_all_but(&spec.name, version).await?;
        Ok((function, made))
    }

    async fn boot(
        &self,
        spec: &Spec,
        name: &str,
        version: u64,
        boot: &DiskId,
        (entrypoint, command): &Says,
        made: &mut Made,
    ) -> Result<MachineId, Problem> {
        fn given<'a>(mine: &'a [String], its: &'a [String]) -> &'a [String] {
            if mine.is_empty() { its } else { mine }
        }
        let runs = [given(&spec.entrypoint, entrypoint), given(&spec.command, command)].concat();
        if runs.is_empty() {
            return Err(other("neither the image nor the function names a program to run"));
        }
        let began = Instant::now();
        let size = Size::new(spec.cpus, Memory::mib(spec.memory_mib));
        let mut create = self
            .client
            .machines()
            .create_oci(boot, size)
            .name(name)
            .label(ROLE, BUILD)
            .command([PROGRAM, "run", "--"].map(str::to_owned).into_iter().chain(runs))
            .service(UsesService::new(SERVICE));
        for (name, value) in lambda_env(spec, version).iter().chain(&spec.env) {
            create = create.env(name, value.as_str());
        }
        if let Some(network) = &spec.network {
            create = create.net(Net::new("eth0", network));
        }
        let machine = arrived(in_time("booting the function's machine", create.wait()).await?)?;
        made.boot_ms = since(began);
        Ok(machine.id)
    }

    async fn start_and_capture(
        &self,
        spec: &Spec,
        name: &str,
        version: u64,
        machine: &MachineId,
        says: Says,
        made: &mut Made,
    ) -> Result<virtax::Point, Problem> {
        let began = Instant::now();
        let hold = spec.starts == Starts::InFork;
        let zip = spec.zip.chunks(CHUNK).map(|part| part.to_vec()).collect();
        let rehearse = spec.rehearses;
        self.begin(machine, zip, BeginRequest { hold, rehearse, ..Default::default() }).await?;
        made.code_ms = since(began);
        let init = if hold { Duration::ZERO } else { self.ready(machine).await? };
        made.init_ms = init.as_millis() as u64;
        let began = Instant::now();
        let kept = Kept {
            name: spec.name.clone(),
            version,
            image: spec.image.clone(),
            entrypoint: spec.entrypoint.clone(),
            command: spec.command.clone(),
            env: spec.env.keys().cloned().collect(),
            memory_mib: spec.memory_mib,
            timeout_ms: spec.timeout.as_millis() as u64,
            standby: spec.standby,
            standby_most: spec.standby_most,
            keeps: spec.keeps,
            starts: spec.starts,
            runtime: spec.runtime.clone(),
            handler: spec.handler.clone(),
            role: spec.role.clone(),
            description: spec.description.clone(),
            tags: spec.tags.clone(),
            sha256: spec.code.sha256.clone(),
            bytes: spec.code.bytes,
            says,
            init_micros: init.as_micros() as u64,
            steps: made.clone(),
        };
        // By the first two a point is found. The rest say what it is.
        let mut capture = self.client.machine(machine).capture().name(name);
        capture = capture.label(ROLE, FUNCTION).label("mayfly-name", &spec.name);
        for (key, value) in kept.labels()? {
            capture = capture.label(&key, value);
        }
        let point = in_time("taking the function's point", capture.wait()).await?;
        made.capture_ms = since(began);
        match &point.state {
            PointState::Ready => Ok(point),
            state => Err(other(format!("the point {} was not kept: {state:?}", point.id))),
        }
    }

    async fn begin(
        &self,
        machine: &MachineId,
        zip: Vec<Vec<u8>>,
        how: BeginRequest,
    ) -> Result<(), Problem> {
        let code = zip.into_iter().map(|zip| BeginRequest { zip, ..Default::default() });
        let said = std::iter::once(how).chain(code).map(|part| part.encode_to_vec());
        let begun = self.one(machine, BEGIN, said.collect());
        let _: BeginAnswer = in_time("the machine's first answer", begun).await?;
        Ok(())
    }

    /// Waits until the function asks for its first event, and says how long its program took to get there.
    async fn ready(&self, machine: &MachineId) -> Result<Duration, Problem> {
        let ready = self.one(machine, READY, vec![ReadyRequest {}.encode_to_vec()]);
        let Ok(ready) = tokio::time::timeout(MOST_INIT, ready).await else {
            let secs = MOST_INIT.as_secs();
            return Err(other(format!("the function did not ask for work within {secs} s")));
        };
        let ready: ReadyAnswer = ready?;
        match ready.failure {
            Some(failure) => Err(Problem::Function(failure)),
            None => Ok(Duration::from_micros(ready.init_micros)),
        }
    }

    /// A machine that carries on from the function's point.
    pub async fn fork(&self, function: &Function) -> Result<Fork, Problem> {
        self.fork_at(function, 0).await
    }

    /// The same with the machine's clock set, before the function's program starts there. 0 leaves it alone.
    pub async fn fork_at(&self, function: &Function, clock_micros: u64) -> Result<Fork, Problem> {
        let Function { point, boot, network, .. } = function;
        let named = (function.name.as_str(), function.version, FORK);
        let mut fork = self.carry_on(point, boot, network.as_ref(), named).await?;
        if function.starts == Starts::InFork {
            let began = Instant::now();
            let begun = async {
                let how = BeginRequest { clock_micros, ..Default::default() };
                self.begin(&fork.machine, Vec::new(), how).await?;
                self.ready(&fork.machine).await
            };
            match begun.await {
                // One that fails to start tells whoever sends it an event, as Lambda does.
                Ok(_) | Err(Problem::Function(_)) => fork.init = began.elapsed(),
                Err(problem) => {
                    self.discard(&fork.machine).await?;
                    return Err(problem);
                }
            }
        }
        Ok(fork)
    }

    /// A machine from a point and a copy of the disk it was taken with, for a function's version and in a role.
    async fn carry_on(
        &self,
        point: &PointId,
        boot: &DiskId,
        network: Option<&NetworkId>,
        (function, version, role): (&str, u64, &str),
    ) -> Result<Fork, Problem> {
        let began = Instant::now();
        let name = format!("mayfly-{function}-{version}-{role}");
        let copy = self.client.disk(boot).copy().name(&name).label(ROLE, role);
        let boot = in_time("copying the function's disk", copy.wait()).await?;
        let disk = began.elapsed();
        let mut create = self
            .client
            .machines()
            .create_from_point(point, &boot.id)
            .name(&name)
            .label(ROLE, role)
            .label("mayfly-name", function);
        if let Some(network) = network {
            create = create.net(Net::new("eth0", network));
        }
        let machine = match in_time("starting a fork", create.wait()).await.and_then(arrived) {
            Ok(machine) => machine,
            Err(problem) => {
                let _ = self.client.disk(&boot.id).remove().await;
                return Err(problem);
            }
        };
        let start = began.elapsed() - disk;
        Ok(Fork { machine: machine.id, disk, start, init: Duration::ZERO })
    }

    /// Gives a fork its one request.
    pub async fn invoke(
        &self,
        fork: &Fork,
        start: InvokeStart,
        payload: &[u8],
    ) -> Result<Answer, Problem> {
        let within = Duration::from_millis(start.timeout_ms) + Duration::from_secs(5);
        let said = std::iter::once(invoke_request::Is::Start(start))
            .chain(payload.chunks(CHUNK).map(|part| invoke_request::Is::Payload(part.to_vec())))
            .map(|is| InvokeRequest { is: Some(is) }.encode_to_vec())
            .collect::<Vec<_>>();
        let hears = async {
            let machine = self.client.machine(&fork.machine);
            let mut answers = machine.call(SERVICE, INVOKE, tokio_stream::iter(said)).await?;
            let mut payload = Vec::new();
            while let Some(answer) = answers.next().await {
                let answer = InvokeAnswer::decode(&*answer?)
                    .map_err(|error| other(format!("the machine's answer: {error}")))?;
                match answer.is {
                    Some(invoke_answer::Is::Payload(part)) => payload.extend(part),
                    Some(invoke_answer::Is::End(end)) => return Ok(Answer { payload, end }),
                    None => {}
                }
            }
            Err(other("the machine stopped answering"))
        };
        // The machine keeps the function's time. This is for a machine that keeps none.
        match tokio::time::timeout(within, hears).await {
            Ok(answer) => answer,
            Err(_) => Err(other("the machine did not answer")),
        }
    }

    /// Every failed request that is kept, or those of one function, the oldest first.
    pub async fn failures(&self, function: Option<&str>) -> Result<Vec<Failed>, Problem> {
        let mut points = self.client.points().list().label(ROLE, FAILURE);
        if let Some(name) = function {
            points = points.label("mayfly-name", name);
        }
        let points = points.await?.into_iter();
        let ready = points.filter(|point| matches!(point.state, PointState::Ready));
        let mut all: Vec<_> = ready.filter_map(Failed::of).collect();
        all.sort_by_key(|failed| failed.made);
        Ok(all)
    }

    /// Keeps a request that failed, while its machine is still there. A function keeps the first few of its version and
    /// no more, so one that always fails costs no more than that. `None` when it has them. Those of older versions make
    /// room.
    pub async fn keep(
        &self,
        fork: &Fork,
        function: &Function,
        request: &str,
        failure: &Failure,
    ) -> Result<Option<Failed>, Problem> {
        let name = function.name.as_str();
        let (these, older): (Vec<_>, Vec<_>) = self
            .failures(Some(name))
            .await?
            .into_iter()
            .partition(|failed| failed.version == function.version);
        if these.len() >= function.keeps {
            return Ok(None);
        }
        let mut capture = self.client.machine(&fork.machine).capture();
        capture = capture.name(format!("mayfly-{name}-{}-failure", function.version));
        for (key, value) in Failed::labels(request, function, failure) {
            capture = capture.label(key, value);
        }
        let point = in_time("taking a point of the failure", capture.wait()).await?;
        if !matches!(point.state, PointState::Ready) {
            return Err(other(format!("the point {} was not kept: {:?}", point.id, point.state)));
        }
        let failed = Failed::of(point).ok_or_else(|| other("the failure's point has no labels"))?;
        // The function may have been removed meanwhile, or its version when a newer one was made.
        if !self.versions(name).await?.iter().any(|(version, _)| *version == function.version) {
            self.client.point(&failed.point).remove().await?;
            return Ok(None);
        }
        let over = (these.len() + older.len() + 1).saturating_sub(function.keeps);
        for old in older.iter().take(over) {
            self.forget(old).await?;
        }
        Ok(Some(failed))
    }

    /// Removes a failed request, and with the last one of an older version that version too.
    pub async fn forget(&self, failed: &Failed) -> Result<(), Problem> {
        self.client.point(&failed.point).remove().await?;
        let newest = self.versions(&failed.function).await?.iter().map(|v| v.0).max();
        match newest {
            Some(newest) => self.forget_all_but(&failed.function, newest).await,
            None => Ok(()),
        }
    }

    /// The version of the function that a request failed in, or its newest.
    pub async fn function_of(&self, failed: &Failed, newest: bool) -> Result<Function, Problem> {
        let points = self.client.points().list().label(ROLE, FUNCTION);
        let points = points.label("mayfly-name", &failed.function).await?.into_iter();
        let ready = points.filter(|point| matches!(point.state, PointState::Ready));
        let mut versions: Vec<_> = ready.filter_map(Function::of).collect();
        versions.sort_by_key(|function| function.version);
        let found = match newest {
            true => versions.pop(),
            false => versions.into_iter().find(|function| function.version == failed.version),
        };
        let Failed { function, version, .. } = failed;
        found.ok_or_else(|| other(format!("version {version} of {function} is gone")))
    }

    /// A machine as a failed request left it.
    async fn after(&self, failed: &Failed, role: &str) -> Result<Fork, Problem> {
        let named = (failed.function.as_str(), failed.version, role);
        self.carry_on(&failed.point, &failed.boot, failed.network.as_ref(), named).await
    }

    /// The same for somebody to look at. It stays until it is closed.
    /// With it comes the number of the function's process in there, or 0 when it had ended.
    pub async fn open(&self, failed: &Failed) -> Result<(MachineId, u32), Problem> {
        let machine = self.after(failed, OPEN).await?.machine;
        let (recalled, _) = in_time("recalling the event", self.recall_in(&machine)).await?;
        Ok((machine, recalled.process))
    }

    /// Removes the machines that were opened.
    pub async fn close(&self) -> Result<usize, Problem> {
        self.clear(OPEN).await
    }

    /// The event of a failed request and what came of it, from the memory of its machine.
    pub async fn recall(&self, failed: &Failed) -> Result<(Recalled, Vec<u8>), Problem> {
        let fork = self.after(failed, FORK).await?;
        let recalled = in_time("recalling the event", self.recall_in(&fork.machine)).await;
        self.discard(&fork.machine).await?;
        recalled
    }

    async fn recall_in(&self, machine: &MachineId) -> Result<(Recalled, Vec<u8>), Problem> {
        let machine = self.client.machine(machine);
        let said = tokio_stream::iter([RecallRequest {}.encode_to_vec()]);
        let mut answers = machine.call(SERVICE, RECALL, said).await?;
        let (mut recalled, mut payload) = (None, Vec::new());
        while let Some(answer) = answers.next().await {
            let answer = RecallAnswer::decode(&*answer?)
                .map_err(|error| other(format!("the machine's answer: {error}")))?;
            match answer.is {
                Some(recall_answer::Is::Recalled(it)) => recalled = Some(it),
                Some(recall_answer::Is::Payload(part)) => payload.extend(part),
                None => {}
            }
        }
        let recalled = recalled.ok_or_else(|| other("the machine does not recall its event"))?;
        Ok((recalled, payload))
    }

    /// Stops a machine at once and removes it with its disk.
    pub async fn discard(&self, machine: &MachineId) -> Result<(), Problem> {
        let machine = self.client.machine(machine);
        in_time("stopping a machine", machine.stop().force().wait()).await?;
        machine.remove().disks(RemoveDisks::Boot).await?;
        Ok(())
    }

    /// Removes the machines and disks a daemon left behind when it was stopped at its work.
    pub async fn sweep(&self) -> Result<usize, Problem> {
        Ok(self.clear(FORK).await? + self.clear(BUILD).await?)
    }

    async fn clear(&self, role: &str) -> Result<usize, Problem> {
        let machines = self.client.machines().list().label(ROLE, role).await?;
        for machine in &machines {
            self.discard(&machine.id).await?;
        }
        for disk in self.client.disks().list().label(ROLE, role).unused().await? {
            self.client.disk(&disk.id).remove().await?;
        }
        Ok(machines.len())
    }

    /// Removes a function, and with it the requests that failed in it.
    pub async fn remove(&self, name: &str) -> Result<(), Problem> {
        for failed in self.failures(Some(name)).await? {
            self.client.point(&failed.point).remove().await?;
        }
        self.forget_all_but(name, u64::MAX).await
    }

    async fn versions(&self, name: &str) -> Result<Vec<(u64, PointId)>, Problem> {
        let points = self.client.points().list().label(ROLE, FUNCTION).label("mayfly-name", name);
        let version = |point: &virtax::Point| Some(Kept::read(&point.labels)?.version);
        Ok(points.await?.into_iter().map(|p| (version(&p).unwrap_or(0), p.id)).collect())
    }

    /// Removes every version of a function but one, and but those that a kept request started from: without its point it
    /// could not be run again.
    async fn forget_all_but(&self, name: &str, version: u64) -> Result<(), Problem> {
        let failures = self.failures(Some(name)).await?;
        let needed = |version| failures.iter().any(|failed| failed.version == version);
        for (other, point) in self.versions(name).await? {
            if other != version && !needed(other) {
                self.client.point(&point).remove().await?;
            }
        }
        Ok(())
    }

    async fn one<T: Message + Default>(
        &self,
        machine: &MachineId,
        method: &str,
        said: Vec<Vec<u8>>,
    ) -> Result<T, Problem> {
        let machine = self.client.machine(machine);
        let mut answers = machine.call(SERVICE, method, tokio_stream::iter(said)).await?;
        let answer = answers.next().await.ok_or_else(|| other("the machine gave no answer"))??;
        T::decode(&*answer).map_err(|error| other(format!("the machine's answer: {error}")))
    }
}

fn since(began: Instant) -> u64 {
    began.elapsed().as_millis() as u64
}

/// What Lambda puts in a function's environment.
/// <https://docs.aws.amazon.com/lambda/latest/dg/configuration-envvars.html>
fn lambda_env(spec: &Spec, version: u64) -> BTreeMap<String, String> {
    let name = &spec.name;
    let initialization = match spec.starts {
        Starts::BeforePoint => "snap-start",
        Starts::InFork => "on-demand",
    };
    [
        ("AWS_LAMBDA_FUNCTION_NAME", name.clone()),
        ("AWS_LAMBDA_FUNCTION_VERSION", version.to_string()),
        ("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", spec.memory_mib.to_string()),
        ("AWS_LAMBDA_LOG_GROUP_NAME", format!("/aws/lambda/{name}")),
        ("AWS_LAMBDA_LOG_STREAM_NAME", format!("{name}/{version}")),
        // The runtimes that know snap-start run their snapshot hooks for it. The others do not look.
        ("AWS_LAMBDA_INITIALIZATION_TYPE", initialization.to_owned()),
        ("AWS_REGION", "local".to_owned()),
        ("AWS_DEFAULT_REGION", "local".to_owned()),
    ]
    .map(|(name, value)| (name.to_owned(), value))
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(variables: usize) -> Kept {
        Kept {
            name: "f".into(),
            version: 7,
            image: "public.ecr.aws/lambda/python:3.13".into(),
            entrypoint: Vec::new(),
            command: vec!["app.händler".into(), "\"quoted\"".into()],
            env: (0..variables).map(|n| format!("A_VARIABLE_OF_THE_FUNCTION_{n}")).collect(),
            memory_mib: 128,
            timeout_ms: 3000,
            standby: 1,
            standby_most: 4,
            keeps: 3,
            starts: Starts::BeforePoint,
            runtime: "python3.13".into(),
            handler: "app.händler".into(),
            role: "arn:aws:iam::0:role/r".into(),
            description: String::new(),
            tags: [("team".to_owned(), "søk".to_owned())].into(),
            sha256: "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=".into(),
            bytes: 1,
            says: (vec!["/lambda-entrypoint.sh".into()], Vec::new()),
            init_micros: 5,
            steps: Made::default(),
        }
    }

    impl Function {
        /// One that no cluster has.
        pub fn sample() -> Self {
            let (point, boot) = ("pnt_0".into(), "dsk_0".into());
            let env = BTreeMap::new();
            Self { kept: kept(1), point, boot, network: None, made: None, env }
        }
    }

    #[test]
    fn what_a_failure_says() {
        let failure = |kind: &str, body: &str| Failure { kind: kind.into(), body: body.into() };
        let raised = failure("Unhandled", r#"{"errorType":"KeyError","errorMessage":"'a'\nb"}"#);
        assert_eq!(message(&raised), "KeyError: 'a'\nb");
        assert_eq!(line(&message(&raised)), "KeyError: 'a' b");
        let late =
            r#"{"errorType":"Sandbox.Timedout","errorMessage":"RequestId: 1-2 Task timed out"}"#;
        assert_eq!(message(&failure("Sandbox.Timedout", late)), "Task timed out");
        assert_eq!(message(&failure("X", "plain")), "plain");
        assert_eq!(line(&"é".repeat(300)).chars().count(), LONGEST);
        let labels = Failed::labels("the-id", &Function::sample(), &raised);
        assert!(labels.iter().all(|(_, value)| !value.is_empty() && !value.contains('\n')));
    }

    #[test]
    fn what_a_point_says_of_its_function() {
        let labels = kept(40).labels().unwrap();
        assert!(labels.len() > 4 && labels.iter().all(|(_, part)| part.chars().count() <= 255));
        let read = Kept::read(&labels.into_iter().collect()).unwrap();
        assert_eq!(json!(read), json!(kept(40)));
        assert!(kept(1000).labels().is_err());
        assert!(Kept::read(&BTreeMap::new()).is_none());
    }
}
