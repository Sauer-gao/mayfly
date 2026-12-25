//! Functions as the cluster has them. A function's version is a point: a machine taken at the moment its program had
//! started and asked for its first event. What mayfly has to know of it is in the point's labels, so the cluster is
//! the only store there is. A daemon that starts again, or a second one, finds every function there.

use std::collections::BTreeMap;
use std::fmt;
use std::time::{Duration, Instant, SystemTime};

use mayfly_wire::v1::{
    BeginAnswer, BeginRequest, Failure, InvokeAnswer, InvokeEnd, InvokeRequest, InvokeStart,
    ReadyAnswer, ReadyRequest, invoke_answer, invoke_request,
};
use mayfly_wire::{BEGIN, CHUNK, INVOKE, PROGRAM, READY, SERVICE};
use prost::Message;
use serde::Serialize;
use tokio_stream::StreamExt;
use virtax::{
    Arrival, Bytes as Memory, Client, DiskId, DiskState, MachineId, Net, NetworkId, PointId, PointState,
    RemoveDisks, Size, UsesService,
};

/// The label every machine, disk and point of mayfly's carries, and what it is for.
const ROLE: &str = "mayfly";
const FUNCTION: &str = "function";
const BUILD: &str = "build";
const FORK: &str = "fork";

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
    /// How many forks wait for a request that has not come yet.
    pub standby: usize,
    pub network: Option<NetworkId>,
    /// What AWS's API calls it, given back as it came.
    pub runtime: String,
    pub handler: String,
}

/// One version of a function, ready to be forked.
#[derive(Clone, Debug, Serialize)]
pub struct Function {
    pub name: String,
    pub version: u64,
    #[serde(serialize_with = "shown")]
    pub point: PointId,
    #[serde(skip)]
    boot: DiskId,
    #[serde(skip)]
    network: Option<NetworkId>,
    pub image: String,
    pub runtime: String,
    pub handler: String,
    pub memory_mib: u64,
    pub timeout_ms: u64,
    pub standby: usize,
    /// How long its program took to start: what every request after the first is spared.
    pub init_micros: u64,
    #[serde(skip)]
    pub made: Option<SystemTime>,
    #[serde(skip)]
    pub env: BTreeMap<String, String>,
}

fn shown<T: fmt::Display, S: serde::Serializer>(id: &T, to: S) -> Result<S::Ok, S::Error> {
    to.collect_str(id)
}

impl Function {
    pub fn arn(&self) -> String {
        arn(&self.name)
    }

    fn of(point: virtax::Point) -> Option<Self> {
        let label = |name: &str| point.labels.get(name).cloned().unwrap_or_default();
        let boot = point.disk("boot")?.clone();
        let network = point.shape.nets().next().map(|net| net.network.clone());
        let env = point.inside.as_ref().map(|inside| {
            let text = |value: &virtax::EnvValue| match value {
                virtax::EnvValue::Text(text) => Some(text.clone()),
                _ => None,
            };
            let vars = inside.environment.env.iter();
            vars.filter_map(|(name, value)| Some((name.clone(), text(value)?))).collect()
        });
        Some(Self {
            name: label("mayfly-name"),
            version: label("mayfly-version").parse().ok()?,
            boot,
            network,
            image: label("mayfly-image"),
            runtime: label("mayfly-runtime"),
            handler: label("mayfly-handler"),
            memory_mib: label("mayfly-memory").parse().ok()?,
            timeout_ms: label("mayfly-timeout").parse().ok()?,
            standby: label("mayfly-standby").parse().ok()?,
            init_micros: label("mayfly-init").parse().unwrap_or_default(),
            made: point.made,
            env: env.unwrap_or_default(),
            point: point.id,
        })
    }
}

pub fn arn(name: &str) -> String {
    format!("arn:aws:lambda:local:000000000000:function:{name}")
}

/// A fork of a function that waits for its one request.
#[derive(Debug)]
pub struct Fork {
    pub machine: MachineId,
    /// From the request for a disk until the machine ran.
    pub took: Duration,
}

/// What came of one request.
#[derive(Debug)]
pub struct Answer {
    pub payload: Vec<u8>,
    pub end: InvokeEnd,
}

/// The steps of making a function, as they are done.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Made {
    pub image_ms: u64,
    pub boot_ms: u64,
    pub code_ms: u64,
    pub init_ms: u64,
    pub capture_ms: u64,
}

#[derive(Clone)]
pub struct Functions {
    client: Client,
}

async fn in_time<T>(
    what: &str,
    does: impl Future<Output = Result<T, virtax::Error>>,
) -> Result<T, Problem> {
    match tokio::time::timeout(PATIENCE, does).await {
        Ok(done) => Ok(done?),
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
        let image = self.client.disks().from_image(&spec.image).name(&name).label(ROLE, BUILD);
        let boot = in_time("making a disk of the image", image.wait()).await?;
        if let DiskState::Failed { why } = &boot.state {
            let _ = self.client.disk(&boot.id).remove().await;
            return Err(other(format!("no disk could be made of {}: {why}", spec.image)));
        }
        made.image_ms = since(began);
        let machine = self.boot(spec, &name, version, &boot, &mut made).await;
        let machine = match machine {
            Ok(machine) => machine,
            Err(problem) => {
                let _ = self.client.disk(&boot.id).remove().await;
                return Err(problem);
            }
        };
        let point = self.start_and_capture(spec, &name, version, &machine, &mut made).await;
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
        boot: &virtax::Disk,
        made: &mut Made,
    ) -> Result<MachineId, Problem> {
        let says = boot.says.clone();
        let says = says.ok_or_else(|| other("the image does not say what it runs"))?;
        let given = |mine: &Vec<String>, its: Vec<String>| match mine.is_empty() {
            true => its,
            false => mine.clone(),
        };
        let mut runs = given(&spec.entrypoint, says.command);
        runs.extend(given(&spec.command, says.args));
        if runs.is_empty() {
            return Err(other("neither the image nor the function names a program to run"));
        }
        let began = Instant::now();
        let size = Size::new(spec.cpus, Memory::mib(spec.memory_mib));
        let mut create = self
            .client
            .machines()
            .create_oci(&boot.id, size)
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
        made: &mut Made,
    ) -> Result<virtax::Point, Problem> {
        let began = Instant::now();
        let mut code: Vec<_> = spec.zip.chunks(CHUNK).map(|part| part.to_vec()).collect();
        if code.is_empty() {
            code.push(Vec::new());
        }
        let code = code.into_iter().map(|zip| BeginRequest { zip }.encode_to_vec());
        let _: BeginAnswer = self.one(machine, BEGIN, code.collect()).await?;
        made.code_ms = since(began);
        let ready = self.one(machine, READY, vec![ReadyRequest {}.encode_to_vec()]);
        let ready: ReadyAnswer = match tokio::time::timeout(MOST_INIT, ready).await {
            Ok(ready) => ready?,
            Err(_) => {
                let secs = MOST_INIT.as_secs();
                return Err(other(format!("the function did not ask for work within {secs} s")));
            }
        };
        if let Some(failure) = ready.failure {
            return Err(Problem::Function(failure));
        }
        made.init_ms = ready.init_micros / 1000;
        let began = Instant::now();
        let labels = [
            (ROLE, FUNCTION.to_owned()),
            ("mayfly-name", spec.name.clone()),
            ("mayfly-version", version.to_string()),
            ("mayfly-image", spec.image.clone()),
            ("mayfly-runtime", spec.runtime.clone()),
            ("mayfly-handler", spec.handler.clone()),
            ("mayfly-memory", spec.memory_mib.to_string()),
            ("mayfly-timeout", spec.timeout.as_millis().to_string()),
            ("mayfly-standby", spec.standby.to_string()),
            ("mayfly-init", ready.init_micros.to_string()),
        ];
        let mut capture = self.client.machine(machine).capture().name(name);
        for (key, value) in labels {
            capture = capture.label(key, value);
        }
        let point = in_time("taking the function's point", capture.wait()).await?;
        made.capture_ms = since(began);
        match &point.state {
            PointState::Ready => Ok(point),
            state => Err(other(format!("the point {} was not kept: {state:?}", point.id))),
        }
    }

    /// A machine that carries on from the function's point.
    pub async fn fork(&self, function: &Function) -> Result<Fork, Problem> {
        let began = Instant::now();
        let name = format!("mayfly-{}-{}-fork", function.name, function.version);
        let copy = self.client.disk(&function.boot).copy().name(&name).label(ROLE, FORK);
        let boot = in_time("copying the function's disk", copy.wait()).await?;
        let mut create = self
            .client
            .machines()
            .create_from_point(&function.point, &boot.id)
            .name(&name)
            .label(ROLE, FORK)
            .label("mayfly-name", &function.name);
        if let Some(network) = &function.network {
            create = create.net(Net::new("eth0", network));
        }
        let machine = match in_time("starting a fork", create.wait()).await.and_then(arrived) {
            Ok(machine) => machine,
            Err(problem) => {
                let _ = self.client.disk(&boot.id).remove().await;
                return Err(problem);
            }
        };
        Ok(Fork { machine: machine.id, took: began.elapsed() })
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

    /// Stops a machine at once and removes it with its disk.
    pub async fn discard(&self, machine: &MachineId) -> Result<(), Problem> {
        let machine = self.client.machine(machine);
        in_time("stopping a machine", machine.stop().force().wait()).await?;
        machine.remove().disks(RemoveDisks::Boot).await?;
        Ok(())
    }

    /// Removes the machines and disks a daemon left behind when it was stopped at its work.
    pub async fn sweep(&self) -> Result<usize, Problem> {
        let mut swept = 0;
        for machine in self.client.machines().list().label(ROLE, FORK).await? {
            self.discard(&machine.id).await?;
            swept += 1;
        }
        for disk in self.client.disks().list().label(ROLE, FORK).unused().await? {
            self.client.disk(&disk.id).remove().await?;
        }
        Ok(swept)
    }

    pub async fn remove(&self, name: &str) -> Result<(), Problem> {
        self.forget_all_but(name, u64::MAX).await
    }

    async fn versions(&self, name: &str) -> Result<Vec<(u64, PointId)>, Problem> {
        let points = self.client.points().list().label(ROLE, FUNCTION).label("mayfly-name", name);
        let version = |point: &virtax::Point| point.labels.get("mayfly-version")?.parse().ok();
        Ok(points.await?.into_iter().map(|p| (version(&p).unwrap_or(0), p.id)).collect())
    }

    async fn forget_all_but(&self, name: &str, version: u64) -> Result<(), Problem> {
        for (other, point) in self.versions(name).await? {
            if other != version {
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
    [
        ("AWS_LAMBDA_FUNCTION_NAME", name.clone()),
        ("AWS_LAMBDA_FUNCTION_VERSION", version.to_string()),
        ("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", spec.memory_mib.to_string()),
        ("AWS_LAMBDA_LOG_GROUP_NAME", format!("/aws/lambda/{name}")),
        ("AWS_LAMBDA_LOG_STREAM_NAME", format!("{name}/{version}")),
        // The runtimes that know this value run their snapshot hooks for it. The others do not look.
        ("AWS_LAMBDA_INITIALIZATION_TYPE", "snap-start".to_owned()),
        ("AWS_REGION", "local".to_owned()),
        ("AWS_DEFAULT_REGION", "local".to_owned()),
    ]
    .map(|(name, value)| (name.to_owned(), value))
    .into()
}
