# mayfly

An AWS Lambda endpoint on [virtax](https://virtax.dev) in which **every request gets a machine of its own**.

You deploy with the AWS CLI you already have. For each request mayfly forks a virtual machine from the function's
snapshot, hands it that one request, and destroys it. The next request cannot find a file, a global variable or a
process that the last one left, because the machine it ran in is gone.

```console
$ export AWS_ENDPOINT_URL_LAMBDA=http://127.0.0.1:9000
$ aws lambda create-function --function-name hello --runtime python3.13 --handler app.handler \
      --role arn:aws:iam::000000000000:role/none --zip-file fileb://hello.zip --tags mayfly:standby=1
$ for n in 1 2 3; do aws lambda invoke --function-name hello --cli-binary-format raw-in-base64-out \
      --payload '{}' /dev/stdout | jq -c 'select(.served) | {served, found_left_behind}'; done
{"served":1,"found_left_behind":false}
{"served":1,"found_left_behind":false}
{"served":1,"found_left_behind":false}
```

`served` is a global counter in the function. On Lambda it would say 1, 2, 3.

The functions are ordinary Lambda functions. They run on the base images AWS publishes, with AWS's own runtimes,
unchanged.

## How it works

```
 aws lambda invoke ──► mayfly serve ──► virtax: copy the disk, start a machine from the point
                            │                              │
                            │        gRPC, through virtax  ▼
                            └──────────────────► ┌─ the fork ─────────────────────────┐
                                                 │ mayfly-runtime (a guest service)   │
                                                 │   serves Lambda's Runtime API on   │
                                                 │   127.0.0.1:9001                   │
                                                 │        ▲ GET /invocation/next      │
                                                 │ AWS's Python, Node, … runtime      │
                                                 │   └ your handler                   │
                                                 └────────────────────────────────────┘
```

**Deploying** boots the function's image once, unpacks the code, and takes a virtax point of the running machine. The
point's labels hold everything mayfly has to know about the function, so the daemon keeps no state: stop it, start it
elsewhere, and the functions are there.

**A request** gets a copy of the disk and a machine started from the point. When it is answered, the machine is stopped
and removed.

There are two choices to make for a function, and they are independent.

| | what is in the point | a request with no fork waiting | asked for with |
|---|---|---|---|
| default | the booted machine and the code | the function starts in its fork | |
| SnapStart | the function too, already started | the function carries on where it was | `--snap-start ApplyOn=PublishedVersions` |

`--tags mayfly:standby=N` keeps N forks ready ahead of requests, each still for one request only.

With SnapStart, the function is captured while it waits in `GET /invocation/next`. That is a TCP connection inside the
machine, to a server inside the same machine, so both ends of it are in the snapshot and the connection still works in
every fork. The function does not notice that it was copied; its first event simply arrives. AWS's Python runtime also
knows Lambda's snapshot protocol (`/restore/next`), and mayfly speaks it, so its restore hooks run.

## What it measures

One request after another, functions taking turns, medians of 10 to 12 requests, from `curl`'s side, in milliseconds:

| function | whole request | waiting for the machine | starting the function | in the function |
|---|--:|--:|--:|--:|
| Python, 1 fork on standby | **32** | 0 | 0 | 17 |
| Node, 1 fork on standby | **65** | 0 | 0 | 47 |
| Python | 2622 | 1048 | 1509 | 16 |
| Python, SnapStart | 2802 | 1465 | 0 | 1249 |
| Python that loads a 600,000-row table | 4339 | 917 | 3349 | 8 |
| the same, SnapStart | **2031** | 1071 | 0 | 901 |
| Rust, standard library only, SnapStart | 1351 | 1245 | 0 | 48 |

**These times are from a laptop, three levels of virtualization deep** (virtax's machines, in a QEMU machine, in WSL 2,
on Windows). Read them against each other, not as what virtax can do: virtax's own figure for starting from a point on
server hardware is 0.09 s. I have not run mayfly on bare metal.

Most of the time here is page faults. A fork's memory is fetched as it is touched, and each fault costs 0.2 to 0.4 ms
under this much nesting. The count does not depend on the computer:

| one request of | page faults | exits |
|---|--:|--:|
| Rust, SnapStart | 3,708 | 5,741 |
| Python | 8,903 | 13,452 |
| Python, SnapStart | 6,937 | 11,714 |
| Node | 13,966 | 19,407 |
| Python with the table | 18,851 | 30,680 |
| the same, SnapStart | 6,761 | 10,495 |

What I take from it:

- **SnapStart is not worth it for a small function.** It saves the start, then pays most of it back faulting the
  interpreter's memory in again. For the small Python function it was slightly slower. It pays when starting is real
  work: the function with the table answers in half the time.
- **A fork on standby beats both**, because it has started and its memory is warm. It costs the memory of an idle
  machine.

Run it yourself: `bench/run.sh 10 0 NAME…` for the times and, as root on the worker, `bench/faults.sh 4 NAME…` for the
counts.

## Randomness, and why SnapStart is not the default

My first version put the started function into every point. The test that compares UUIDs then failed for Node: **every
request got the same `crypto.randomUUID()`**. This is what repeats between forks of one point, as measured in AWS's
images:

| | repeats | does not |
|---|---|---|
| Node 22 | `crypto.randomUUID()`, `crypto.randomBytes()`, `crypto.getRandomValues()`, `Math.random()` | reading `/dev/urandom` |
| Python 3.13 | `random`; `ssl.RAND_bytes()` if it was used before the point | `uuid.uuid4()`, `secrets` |

The kernel in each fork gets a new seed. Programs that keep a generator in their own memory do not know they should ask
for one, and Node does so for everything, even if the function has not used it yet. Session tokens made that way would
be the same for every user.

So by default the function starts in its fork and shares no such state. SnapStart has to be asked for, as on Lambda. For
Node, which has no SnapStart on Lambda, mayfly refuses it and says why, unless the function is tagged
`mayfly:repeats-randomness=accepted`. For Python, reseed `random` in a
restore hook (`snapshot_restore_py.register_after_restore`), as on Lambda. **For custom runtimes and images
mayfly cannot know, and does not warn.**

## Running it

You need a virtax cluster (built and tested with 0.1.21), Rust 1.100 or newer with the target
`x86_64-unknown-linux-musl`, and the AWS CLI. One host is enough. `HOST` is its address as the workers see it.

1. Build the two programs. Both are static.

   ```sh
   cargo build --release --target x86_64-unknown-linux-musl
   ```

2. Serve the guest service's image, for the workers to pull. This is a registry with one image in it.

   ```sh
   mayfly registry --runtime ./mayfly-runtime --listen HOST:5000
   ```

3. Add the guest service to the cluster's `cluster.toml` and apply it with `virtax-install up cluster.toml`.

   ```toml
   [[cluster.guest_services]]
   name = "mayfly"
   image = "HOST:5000/mayfly/runtime:0.1.0"
   command = ["/bin/mayfly-runtime"]
   hooks = ["after-start-from-point"]
   ```

4. Start the daemon, with the cluster's address and key.

   ```sh
   VIRTAX_API=HOST VIRTAX_API_KEY=… mayfly serve --urls
   ```

5. Point the AWS CLI at it. Without `--access-key-id` any credentials will do, and mayfly listens on this host only.

   ```sh
   export AWS_ENDPOINT_URL_LAMBDA=http://127.0.0.1:9000 AWS_DEFAULT_REGION=local
   export AWS_ACCESS_KEY_ID=any AWS_SECRET_ACCESS_KEY=any
   ```

The first deployment with a runtime waits for the worker to pull AWS's image, which is 40 to 200 MB.

`demo/demo.sh` walks through all of it. `--urls` also answers plain HTTP at `/_/NAME/…`, as Lambda's function URLs do;
nobody has to sign for those.

## Tests

- `cargo test` checks the parts that need no virtax: request signatures against AWS's published examples, and the guest
  service with real processes in place of a function, including ones that crash, hang, or answer too much.
- `tests/acceptance.sh` checks a running mayfly from outside, with the unmodified AWS CLI: 58 checks of isolation,
  errors, timeouts, running out of memory, payload limits, signatures, restore hooks, updates, and requests at once.

## What it does not do

- **Work after the answer is lost.** The machine is gone. Lambda freezes it instead, and may thaw it.
- No layers, extensions, response streaming, code from S3, or aliases. There is one version of a function to call, the
  newest.
- `Event` invocations are tried once and not kept if the daemon stops.
- Functions have no network unless the daemon is given one with `--network`, which I have not tried yet.
- One daemon for a cluster. A daemon that starts removes the machines another left behind, and would take a second
  one's for such.
- Java, .NET and Ruby map to AWS's images, but I have not tried them. Neither have I tried ARM, a cluster of more than
  one worker, or more than six requests at once.

## What is new

All of it was written for the virtax hackathon, starting on 25 December 2026. The one file from elsewhere is
`proto/virtax/init/guest.proto`, from virtax, under Apache-2.0.

It was written with an AI coding agent, Claude: the code, the tests and this text. Every number here comes from a run of
the scripts in this repository.

Apache-2.0. Not affiliated with Amazon Web Services.
