# mayfly

A Lambda-compatible endpoint on [virtax](https://virtax.dev) in which **every request gets a machine of its own**.
It is not made by, or affiliated with, Amazon Web Services.

You deploy with the AWS CLI you already have. For each request mayfly forks a virtual machine from the function's
snapshot, hands it that one request, and destroys it. The next request cannot find a file, a global variable or a
process that the last one left, because the machine it ran in is gone.

Here it is running, in a minute and a half, without sound:

https://github.com/user-attachments/assets/5537839c-9757-461d-95a9-9f3d265d373b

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
unchanged. [demo/transcript.txt](demo/transcript.txt) is a whole session with one Python and one Node function.
The video is also in the repository, as [demo/mayfly-demo.mp4](demo/mayfly-demo.mp4).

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

**These times are from a laptop, three levels of virtualization deep** (virtax's machines, in a QEMU machine, in WSL 2,
on Windows). Read them against each other, not as what virtax can do: virtax's own figure for starting from a point on
server hardware is 0.09 s. I have not run mayfly on bare metal.

`bench/all.sh` makes the functions, measures everything below, and removes them again. All times are in milliseconds.
[bench/results.txt](bench/results.txt) is the whole output of the run these are from.

What a request to a small function waits for:

| | Python p50 | p95 | Node p50 | p95 | requests |
|---|--:|--:|--:|--:|--:|
| no point: boot the image, start the function | 5598 | 7218 | 7130 | 7953 | 8 |
| a fork of the point | 1673 | 2021 | 2393 | 3328 | 20 |
| a fork of the point, SnapStart | 1641 | 1947 | | | 20 |
| a fork on standby | **39** | 120 | **106** | 432 | 20 |

The first row leaves out the function's answer; the others are the whole request, as `curl` sees it. The highest Node
times on standby are requests that came before the next fork was ready.

A function that is slow to start, because it loads a table of 600,000 rows first, 20 requests each:

| | p50 | p95 | of it, starting the function | in the function |
|---|--:|--:|--:|--:|
| a fork of the point | 4201 | 5828 | 3219 | 11 |
| a fork of the point, SnapStart | **1852** | 2363 | 0 | 787 |

Several requests at once, to the small Python function, with no fork waiting. None of them failed:

| at once | p50 | p95 | requests |
|--:|--:|--:|--:|
| 1 | 1587 | 1961 | 5 |
| 2 | 2003 | 2712 | 10 |
| 4 | 4144 | 4494 | 20 |
| 8 | 6834 | 8208 | 40 |

It does not scale well here. Each request starts a machine, and eight of them share a laptop's processor.

Most of a fork's time is page faults: its memory is fetched as it is touched, and under this much nesting each fault
costs 0.2 to 0.3 ms. The count does not depend on the computer (`bench/faults.sh`, as root on the worker):

| one request of | page faults | exits |
|---|--:|--:|
| Rust, standard library only, SnapStart | 3,708 | 5,741 |
| Python | 8,903 | 13,452 |
| Python, SnapStart | 6,937 | 11,714 |
| Node | 13,966 | 19,407 |
| Python with the table | 18,851 | 30,680 |
| the same, SnapStart | 6,761 | 10,495 |

What I take from it:

- **SnapStart does nothing for a small function.** It saves the 0.9 s of starting Python, then spends 0.8 s faulting the
  interpreter's memory in again. It pays when starting is real work: the function with the table answers in less than
  half the time.
- **A fork on standby beats both**, because it has started and its memory is warm. It costs the memory of an idle
  machine, and helps only as long as requests come slower than forks are made.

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

[forkaudit](https://github.com/agadape/virtax-hackathon), another entry to the same hackathon, studies this problem in
many more programs and repairs the generators inside a copied program. mayfly only avoids copying them.

## Running it

You need a virtax cluster (built and tested with 0.1.21), Rust 1.100 or newer with the target
`x86_64-unknown-linux-musl`, and the AWS CLI. One host is enough. `HOST` is its address as the workers see it.

1. Build the two programs. Both are static, and end up in `target/x86_64-unknown-linux-musl/release`.

   ```sh
   git clone https://github.com/Sauer-gao/mayfly && cd mayfly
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
nobody has to sign for those. Every answer names the machine it came from in `x-mayfly-machine`.

## Tests

- `cargo test` checks the parts that need no virtax: request signatures against AWS's published examples, and the guest
  service with real processes in place of a function, including ones that crash, hang, or answer too much.
- `tests/acceptance.sh` checks a running mayfly from outside, with the unmodified AWS CLI: 62 checks of isolation,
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
  one worker, or more than eight requests at once.

## What is new

All of it was written for the virtax hackathon, starting on 25 December 2026. The one file from elsewhere is
`proto/virtax/init/guest.proto`, from virtax, under Apache-2.0.

It was written with an AI coding agent, Claude: the code, the tests and this text. Every number here comes from a run of
the scripts in this repository.

License: Apache-2.0.
