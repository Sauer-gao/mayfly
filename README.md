# mayfly

[![live](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml/badge.svg)](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml)

An endpoint on [virtax](https://virtax.dev) that speaks a part of AWS Lambda's API, and in which **every request gets a
machine of its own**. It is not made by, or affiliated with, Amazon Web Services.

You deploy with the AWS CLI you already have. For each request mayfly forks a virtual machine from the function's
snapshot, hands it that one request, and destroys it. Two things follow:

- The next request cannot find a file, a global variable or a process that the last one left, because the machine it ran
  in is gone.
- **[A request that failed can be run again](#a-request-that-failed-again)**, from the very state it started from, with
  the clock put back to when it came. Nothing has to be recorded for that beforehand.

Do not take my word for it: [every push](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml) installs virtax
on one of GitHub's free runners, runs all the tests against it and measures it. The results are the summary of the run,
which GitHub shows to those who are signed in.
[ci/cluster.sh](ci/cluster.sh) does the same to any Ubuntu 26.04 with KVM that you can throw away.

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

**Changing** a function's memory, variables or tags needs no upload. The new version is made in a machine that starts
with a copy of the old one's disk, where the code is. Requests go to the old version until the new one is there.

**Before the point is taken, the function's program is started once and ended again** as soon as it asks for work. The
process is gone then, but the files it read are in the machine's memory, and so in that of every fork. Without this each
fork reads them from its own copy of the disk, and requests wait for the disk when it is busy. What the program does
while it starts is thus done once more than there are requests; `--tags mayfly:rehearse=no` leaves it out.

There are two choices to make for a function, and they are independent.

| | what is in the point | a request with no fork waiting | asked for with |
|---|---|---|---|
| default | the booted machine, the code, and what the start reads | the function starts in its fork | |
| SnapStart | the function too, already started | the function carries on where it was | `--snap-start ApplyOn=PublishedVersions` |

`--tags mayfly:standby=N` keeps N forks ready ahead of requests, each still for one request only. `mayfly:standby=1-8`
keeps one, and up to eight while requests come fast: as many as come while a fork is made, and some to spare.

**Many requests at once** take turns. Starting a machine is work for a processor, and eight started together are all
late, so mayfly starts four at a time (`--starting`). What is made goes to the request that has waited longest,
whichever it was ordered for. A start that takes over five seconds gives its turn away, so a function that is slow to
start does not hold up the others.

With SnapStart, the function is captured while it waits in `GET /invocation/next`. That is a TCP connection inside the
machine, to a server inside the same machine, so both ends of it are in the snapshot and the connection still works in
every fork. The function does not notice that it was copied; its first event simply arrives. AWS's Python runtime also
knows Lambda's snapshot protocol (`/restore/next`), and mayfly speaks it, so its restore hooks run.

## A request that failed, again

Every request of a function starts from the same point, in a machine that nobody used before. So the point is the whole
past of a request, and the one thing to keep of it is its event. mayfly records nothing while requests go well. When one
fails, because it raises, exits, or runs out of time or memory, its caller is answered first, and then mayfly takes a
point of its machine before removing that. The event, the answer and the log are still in the machine's memory, so there
is no other store: the failure is one more point, found by its labels.

Here [a shop](examples/shop/app.py) was sent a coupon a few seconds before it was valid:

```console
$ mayfly failures shop
edee9362-ad60-460b-9dc5-058e7d3b61bf  2026-12-25 18:13:39Z  shop 1  Unhandled  ValueError: not valid yet
$ mayfly replay edee93 --times 3
request  edee9362-ad60-460b-9dc5-058e7d3b61bf of shop version 1, 2026-12-25 18:13:39Z
event    {"price": 20, "coupon": 5, "valid_from": 1798222425}
failed   Unhandled  ValueError: not valid yet

3 times from the point of version 1, the clock put back to then:
  1  mch_bb8977ddc4d99d56a8b5  the same  Unhandled  ValueError: not valid yet
  2  mch_ca869e732311afc7ddaa  the same  Unhandled  ValueError: not valid yet
  3  mch_2f50389252055f4d9ead  the same  Unhandled  ValueError: not valid yet

the same 3 of 3, to the last byte
the clock of now:
     mch_0a6eebaad6efa319ecfa  OTHERWISE  answered  {"pays": 15}

It comes every time with the clock put back, and not with the clock of now: it is the time it fails on.
```

Each run is a new machine from the function's point, that of the version which failed, even if there is a newer one by
now. It gets the same event with the same id, and **its clock is put back to when the request came**. Nobody else lives
by that clock, because the machine has this one request. The runs are compared by what their callers would get, byte for
byte. If all fail alike, one more runs with the clock of now. What can still differ:

| | in a replay |
|---|---|
| memory, files and processes from before the event | the same: they are the point |
| the event, the request's id, the environment | the same |
| the wall clock | starts when the request came, and runs on from there |
| the time since boot | differs |
| random numbers from the kernel | new in every fork. With SnapStart, those of a generator in the function's memory are the same |
| answers from the network | whatever answers now: mayfly does not record it |
| how threads take turns | differs |

So `mayfly replay` ends with one of three findings: the failure comes every time, it comes only at that time, or it
comes and goes, and then one of the last three rows is behind it.

- `mayfly replay REQUEST --newest` runs the event in the newest version, and succeeds when no run fails: is it mended?
- `mayfly open REQUEST` starts a machine as the failed request left its own, for `vx machine exec`. Its files are there,
  and so is the function's process, unless that ended: after a timeout it still hangs where it hung. `mayfly open` says
  which process it is. If a Python function has `PYTHONFAULTHANDLER=1` in its environment, `kill -ABRT` makes that
  process write the line it hangs at, for `vx machine logs` to show.
- `mayfly event REQUEST` prints the event. `mayfly failures` lists what is kept, and `mayfly forget` removes it.

These commands talk to the cluster, not to the daemon. The first three failures of a version are kept, so a function
that always fails costs three points and no more; those of older versions make room. The tag `mayfly:keep-failures=N`
says another number. **An event can hold what its sender would not want kept**: 0 keeps none, and removing a function
removes its failures.

Others in this hackathon go back in time too, and have a harder problem. [rhod](https://github.com/Mahrez-cmd/rhod) and
[whodunit](https://github.com/itssaharsh/whodunit) look after a server that lives long, where any earlier request may be
to blame. So they take a point every second or few, record what comes in, search, and prove by replays which request it
was; whodunit also finds the line of code. [kiln](https://github.com/kabirrajsingh/kiln) freezes a build or test that
failed, to be attached to. Where a machine has one request there is nothing to search and nothing to record while all is
well, and its clock can be set. The price is that mayfly knows less of the outside: whodunit records the network's
packets, and mayfly does not.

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
costs 0.2 to 0.3 ms (`bench/faults.sh`, as root on the worker). On [a runner of
GitHub's](https://github.com/Sauer-gao/mayfly/actions/runs/51820356859) the faults are within 6 % of these, and the
exits 14 to 37 % fewer:

| one request of | page faults | exits |
|---|--:|--:|
| Rust, standard library only, SnapStart | 3,708 | 5,741 |
| Python | 8,903 | 13,452 |
| Python, SnapStart | 6,937 | 11,714 |
| Node | 13,966 | 19,407 |
| Python with the table | 18,851 | 30,680 |
| the same, SnapStart | 6,761 | 10,495 |

What I take from it:

- **What SnapStart saves depends on the computer.** It spares a request the start of its function, and charges it the
  faults of a memory that is not there yet. On this laptop, where faults are dear, a small function gains nothing. On
  [a runner of GitHub's](https://github.com/Sauer-gao/mayfly/actions/runs/51820356859) it goes from 460 to 340 ms, and
  the one with the table from 2264 to 268.
- **A fork on standby beats both**, 39 ms against 1.6 s for one that has to be made, because it has started and its
  memory is warm. It costs the memory of an idle machine, and helps only as long as requests come slower than forks are
  made.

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
`x86_64-unknown-linux-musl`, and the AWS CLI. One host is enough. `HOST` is its
address as the workers see it. On a machine to throw away, `ci/cluster.sh` does all of this, virtax included.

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

   boto3 and the other SDKs read the same variables. For Terraform's AWS provider there is an
   [example](examples/terraform/main.tf).

The first deployment with a runtime waits for the worker to pull AWS's image, which is 40 to 200 MB.

`demo/demo.sh` walks through all of it. `--urls` also answers plain HTTP at `/_/NAME/…`, as Lambda's function URLs do;
nobody has to sign for those. Every answer names the machine it came from in `x-mayfly-machine`.

## Tests

- `cargo test` checks the parts that need no virtax: request signatures against AWS's published examples, and the guest
  service with real processes in place of a function, including ones that crash, hang, or answer too much.
- `tests/acceptance.sh` checks a running mayfly from outside, with the unmodified AWS CLI: 88 checks of isolation,
  errors, timeouts, running out of memory, payload limits, signatures, restore hooks, updates, changes, requests at
  once, and failed requests run again.
- `tests/clients.sh` uses mayfly from boto3 and from Terraform with its AWS provider, neither of them changed.
- `.github/workflows/live.yml` does all of these on a new virtax cluster for every push.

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
