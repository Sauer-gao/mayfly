# mayfly

[![live](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml/badge.svg)](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml)

An endpoint on [virtax](https://virtax.dev) that speaks a part of AWS Lambda's API, and in which **every request gets a
machine of its own**. It is not made by, or affiliated with, Amazon Web Services.

You deploy with the AWS CLI you already have, with boto3 or with Terraform. For each request mayfly forks a virtual
machine from the function's snapshot, hands it that one request, and destroys it. Two things follow:

- The next request cannot find a file, a global variable or a process that the last one left, because the machine it ran
  in is gone.
- **[A request that failed can be run again](#a-request-that-failed-again)**, from the very state it started from, with
  the clock put back to when it came. Nothing has to be recorded for that beforehand.

Do not take my word for it: [every push](https://github.com/Sauer-gao/mayfly/actions/workflows/live.yml) installs virtax
on one of GitHub's free runners, runs all the tests against it and measures it. The results are the summary of the run,
which GitHub shows to those who are signed in. In [the one the numbers here are
from](https://github.com/Sauer-gao/mayfly/actions/runs/51833245124), on four processors of an AMD EPYC 7763, a small
Python function answered in **0.31 s** when a machine had to be made for the request, and in **23 ms** when one was
waiting. [More of that below](#what-it-measures).
[ci/cluster.sh](ci/cluster.sh) does the same to any Ubuntu 26.04 with KVM that you can throw away.

Here it is running, in a minute and a half, without sound:

https://github.com/user-attachments/assets/1eb61746-fce5-4339-b179-aa79c43396c2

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

**Many requests at once** take turns: mayfly starts at most four machines at a time (`--starting`), so many requests
make a queue, and not many machines that are all half started. For eight requests at once the number matters little:
starting 1, 2, 4 or 8 at a time, half of them were answered within 1.3, 0.8, 1.0 and 1.0 s. What is made goes to the
request that has waited longest, whichever it was ordered for. A start that takes over five seconds gives its turn away,
so a function that is slow to start does not hold up the others.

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

Every push measures mayfly on GitHub's free runners: four processors, 15 GB, and virtax's machines inside a machine that
is virtual itself. All of this is from [one run](https://github.com/Sauer-gao/mayfly/actions/runs/51833245124), in
milliseconds, and [bench/results.txt](bench/results.txt) is its whole output. Runners are not all alike, and each part
gets one of its own, so compare within a table and not between them: the times without a point are from a Xeon Platinum
8573C, those about the rehearsal and the page faults from EPYC 9V74s, and the rest from EPYC 7763s. virtax's own figure
for starting from a point on server hardware is 0.09 s. I have not run mayfly on bare metal. On my laptop, with eight
processors and 5 GB for virtax but one more level of virtualization, a fork took 1.7 s in an earlier version
([bench/results-laptop.txt](bench/results-laptop.txt)).

What a request to a small function waits for:

| | Python p50 | p95 | Node p50 | p95 | requests |
|---|--:|--:|--:|--:|--:|
| no point: boot the image, start the function | 27912 | 29745 | 21988 | 23491 | 8 |
| a fork of the point | **306** | 325 | **473** | 516 | 20 |
| a fork of the point, SnapStart | 256 | 298 | | | 20 |
| a fork on standby | **23** | 27 | **61** | 81 | 20 |

The first row leaves out the function's answer, and most of it is virtax making a disk of the image: 26 of Python's 28
seconds. The others are the whole request, as `curl` sees it. A function in Rust with nothing but its standard library
takes 165 from a fork with SnapStart.

What it saves to start the function once before its point is taken:

| | Python p50 | p95 | Node p50 | p95 | requests |
|---|--:|--:|--:|--:|--:|
| one at a time, rehearsed | **290** | 313 | **452** | 467 | 20 |
| not rehearsed | 437 | 502 | 548 | 782 | 20 |
| eight at once, rehearsed | 779 | 1342 | 1098 | 1765 | 40 |
| not rehearsed | 846 | 1446 | 1250 | 2073 | 40 |

A function that is slow to start, because it loads a table of 600,000 rows first, 20 requests each:

| | p50 | p95 | of it, starting the function | in the function |
|---|--:|--:|--:|--:|
| a fork of the point | 2242 | 2386 | 2020 | 3 |
| a fork of the point, SnapStart | **277** | 339 | 0 | 76 |

Several requests at once, to the small Python function, with no fork waiting. None of them failed:

| at once | p50 | p95 | requests |
|--:|--:|--:|--:|
| 1 | 342 | 388 | 5 |
| 2 | 372 | 439 | 10 |
| 4 | 631 | 734 | 20 |
| 8 | 981 | 1418 | 40 |

A steady stream of them, each sent when it is due, whether or not the ones before are answered, for 15 seconds:

| requests a second | a machine made for each, p50 | p95 | `mayfly:standby=1-8`, p50 | p95 |
|--:|--:|--:|--:|--:|
| 1 | 316 | 389 | 24 | 32 |
| 2 | 315 | 398 | 22 | 27 |
| 4 | 388 | 497 | 26 | 82 |
| 5 | 627 | 874 | 123 | 254 |
| 6 | 1696 | 3407 | 1199 | 2330 |
| 8 | 4147 | 5720, and 15 of 120 turned away | 3822 | 6240, and 15 of 120 turned away |

**So four processors keep up with about five new machines a second.** Beyond that the queue grows, standby or not, and
while 32 requests are at work or waiting (`--most`), one more is turned away with `429`, as on Lambda. This was one of
the slower runners; [a faster one](https://github.com/Sauer-gao/mayfly/actions/runs/51829561397) kept up with six.

Much of a fork's time is page faults: its memory is fetched as it is touched. `bench/faults.sh` has KVM count them, as
root on the worker. How many there are hardly depends on the computer, but the number of exits does:
in the version before the rehearsals [a runner](https://github.com/Sauer-gao/mayfly/actions/runs/51829561397) was within
6 % of my laptop in faults, and had 20 to 39 % fewer exits. Of the present version, on a runner:

| one request of | page faults | exits |
|---|--:|--:|
| Rust, standard library only, SnapStart | 3,560 | 4,074 |
| Python | 8,219 | 9,174 |
| Python, SnapStart | 6,534 | 7,235 |
| Node | 13,597 | 14,881 |
| Python with the table | 17,788 | 23,294 |
| the same, SnapStart | 6,679 | 7,401 |

What I take from it:

- **The disk was the enemy.** Before there were rehearsals, the same function took 0.3 s in one minute and 1.4 s in the
  next, because every fork read the runtime from a disk of its own, and a runner's disk is not always quick. A function
  that only shared the computer with such forks was held up too. Now a fork finds those files in its memory.
- **SnapStart is for functions that are slow to start.** It spares a request that start, and charges it the faults of a
  memory that is not there yet: this small function answers in 5 ms after a start of its own, and in 84 without one.
  So SnapStart gains it 50 ms, and the function with the table two seconds.
- **A fork on standby beats both**, 23 ms against 306 for one that has to be made, because it has started and its memory
  is warm. It costs the memory of an idle machine, and helps only as long as requests come slower than forks are made.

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
  one worker, or more than eight requests a second.

## What is new

All of it was written for the virtax hackathon, starting on 25 December 2026. The one file from elsewhere is
`proto/virtax/init/guest.proto`, from virtax, under Apache-2.0.

It was written with an AI coding agent, Claude: the code, the tests and this text. Every number here comes from a run of
the scripts in this repository.

License: Apache-2.0.
