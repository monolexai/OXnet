# OXnet

**Run lightweight AI agents across machines. Keep the result with the question that started it.**

OXnet is a persistent Rust host for [OX](https://github.com/monolexai/OXv0). It keeps multiple conversations available on one computer and lets a parent delegate a task to any other machine signed in to the same account. Each host runs its own tools and records the work in SQLite.

**Eight open conversations** used **31.3 MiB** of median macOS physical footprint [between turns](#how-many-conversations-can-stay-open), including the host and its clients. In separate [Mac ↔ Linux runs](https://docs.monolex.ai/guides/oxnet#what-recovery-looked-like), a child on each machine read a value for a parent on the other.

[Start locally](#start-locally) · [Connect your machines](#connect-your-machines) · [Build from source](#build-from-source) · [Memory](#how-many-conversations-can-stay-open) · [Full guide](https://docs.monolex.ai/guides/oxnet)

![A parent on macOS asks a child on Linux to read profile.txt. The current rule returns to the parent, which still needs a historical record.](assets/remote-read.svg)

## What another machine adds

Your laptop has an old instrument reading. A lab computer holds the calibration file. A remote child can read that file there. The result tells you what the file contains today. Your next question is whether the same rule was in use when the instrument recorded the reading.

| Capability | How it works |
| --- | --- |
| **Shared host** | Keep several sessions open and reconnect a terminal to the one you need. |
| **Parallel work** | Independent parent sessions can share a direct channel. After a burst, idle workers above the starting pool size can retire. |
| **Direct transfer** | Account signaling introduces the two hosts. A WebRTC data channel carries the task and result. |
| **Recovery** | Look up the original child after a disconnect and follow its result back to the parent. |

<details>
<summary>Follow the request, result and acknowledgement</summary>

```mermaid
sequenceDiagram
    participant P as Parent on laptop
    participant H as Lab host
    participant C as Child on lab host
    P->>H: Request a read on a named machine
    H->>C: Start the child in the asked folder
    C-->>H: Return the profile contents
    H-->>P: Deliver the result for this child
    P-->>H: Acknowledge the recorded result
```

</details>

## Start locally

OXnet runs on Apple silicon Macs and Linux x86_64. Installing `ox` brings it along:

```sh
curl -fsSL https://openclis.com/install.sh | sh -s -- ox
```

With OpenCLIs already installed, `openclis install oxnet` does the same. The programs are also attached to each [release](https://github.com/monolexai/OXnet/releases). [Installation choices](https://docs.monolex.ai/guides/oxnet#choose-your-installation)

Sign in on the machine that will call the model. For a Codex account, run these commands one at a time and complete the browser sign-in when prompted.

```sh
oxnet login openai-codex-device
oxnet logged-in
oxnet --new
```

Use `oxn` as a short form. Closing the terminal leaves the host available. Open `oxnet` again to return to the session for your directory. To select another session, use `oxnet --session UUID`.

`oxnet-runtime` supplies the host. The `oxnet` client supplies management commands such as `oxnet resident service status`. For a remote task, check provider access on the machine that will call the model.

| Command | Effect |
| --- | --- |
| `oxnet status` | Inspect the selected host without starting it. |
| `oxnet start` | Start the host without opening a terminal session. |
| `oxnet --once 'Describe this project in one sentence.'` | Make a model request and print the completed reply. |
| `oxnet stop` | Stop the host and cancel active work. |

## Connect your machines

Sign in to the same Monolex account on each machine. That is the whole setup.

```sh
monosystem login
```

`monosystem` is installed with OXnet.

A machine takes tasks while its OXnet host runs. `oxnet` starts one, and a [resident service](https://docs.monolex.ai/guides/oxnet#run-a-resident-service) keeps one running. The hosts find each other by themselves. Name the machine in your request.

> On my lab machine, read ~/archive/profile.txt and return the first line exactly, including punctuation. If the file cannot be read, tell me what prevented it.

Compare the answer with the line in the file. One conversation can use several machines at the same time, and work can go in both directions. The child uses the parent's model when that machine is signed in to it, and otherwise the machine's own default model. The answer says so when the model differs. [More about connecting machines](https://docs.monolex.ai/guides/oxnet#connect-your-machines)

### What may another machine do here?

By default an agent from another of your machines may use every tool and folder, as if you had started it there. A setting on the receiving machine lowers that.

```sh
oxnet-runtime settings remote_agents folder
```

| Setting | What an agent from another machine may do |
| --- | --- |
| `full` | Use every tool and folder. This is the default. |
| `folder` | Read and write files in one folder, without `bash`. Choose it with `remote_agents_folder`. |
| `off` | Nothing. The asking machine is told that remote agents are off. |

On a Mac, `oxnet settings remote_agents folder` does the same.

### What crosses the connection?

Account signaling helps the peers find each other. Once the direct channel opens, the hosts exchange the child request and result over WebRTC. Each host can also send data to its configured model provider. Choose the machine and provider with that in mind.

### What if the connection drops?

The hosts connect again by themselves. The child goes on, and its answer arrives on the original task, also after either host restarts. Wait for it before asking again. Repeating a task can repeat its effects.

In one two-Mac run, a lost acknowledgement led to two deliveries of the same result. The parent recorded it once. In a separate Mac/Linux study, two parent sessions shared one direct channel per run. All eight replies reached the correct parent. Six met every requested condition. In two replies the child supplied eleven of twelve requested characters. **A receipt can establish delivery. Checking the answer requires the original evidence.**

[Recovery procedure and observations](https://docs.monolex.ai/guides/oxnet#recover-an-interrupted-task)

## How many conversations can stay open?

Keeping several explanations available gives you a place to take a new clue. In a study on Apple Silicon, one shared host and eight connected clients used a median **31.3 MiB of physical footprint** between turns.

![Median macOS physical footprint for the shared OX host and clients. One conversation used 13.8 MiB, four used 21.2 MiB, and eight used 31.3 MiB.](assets/memory.png)

The same runs also measured **summed resident set size (RSS)**. Shared pages can contribute to several processes.

| Conversations | Physical footprint | Summed RSS |
| ---: | ---: | ---: |
| 1 | 13.8 MiB | 35.7 MiB |
| 4 | 21.2 MiB | 59.8 MiB |
| 8 | 31.3 MiB | 92.1 MiB |

Each conversation completed eleven turns against a fixed local endpoint. Requests ran one at a time. Each number is the median of three runs, sampled one second after the last turn. Active tools and simultaneous model calls have different costs.

To reproduce the chart and table from the [trial data](assets/resident-trials.csv), select `runtime=v1` and `turns_each=11`. Group by `conversations` and take the medians of `footprint_MiB` and `rss_MiB`.

[Measurement methods and limits](https://docs.monolex.ai/guides/ox-performance) · [Research on communicating branches](https://docs.monolex.ai/guides/ox-research)

## Build from source

Use recent stable Rust, Git, a C toolchain and `shasum`. On Debian or Ubuntu, install `pkg-config`, `libdbus-1-dev` and `libssl-dev`. If you use a custom development prefix, set `PKG_CONFIG_PATH` so that `pkg-config --modversion dbus-1` finds D-Bus.

```sh
git clone --recurse-submodules https://github.com/monolexai/OXnet.git
cd OXnet
./scripts/build-ox1.sh
./oxnet --version
./oxnet --new
```

The build places the client, host and terminal together in `.local/ox1/current`. Use `./oxnet` in place of `oxnet` for this build. See [runtime sockets](NATIVE-RUNTIME-SOCKETS.md) to select a separate host root.

## Contributing

| Component | Responsibility |
| --- | --- |
| [Client](client) | Attach to the host and select a session. |
| [OSOX](https://github.com/monolexai/OSOX) | Draw the terminal and handle input. |
| [Host](oxnet-runtime/src/host) | Admit work, schedule workers and manage workspace access. |
| [Journal](oxnet-runtime/src/journal) | Record operations and results in SQLite. |
| [Remote protocol](oxnet-remote-wire) | Define messages exchanged between hosts. |

When reporting an interruption, include versions, operating systems, whether the host restarted, and the last stage observed on each side. Keep credentials, endpoint files and private workspace contents out of reports.

[Client commands](client/src/initiate/initiate.md) · [Runtime guide](oxnet-runtime) · [Apache-2.0](LICENSE)
