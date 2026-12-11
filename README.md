# A multimodal agent on Kubernetes with roomkit

English · [Français](README.fr.md)

One tab, one conversation. You type, you talk, you show a photo, you ask for a drawing: everything lands in the same [roomkit](https://github.com/roomkit-live/roomkit-rs) room. GPT-Live listens and speaks from the gateway that holds the WebRTC call. Every agent turn, typed or spoken, runs on a pool of Rust workers. Ask the agent to switch pods, by keyboard or by voice, and the conversation carries on from another worker, live. Each layer scales on its own, and losing a worker does not lose the conversation.

[Your cloud native agent platform · HTML slides](presentation/index.html), also [in French](presentation/fr.html). From a clone, open the file in your browser. The arrow keys change slides, **S** shows the contents, **N** the notes, **P** opens the presenter view (notes, next slide and timer, kept in sync with the projected window) and **F** goes full screen. The deck works offline. Its demo link points at the local cluster.

## Start on a laptop

You need Docker with Buildx, kubectl, OpenSSL and curl. If k3d is missing, the launcher downloads version 5.9.0 into `.tools/` and checks its SHA-256. The load generator uses `uv`. From a clone of the repository:

```sh
./demo up
```

Open **http://127.0.0.1:8080**. In a second terminal, `./demo logs` follows the gateway and worker logs live: every message, every voice delegation, every tool call, the model, its latency and the pod that served the turn. Pods that start during the demo join the stream. The script creates a k3s cluster named `roomkit-demo`, builds the image for the machine's architecture and imports it into the cluster. The first run pulls the images and compiles the Rust dependencies; later runs reuse the Docker cache. The demo cluster's kubeconfig is written to `.kubeconfig`, which Git ignores. Ports 8080 and 3478 must be free locally.

The default **fixture** mode lets you rehearse with no key and no bill. The browser, WebRTC, TURN, the pods, Redis, the roomkit engine and the tool calls are all real. A local service imitates the three OpenAI APIs in use. The Responses API serves the workers' agent: depending on the request, it calls `locate_agent`, `switch_pod`, the platform skill or `generate_image`. The Images API always returns the same lighthouse. The GPT-Live WebSocket waits for a quarter second of sound followed by a pause, "hears" a question, delegates it to the application, then speaks the worker's answer as an 880 Hz tone.

## Talk to OpenAI

Pass the key in a file or in `OPENAI_API_KEY`.

```sh
MODE=openai OPENAI_KEY_FILE=~/.secrets/openai ./demo up
```

The launcher stores the key in the **`openai` Kubernetes Secret** of the `roomkit-demo` namespace. The gateways and the workers read it server side. The `settings` ConfigMap holds the public settings. The key needs access to these models.

| Role | Default model | Variable |
| --- | --- | --- |
| Voice: listening and speaking | `gpt-live-1.1`, voice `brise` | `LIVE_MODEL`, `LIVE_VOICE` |
| Agent: chat and the voice's reasoning | `gpt-6.1-terra`, `low` reasoning effort | `REASONING_MODEL`, `REASONING_EFFORT` |
| Drawing | `gpt-image-2.6-flare`, `medium` quality | `IMAGE_MODEL`, `IMAGE_QUALITY` |

GPT-Live listens and speaks at the same time. When it has to think or act, it delegates in integrator mode: the gateway turns the delegation into a roomkit instruction addressed to the room's agent, which runs on a worker with Terra and its tools, then GPT-Live speaks the answer. Chat and voice share one agent, on the same worker. The agent calls Terra through the Responses API, the only one through which GPT-6.1 Terra accepts tools. [OpenAI models](https://developers.openai.com/api/docs/models) · [GPT-Live](https://developers.openai.com/api/docs/guides/live) · [GPT-Live delegation](https://developers.openai.com/api/docs/guides/live-delegation) · [Image generation](https://developers.openai.com/api/docs/guides/image-generation)

In the browser:

- **Type**: the agent answers, and the page notes the worker that served the turn. Top right, one chip per worker in the pool; the highlighted one holds the room.
- **Ask where it runs**: `locate_agent` returns the pod, its node, its IP, its uptime, the model and the pool size.
- **Ask it to switch pods**: `switch_pod` picks another worker, the highlighted chip moves, and the next turn runs there with the whole history.
- **Ask how the platform works**: the agent activates the `roomkit-platform` skill, kept in `skills/`, and answers from it.
- **Show an image**: the **Image** button, drag and drop, or paste. The browser scales it down to 1280 px, then the agent sees it.
- **Ask for a drawing**, typed or spoken: the image arrives in the chat.
- **Talk**: the button opens a WebRTC call. Speak freely; GPT-Live can interrupt and be interrupted. Your words and its words are written into the chat as they are spoken. The voice thinks on the same worker as the chat: ask it out loud to switch pods, or what it just drew.

The four suggestions above the input send these requests in one click. The thread scrolls inside the page and the input stays in view. The agent and the voice answer in the user's language.

In OpenAI mode, the voice you hear is synthetic and the images are AI-generated.

## What changes when you add pods

```mermaid
flowchart LR
    B[Browser] -->|WebSocket · text, images, signaling| G[roomkit gateways · rooms, GPT-Live]
    B -->|WebRTC · TURN relay over TCP| T[coturn]
    T <-->|Opus · pod network| G
    G <-->|GPT-Live session · delegations| L[OpenAI GPT-Live]
    G <-->|turns and placement · images| R[(Redis)]
    R <--> W[Rust workers · agent, tools, skill]
    W <-->|Responses · Images| O[OpenAI]
```

A WebSocket connection creates a room in its gateway's memory. The SDP offer and answer travel over the same connection. WebRTC carries the sound on a two-way Opus track, which the gateway relays to the GPT-Live session. The TURN relay reaches the pods' private addresses. In k3d, two TCP ports published on loopback reach the Kubernetes Services.

A GPT-Live delegation becomes a roomkit instruction (`EventType::Instruction`) addressed to the agent: the room does not store it, only the answer, which points back to it (`responds_to`). The gateway reads that answer and hands it to GPT-Live, which speaks it.

Images never travel inside turns. Their bytes stay in Redis for an hour, the room only carries a `media://<id>` reference, and the worker reads the image back at turn time (roomkit-ai's `ImageResolver`). When the agent draws, the worker does not own the room: it publishes the image through the gateway that owns it (`current_turn_host().send_event`). Any gateway then serves `/media/<id>`.

roomkit keeps an agent's placement in its room as long as its executor is available. After adding **workers**, open new rooms to see them spread, or ask the agent to switch pods: `switch_pod` records another worker as the room's holder in roomkit's registry (`TurnRegistry::hold`), and the next placement reads it, as it would after a failure. Alone in the pool, the agent says so and suggests the scaling command: a good moment to run it live. Adding **gateways** raises the number of concurrent connections and voice calls; the deployment starts two. An active conversation stays on its gateway. Closing the tab releases the room. Restarting a gateway drops its calls and loses their in-memory history.

## Lose a worker

With at least two workers, keep a tab open and `./demo logs` running, start the chaos, then ask questions:

```sh
./demo chaos --violent          # crash each worker the moment it starts a turn, until Ctrl-C
./demo chaos --violent --every 10   # that, plus one worker every 10 s
./demo chaos                    # crash the workers one after the other, every 10 s
./demo chaos --every 5
./demo chaos <pod suffix>       # crash this pod once, e.g. ./demo chaos k586d
```

`chaos` kills the process with SIGKILL, the way a panic or the OOM killer ends it: no graceful shutdown. In violent mode, the worker that takes your question crashes half a second into the turn. The replayed turn is spared, so each question crashes once and is then answered, and the next question crashes the next worker. The loops never touch the last ready worker, and have a new pod replace each one they crash: a container killed again and again makes Kubernetes wait longer and longer before restarting it (CrashLoopBackOff). A single crash lets Kubernetes restart the container under the same pod name. On k3d the kill happens on the node; on another cluster, `chaos` force-deletes the pod. After 3 s without a heartbeat, roomkit declares the worker lost: the demo sets `LOST_AFTER_S=3`, where roomkit's default `heartbeat_timeout` is 10 s. The gateway then replays the turn on a live worker: the user's message is already in the room, so it asks the agent to answer it again, and the page notes the replay. A turn sent to a worker that died at rest gets the same treatment. The gateway owns the room and attaches the last 50 events to every turn request, so the agent keeps the thread.

On a graceful shutdown (`./demo kube delete pod`, scale down, rolling update), the worker finishes its running turns before leaving the registry, and nothing needs replaying. A gateway is different: it holds its rooms and voice calls in memory, so crashing one ends its conversations.

## Load demo

In a second terminal, from the repository, follow the pods and what they do.

```sh
./demo logs
```

In a third, compare one and three replicas under the same load.

```sh
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25
./demo kube scale deployment/worker --replicas=3
./demo kube rollout status deployment/worker
uv run scripts/load.py --rooms 40 --concurrency 8 --turns 2 --voice-percent 25 --min-workers 3
```

The script opens up to eight concurrent conversations. Of forty rooms, thirty write to the agent over the chat WebSocket and ten talk to it in real time with aiortc. The JSON reports the expected and completed turns, the errors, p50/p95/p99, text and voice turns per worker (`text_turns_per_worker`, `voice_turns_per_worker`), voice turns per gateway (`voice_turns_per_gateway`) and rooms per gateway. The process exits non-zero if a session fails, a turn is missing, or fewer workers than `--min-workers` served turns.

- **Chat**: time from sending the text to the text agent's answer in the right room. In rehearsal, the script checks that the pod named by the tool is the worker that served the turn.
- **Voice**: time from the end of the question to audible audio at the client. It includes the delegation, the turn on a worker and the return to GPT-Live. The fixture waits for 400 ms of silence before treating the question as finished, like an end-of-speech detector; that wait is part of the measurement. In rehearsal, the script also checks the frequency of the answering tone. ICE negotiation is excluded.
- **Throughput**: completed turns divided by the run's total time, connection setup included. The generator runs a closed loop. To look for saturation, raise the concurrency step by step and watch the generator's own resources too.

For a reproducible heavy load, use fixture mode. In OpenAI mode, the script requires `--live` and the calls are billed. To test the real voice, provide a mono PCM16 WAV at 48 kHz with a spoken question shorter than 19 seconds.

```sh
uv run scripts/load.py --live --rooms 1 --concurrency 1 --turns 1 --voice-percent 100 --wav question.wav
```

To show CPU autoscaling, enable the HPA after the manual comparison. It targets 65% of the worker's CPU requests, between one and eight replicas, and depends on Metrics Server. Waiting on a remote API can keep the CPU low. On stage, the `text_turns_per_worker` counter shows directly whether the new replicas served work.

```sh
./demo kube apply -f k8s/hpa.yaml
./demo kube get hpa -w
```

From another terminal, keep a text load running across several Metrics Server scrapes. Adjust the number of rooms to the machine's speed.

```sh
uv run scripts/load.py --rooms 5000 --concurrency 32 --turns 6 --voice-percent 0
```

Measured on December 11, 2026 on the validation laptop (k3s on ARM64, a 4 vCPU Docker VM), in fixture mode, with two gateways:

| Run | Result |
| --- | --- |
| 40 mixed rooms, 1 worker | 80 of 80 turns in 15.9 s: 60 text turns and 20 voice turns, all on the worker. Chat p95 46 ms, voice p95 550 ms. |
| 40 mixed rooms, 3 workers | 80 of 80 turns in 15.9 s, split **24, 28 and 28** across workers, text and voice together. Chat p95 45 ms, voice p95 550 ms. |
| 5,000 text rooms, HPA | 30,000 of 30,000 turns in 48 s, 621 turns per second, p95 55 ms. The HPA went from 1 to 4 then 8 workers in 30 s. |
| Graceful deletion of a worker | The room's next 6 turns served by another worker, with no error. |
| SIGKILL of a worker mid-turn, OpenAI mode | `./demo chaos --violent`, worker lost after 3 s: the turn was replayed on a live worker, and the answer arrived 7.8 s after the question, with no error. |

The mixed profile shows how conversations are placed, not a capacity gain: with a simulated model, one worker is enough. The sustained run exercises the autoscaler.

## Another k3s or Kubernetes cluster

Use an image every node can pull. The manual **Build demo image** workflow builds it for Linux AMD64 and ARM64 and publishes it to GHCR under the `sha-<full commit>` tag. The package must be reachable from the cluster. With an image already published, `IMAGE=… ./demo up` also skips the local build. [Creating a k3d cluster](https://k3d.io/stable/usage/commands/k3d_cluster_create/) · [Importing images into k3d](https://k3d.io/stable/usage/commands/k3d_image_import/)

```sh
export KUBECONFIG=/path/to/kubeconfig
export IMAGE=ghcr.io/my-org/roomkit-k3s-demo:sha-my-commit
MODE=openai ./demo deploy
./demo forward
```

`deploy` uses the current Kubernetes context, where the Services stay internal. `forward` opens the interface and the relay on your machine for a single tester. For remote load runs, use a stable link to both Services. On a private cluster, `./demo nodeports` exposes the gateway on 30080/TCP and TURN on 30478/TCP. An SSH tunnel to a reachable node gives the browser the same local origin:

```sh
ssh -N -L 8080:127.0.0.1:30080 -L 3478:127.0.0.1:30478 user@node
```

Change the destination address to the node's private IP if its NodePorts are bound there. For a domain, terminate HTTPS/WSS in front of the gateway and set `TURN_URL` to the relay clients can reach at deploy time. This demo targets a private environment. Opening it to the public with a billable key needs access control on the sessions and the relay. The OpenAI quota and the TURN bandwidth stay shared across pods.

## Shut it down

```sh
./demo down
```

On an existing cluster, `./demo kube delete namespace roomkit-demo` removes the demo's resources if that namespace is reserved for it.

## License

[MIT](LICENSE). The fonts in `web/fonts/` (Space Grotesk, Inter, JetBrains Mono) are under the SIL Open Font License 1.1, with their licenses next to them. `LICENSE-OPUS` covers the Opus codec compiled into the image.
