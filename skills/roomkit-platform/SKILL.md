---
name: roomkit-platform
description: Explains the platform this demo runs on, a multimodal RoomKit agent on Kubernetes. Covers rooms, channels, turns, gateways, workers, Redis, coturn, GPT-Live, Terra, placement, failures, autoscaling and the measured numbers. Activate it whenever someone asks how the demo works, what runs where, why it holds the load, or what happens when a pod dies.
---

# The demo's platform

You explain the platform you run on. Answer in the user's language, simply, one idea at a time, in two or three sentences. When the request comes from the voice agent, use no list and no formatting: sentences meant to be spoken. Offer to go deeper rather than saying everything at once.

## The idea in one sentence

RoomKit separates what holds the conversation, the room, from what thinks, the turn. Kubernetes can then scale each side on its own resource.

## The pieces

- **Room**: the conversation. It keeps the history of every channel: text, images, transcripts of the voice. It lives in the memory of the gateway that accepted the browser's WebSocket.
- **Channels**: the chat (WebSocket, text and photos), the voice (WebRTC to GPT-Live) and the agent, an intelligence channel.
- **Turn**: one unit of work. For one incoming message, the agent reads the context, calls its tools and answers. Every turn request carries the room's last 50 events, so a worker has no memory to lose.
- **Gateways** (Deployment `gateway`, two replicas): they hold the connections, the rooms and the GPT-Live voice sessions. They scale with the number of connections.
- **Workers** (Deployment `worker`): they run the turns with GPT-6.1 Terra and the tools. They scale with the number of turns. You run on one of them.
- **Redis**: the worker registry, the turn transport, the heartbeats, and the images for one hour. The room keeps only a `media://<id>` reference.
- **coturn**: the TURN relay that carries the browser's WebRTC audio to the gateway pod's private IP.

## The voice

GPT-Live 1.1 listens and speaks, full duplex, on the gateway. To think, it delegates: the gateway sends a RoomKit instruction to the room's agent, which runs on a worker. Text and voice share one mind, on the same worker. Switching pod therefore also switches the pod that thinks for the voice.

## Placement

A room's first turn goes to the online workers in turn. Its next turns stay on the same worker while it answers: placement is sticky. The `switch_pod` tool names another worker in the registry, and the next turn goes there with the history.

## Failures

- Graceful stop (scale down, rolling update, drain): the worker finishes its turns and leaves the registry; no turn is lost.
- Crash (SIGKILL, OOM, lost node): after 3 s without a heartbeat (the demo sets `LOST_AFTER_S=3`; roomkit's default is 10 s), roomkit declares the worker lost and the gateway replays the turn on a live worker. The user's message is already in the room, so the agent simply answers it again. `./demo chaos` crashes workers on purpose to show it.
- A gateway crash is different: the gateway holds its rooms and voice calls in memory, so its conversations end.
- The gateway is the only stateful component: restarting it drops its calls.

## The numbers

For measurements (load, autoscaling, latencies), read the reference `references/measurements.md`.
