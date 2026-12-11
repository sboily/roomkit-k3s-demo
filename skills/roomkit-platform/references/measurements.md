# Measurements of December 11, 2026

A k3s ARM64 cluster on a laptop, a Docker VM with 4 vCPUs, two gateways. Load tests use the fixture, which imitates OpenAI at no cost: they measure the platform, not the model.

## Mixed load, 40 rooms

- One worker: 80 turns out of 80 in 15.9 s. 60 text turns and 20 voice turns, all on that worker. Chat p95 46 ms, voice p95 550 ms.
- Three workers: 80 turns out of 80 in 15.9 s. Turns split 24, 28 and 28, text and voice together.
- The voice's 550 ms cover the delegation, the turn on a worker and the way back to GPT-Live, plus 400 ms of waiting for silence that imitate end-of-speech detection.

## Autoscaling

- 5,000 text rooms, 30,000 turns out of 30,000 in 48 s, that is 621 turns per second, p95 55 ms.
- The HPA targets 65 % of the CPU request. It goes from 1 to 4 then 8 workers in 30 s.
- With a real model, a worker mostly waits on the network: in production, autoscale on turns in flight.

## Failures

- Graceful deletion of a worker: the next 6 turns are served by another worker, without error.
- SIGKILL of a worker mid-turn (OpenAI mode, `./demo chaos --violent`, `LOST_AFTER_S=3`): the worker is declared lost 5.0 s after the question, the turn is replayed on a live worker, and the answer arrives at 7.8 s, with no error. With roomkit's default 10 s timeout it took 14.0 s. A pod restarted in place is back in 2.0 s; a second crash within a minute waits for Kubernetes' back-off (13 s).

## With OpenAI

- With the `low` reasoning effort: a text answer with a tool call in 2.0 to 2.5 s, the platform explained, skill included, in 3.4 s, a drawing in 7 to 10 s, a photo described in 1.6 s.
- Voice session ready in 1 to 2 s. A delegated voice turn takes 2.2 s on the worker.
