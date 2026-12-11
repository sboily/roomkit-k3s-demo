# /// script
# requires-python = ">=3.11"
# dependencies = ["aiortc==1.14.0", "numpy>=1.26,<3", "websockets>=14,<17"]
# ///
"""Concurrent RoomKit conversations over WebSocket and real Opus/WebRTC."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
import time
import urllib.request
import wave
from collections import Counter, defaultdict
from fractions import Fraction
from pathlib import Path
from urllib.parse import urlsplit

import numpy as np
from aiortc import (
    AudioStreamTrack,
    RTCConfiguration,
    RTCIceServer,
    RTCPeerConnection,
    RTCSessionDescription,
)
from av import AudioFrame
from websockets.asyncio.client import connect

RATE = 48000
QUESTION = "Which Kubernetes pod is executing this turn? Use locate_agent and give its exact name."


class Microphone(AudioStreamTrack):
    def __init__(self, samples: np.ndarray) -> None:
        super().__init__()
        self.samples = samples
        self.position = len(samples)
        self.pts = 0
        self.start = None

    def speak(self) -> None:
        self.position = 0

    async def recv(self) -> AudioFrame:
        if self.start is None:
            self.start = time.monotonic()
        await asyncio.sleep(max(0, self.start + self.pts / RATE - time.monotonic()))
        block = np.zeros((1, 960), dtype=np.int16)
        part = self.samples[self.position : self.position + 960]
        block[0, : len(part)] = part
        self.position += len(part)
        frame = AudioFrame.from_ndarray(block, format="s16", layout="mono")
        frame.pts, frame.time_base, frame.sample_rate = (
            self.pts,
            Fraction(1, RATE),
            RATE,
        )
        self.pts += 960
        return frame


async def read(socket, expected: str) -> dict:
    message = json.loads(await socket.recv())
    if message.get("type") != expected:
        raise ValueError(
            f"expected {expected}, received {message.get('type')}: {message.get('message', '')}"
        )
    return message


async def hear(track, audible: asyncio.Event, fixture: bool) -> None:
    while True:
        frame = await track.recv()
        # aiortc decodes Opus to interleaved stereo s16.
        pcm = frame.to_ndarray().flatten().astype(np.float64)
        pcm = (
            pcm[:: len(frame.layout.channels)]
            if not frame.format.is_planar
            else pcm[: frame.samples]
        )
        if len(pcm) and np.sqrt(np.mean(pcm**2)) > 350:
            freq = np.argmax(np.abs(np.fft.rfft(pcm))) * frame.sample_rate / len(pcm)
            if not fixture or abs(freq - 880) < 65:
                audible.set()


async def open_peer(
    socket, mic: Microphone, fixture: bool, tasks: list, peer, audible
) -> None:
    connected = asyncio.Event()

    @peer.on("connectionstatechange")
    def state_change():
        if peer.connectionState in ("connected", "failed", "closed"):
            connected.set()

    @peer.on("track")
    def on_track(track):
        tasks.append(asyncio.create_task(hear(track, audible, fixture)))

    peer.addTrack(mic)
    await peer.setLocalDescription(await peer.createOffer())
    await socket.send(json.dumps({"type": "offer", "sdp": peer.localDescription.sdp}))
    answer = await read(socket, "answer")
    await peer.setRemoteDescription(
        RTCSessionDescription(sdp=answer["sdp"], type="answer")
    )
    await connected.wait()
    if peer.connectionState != "connected":
        raise RuntimeError("ICE/DTLS connection failed")


def input_samples(path: Path | None) -> np.ndarray:
    if path is None:
        t = np.arange(RATE * 3 // 4) / RATE
        return (np.sin(2 * np.pi * 440 * t) * 9000).astype(np.int16)
    with wave.open(str(path), "rb") as wav:
        if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate()) != (1, 2, RATE):
            raise ValueError("--wav requires mono 48 kHz PCM16")
        if not 0.1 <= wav.getnframes() / RATE < 19:
            raise ValueError("--wav must last between 0.1 and 19 seconds")
        return np.frombuffer(wav.readframes(wav.getnframes()), dtype="<i2")


def get_config(base: str, timeout: float) -> dict:
    with urllib.request.urlopen(base + "/config", timeout=timeout) as response:
        return json.load(response)


async def run(args) -> int:
    base = args.url.rstrip("/")
    parsed = urlsplit(base)
    if parsed.scheme not in ("http", "https"):
        raise ValueError("--url requires http:// or https://")
    config = await asyncio.to_thread(get_config, base, args.timeout)
    fixture = config["mode"] == "fixture"
    if not fixture and not args.live:
        raise ValueError("pass --live to send billable OpenAI requests")
    voice_rooms = (args.rooms * args.voice_percent + 50) // 100
    if not fixture and voice_rooms and args.wav is None:
        raise ValueError("live voice needs --wav with a spoken question")
    samples = input_samples(args.wav)
    rtc = RTCConfiguration(
        iceServers=[RTCIceServer(**s) for s in config["rtc"].get("iceServers", [])]
    )
    url = (
        ("wss" if parsed.scheme == "https" else "ws")
        + "://"
        + parsed.netloc
        + parsed.path
        + "/ws"
    )
    latencies = defaultdict(list)
    workers, gateways, errors = Counter(), Counter(), Counter()
    semaphore = asyncio.Semaphore(args.concurrency)

    async def room(index: int) -> None:
        # Spread voice sessions throughout the run, including runs with several batches.
        previous_voice_rooms = index * voice_rooms // args.rooms
        voice = (index + 1) * voice_rooms // args.rooms > previous_voice_rooms
        mode = "voice" if voice else "chat"
        async with semaphore:
            tasks = []
            peer = None
            try:
                async with connect(
                    url, open_timeout=args.timeout, close_timeout=2
                ) as socket:
                    async with asyncio.timeout(args.timeout):
                        welcome = await read(socket, "ready")
                        if welcome["mode"] != config["mode"]:
                            raise ValueError("gateway mode changed")
                        gateways[welcome["gateway"]] += 1
                        if voice:
                            mic, audible = Microphone(samples), asyncio.Event()
                            peer = RTCPeerConnection(rtc)
                            await open_peer(socket, mic, fixture, tasks, peer, audible)
                    for _ in range(args.turns):
                        async with asyncio.timeout(args.timeout):
                            if voice:
                                await socket.send('{"type":"record"}')
                                await read(socket, "recording")
                                mic.speak()
                                await asyncio.sleep(len(samples) / RATE + 0.25)
                                audible.clear()
                            start = time.perf_counter()
                            frame = (
                                {"type": "stop"}
                                if voice
                                else {"type": "chat", "text": QUESTION}
                            )
                            await socket.send(json.dumps(frame))
                            reply = await read(socket, "reply")
                            if (
                                reply["room"] != welcome["room"]
                                or reply["source"] != mode
                                or not reply["text"].strip()
                            ):
                                raise ValueError("invalid or cross-room reply")
                            if fixture and reply["worker"] not in reply["text"]:
                                raise ValueError("tool result and executor disagree")
                            if voice:
                                await audible.wait()
                            elapsed = time.perf_counter() - start
                            if voice:
                                await read(socket, "played")
                                # Wait out the last queued audio before checking the next reply.
                                await asyncio.sleep(0.35)
                            latencies[mode].append(round(elapsed * 1000, 1))
                            workers[reply["worker"]] += 1
            except Exception as exc:  # noqa: BLE001 - report each failed session, let its peers finish.
                errors[f"{mode}: {type(exc).__name__} {str(exc)[:160]}"] += 1
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                if peer:
                    await peer.close()

    start = time.perf_counter()
    await asyncio.gather(*(room(index) for index in range(args.rooms)))
    duration = time.perf_counter() - start
    summary = {}
    for mode, times in latencies.items():
        times.sort()
        summary[mode] = {
            "turns": len(times),
            **{
                f"p{p}_ms": times[math.ceil(len(times) * p / 100) - 1]
                for p in (50, 95, 99)
            },
        }
    success = sum(workers.values())
    print(
        json.dumps(
            {
                "mode": config["mode"],
                "rooms": args.rooms,
                "concurrency": args.concurrency,
                "planned_turns": args.rooms * args.turns,
                "completed_turns": success,
                "elapsed_s": round(duration, 2),
                "turns_per_s": round(success / duration, 2),
                "latency": summary,
                "turns_per_worker": workers,
                "rooms_per_gateway": gateways,
                "session_errors": errors,
            },
            indent=2,
        )
    )
    return int(
        bool(errors)
        or success != args.rooms * args.turns
        or len(workers) < args.min_workers
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--rooms", type=int, default=12)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--turns", type=int, default=2)
    parser.add_argument("--voice-percent", type=int, default=25)
    parser.add_argument("--min-workers", type=int, default=1)
    parser.add_argument("--timeout", type=float, default=45)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--wav", type=Path)
    args = parser.parse_args()
    if (
        min(args.rooms, args.concurrency, args.turns, args.min_workers, args.timeout)
        <= 0
        or not 0 <= args.voice_percent <= 100
    ):
        parser.error("counts and timeout must be positive, voice-percent must be 0–100")
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
