# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Crash pods on purpose during the demo. The process gets SIGKILL with no
graceful shutdown, the way a panic or the OOM killer ends it. roomkit declares
the worker lost after its heartbeat timeout, and the gateway replays the turn
on a live worker.

    uv run scripts/chaos.py              crash the workers one after the other, every 10 s
    uv run scripts/chaos.py --every 5    the same, every 5 s
    uv run scripts/chaos.py --violent    crash every worker the moment it starts a turn
    uv run scripts/chaos.py --violent --every 10    both at once
    uv run scripts/chaos.py k586d        crash this pod once, worker or gateway

The loops never touch the last ready worker, and replace each pod they crash
with a new one: a container killed again and again makes Kubernetes wait
longer and longer before restarting it (CrashLoopBackOff). In violent mode,
the replayed turns are spared, so every question crashes once and is answered.

On k3d the kill happens on the node itself. On another cluster the pod is
force-deleted instead, and its Deployment starts a new one.
"""

from __future__ import annotations

import argparse
import json
import os
import queue
import re
import subprocess
import sys
import threading
import time
from datetime import datetime

NAMESPACE = os.environ.get("NAMESPACE", "roomkit-demo")
TTY = sys.stdout.isatty()
# A worker's log line when a turn starts; replays are left alone.
STARTED = re.compile(r"· (chat|voice) turn started")
lock = threading.Lock()
streams: list[subprocess.Popen] = []


def say(text: str) -> None:
    label = "\033[31mchaos\033[0m" if TTY else "chaos"
    with lock:
        print(f"{datetime.now():%H:%M:%S} {label} · {text}", flush=True)


def run(*command: str) -> str:
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


def pods() -> list[dict]:
    """The gateway and worker pods, with their node, readiness and restarts."""
    found = json.loads(
        run(
            "kubectl",
            "-n",
            NAMESPACE,
            "get",
            "pods",
            "-l",
            "app in (gateway,worker)",
            "-o",
            "json",
        )
    )
    listed = []
    for pod in found["items"]:
        if pod["metadata"].get("deletionTimestamp"):
            continue
        statuses = pod["status"].get("containerStatuses") or [{}]
        listed.append(
            {
                "name": pod["metadata"]["name"],
                "app": pod["metadata"]["labels"].get("app"),
                "node": pod["spec"].get("nodeName"),
                "ready": all(status.get("ready") for status in statuses),
                "restarts": sum(status.get("restartCount", 0) for status in statuses),
            }
        )
    return sorted(listed, key=lambda pod: pod["name"])


def workers() -> list[dict]:
    """The ready workers, in name order."""
    return [p for p in pods() if p["app"] == "worker" and p["ready"]]


def short(name: str) -> str:
    return f"{name.split('-', 1)[0]}-{name.rsplit('-', 1)[-1]}"


def on_k3d(node: str | None) -> bool:
    """k3d nodes are Docker containers named after the node."""
    if not node:
        return False
    probe = subprocess.run(
        ["docker", "inspect", node], capture_output=True, check=False
    )
    return probe.returncode == 0


def crash(pod: dict, replace: bool = False) -> str:
    """Kill the pod's process; with `replace`, have a new pod take its place."""
    node = pod["node"]
    if on_k3d(node):
        containers = run(
            "docker", "exec", node, "crictl", "ps", "-q",
            "--label", f"io.kubernetes.pod.name={pod['name']}",
            "--label", f"io.kubernetes.pod.namespace={NAMESPACE}",
        ).split()  # fmt: skip
        for container in containers:
            pid = run(
                "docker", "exec", node, "crictl", "inspect",
                "-o", "go-template", "--template", "{{.info.pid}}", container,
            ).strip()  # fmt: skip
            run("docker", "exec", node, "kill", "-9", pid)
        if replace:
            run(
                "kubectl", "-n", NAMESPACE, "delete", "pod", pod["name"], "--wait=false"
            )
            return "SIGKILL, new pod"
        return "SIGKILL"
    run(
        "kubectl", "-n", NAMESPACE, "delete", "pod", pod["name"],
        "--grace-period=0", "--force", "--wait=false",
    )  # fmt: skip
    return "force-deleted, new pod"


def back(pod: dict, how: str, started: float, limit: float = 90) -> None:
    """Wait until the pod is serving again, or a replacement is."""
    before = {p["name"] for p in pods() if p["app"] == pod["app"]}
    while time.monotonic() - started < limit:
        time.sleep(0.5)
        for other in pods():
            same = other["name"] == pod["name"] and other["restarts"] > pod["restarts"]
            new = other["app"] == pod["app"] and other["name"] not in before
            if other["ready"] and (same or ("new pod" in how and new)):
                note = (
                    f"restart {other['restarts']}"
                    if same
                    else f"replaced by {short(other['name'])}"
                )
                say(
                    f"{short(other['name'])} ready again, {note}, after {time.monotonic() - started:.1f} s"
                )
                return
    say(f"{short(pod['name'])} not back after {limit:.0f} s")


def once(wanted: str) -> int:
    """Crash one pod, named in full or by its suffix, and wait for it."""
    listed = pods()
    matches = [
        p for p in listed if p["name"] == wanted or p["name"].endswith("-" + wanted)
    ]
    if len(matches) != 1:
        say(
            f"no single pod matches {wanted!r}; pods: {', '.join(short(p['name']) for p in listed)}"
        )
        return 1
    pod, started = matches[0], time.monotonic()
    how = crash(pod)
    effect = {
        "worker": "a turn it was running is replayed on a live worker once roomkit declares it lost (LOST_AFTER_S)",
        "gateway": "its rooms and calls end; the browser must reload",
    }[pod["app"]]
    say(f"{short(pod['name'])} crashed ({how}) · {effect}")
    back(pod, how, started)
    return 0


# The pods a loop has decided to crash: the two loops of `--violent --every`
# share it, so that together they never crash the last ready worker.
doomed: set[str] = set()


def claim(name: str, ready: list[dict]) -> bool:
    """Whether `name` may crash: another ready worker must stay up."""
    with lock:
        if name in doomed or not any(p["name"] not in (name, *doomed) for p in ready):
            return False
        doomed.add(name)
        return True


def in_turn(every: float) -> None:
    """Crash the ready workers one after the other, in name order."""
    say(f"the workers crash one after the other, every {every:g} s. Ctrl-C to stop.")
    last = ""
    while True:
        ready = [p for p in workers() if p["name"] not in doomed]
        # The next name after the last one crashed, wrapping around.
        pod = next((p for p in ready if p["name"] > last), ready[0] if ready else None)
        if pod is None or not claim(pod["name"], ready):
            say("waiting: the last ready worker is never crashed")
        else:
            last = pod["name"]
            say(f"{short(pod['name'])} crashed ({crash(pod, replace=True)})")
        time.sleep(every)


def violent(delay: float) -> None:
    """Crash each worker as soon as it starts a turn: the one serving you."""
    say(
        f"violent: every worker that starts a turn crashes {delay:g} s in. Replays are spared, "
        "and the last ready worker is never touched. Ctrl-C to stop."
    )
    starts: queue.Queue[tuple[str, str]] = queue.Queue()
    followed: set[str] = set()

    def follow(name: str) -> None:
        stream = subprocess.Popen(
            ["kubectl", "-n", NAMESPACE, "logs", "-f", "--tail=0", f"pod/{name}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        streams.append(stream)
        for line in stream.stdout:
            if match := STARTED.search(line):
                starts.put((name, match.group(1)))

    def strike(name: str, via: str) -> None:
        time.sleep(delay)
        ready = workers()
        pod = next((p for p in ready if p["name"] == name), None)
        if pod is None or name in doomed:
            return
        if not claim(name, ready):
            say(f"{short(name)} spared: it is the last ready worker")
            return
        say(
            f"{short(name)} crashed in the middle of a {via} turn ({crash(pod, replace=True)})"
        )

    while True:
        for pod in workers():
            if pod["name"] not in followed:
                followed.add(pod["name"])
                threading.Thread(
                    target=follow, args=(pod["name"],), daemon=True
                ).start()
        try:
            name, via = starts.get(timeout=1)
        except queue.Empty:
            continue
        threading.Thread(target=strike, args=(name, via), daemon=True).start()


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("pod", nargs="?", help="a pod name or its suffix, crashed once")
    parser.add_argument(
        "--every", type=float, help="seconds between two crashes, 10 unless --violent"
    )
    parser.add_argument(
        "--violent", action="store_true", help="crash each worker as it starts a turn"
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help="seconds into the turn, in violent mode",
    )
    options = parser.parse_args()
    try:
        if options.pod:
            return once(options.pod)
        if options.violent:
            if options.every:
                threading.Thread(
                    target=in_turn, args=(options.every,), daemon=True
                ).start()
            violent(options.delay)
        in_turn(options.every or 10)
    except KeyboardInterrupt:
        return 0
    except subprocess.CalledProcessError as error:
        say(f"{' '.join(error.cmd[:4])}… failed: {error.stderr.strip()}")
        return 1
    finally:
        for stream in streams:
            stream.terminate()
    return 0


if __name__ == "__main__":
    sys.exit(main())
