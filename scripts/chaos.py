# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Crash pods on purpose during the demo. The process gets SIGKILL with no
graceful shutdown, the way a panic or the OOM killer ends it; Kubernetes
restarts the container and roomkit places the room's next turn on a live worker.

    uv run scripts/chaos.py              crash a random worker every 20 s
    uv run scripts/chaos.py --every 10   crash a random worker every 10 s
    uv run scripts/chaos.py k586d        crash this pod once, worker or gateway

On k3d the kill happens on the node itself. On another cluster the pod is
force-deleted instead, and its Deployment starts a new one.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import time
from datetime import datetime

NAMESPACE = os.environ.get("NAMESPACE", "roomkit-demo")
TTY = sys.stdout.isatty()


def say(text: str) -> None:
    label = "\033[31mchaos\033[0m" if TTY else "chaos"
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
    return listed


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


def crash(pod: dict) -> str:
    """Kill the pod's process; return how."""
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
        return "SIGKILL"
    run(
        "kubectl",
        "-n",
        NAMESPACE,
        "delete",
        "pod",
        pod["name"],
        "--grace-period=0",
        "--force",
        "--wait=false",
    )
    return "force-deleted"


def back(pod: dict, how: str, started: float, limit: float = 90) -> None:
    """Wait until the pod is serving again, or a replacement is."""
    before = {p["name"] for p in pods() if p["app"] == pod["app"]}
    while time.monotonic() - started < limit:
        time.sleep(0.5)
        for other in pods():
            same = other["name"] == pod["name"] and other["restarts"] > pod["restarts"]
            new = other["app"] == pod["app"] and other["name"] not in before
            if other["ready"] and (same or (how == "force-deleted" and new)):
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


def strike(pod: dict, workers: int) -> None:
    started = time.monotonic()
    how = crash(pod)
    alone = pod["app"] == "worker" and workers == 1
    effect = {
        "worker": "a turn it was running is replayed on a live worker after roomkit's 10 s heartbeat timeout"
        if not alone
        else "alone in the pool: turns wait for it",
        "gateway": "its rooms and calls end; the browser must reload",
    }[pod["app"]]
    say(f"{short(pod['name'])} crashed ({how}) · {effect}")
    back(pod, how, started)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("pod", nargs="?", help="a pod name or its suffix, crashed once")
    parser.add_argument(
        "--every", type=float, default=20, help="seconds between two crashes"
    )
    options = parser.parse_args()
    try:
        if options.pod:
            listed = pods()
            matches = [
                p
                for p in listed
                if p["name"] == options.pod or p["name"].endswith("-" + options.pod)
            ]
            if len(matches) != 1:
                names = ", ".join(short(p["name"]) for p in listed)
                say(f"no single pod matches {options.pod!r}; pods: {names}")
                return 1
            strike(matches[0], sum(p["app"] == "worker" for p in listed))
            return 0
        say(f"a random worker crashes every {options.every:.0f} s. Ctrl-C to stop.")
        while True:
            listed = pods()
            workers = [p for p in listed if p["app"] == "worker" and p["ready"]]
            if workers:
                strike(
                    random.choice(workers), sum(p["app"] == "worker" for p in listed)
                )
            time.sleep(options.every)
    except KeyboardInterrupt:
        return 0
    except subprocess.CalledProcessError as error:
        say(f"{' '.join(error.cmd[:4])}… failed: {error.stderr.strip()}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
