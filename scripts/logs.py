# /// script
# requires-python = ">=3.11"
# dependencies = []
# ///
"""Follow the gateway and worker logs live, one line per event, including
the pods that start or restart while it runs: what the demo does, as the
cluster sees it."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from datetime import datetime

NAMESPACE = os.environ.get("NAMESPACE", "roomkit-demo")
SELECTOR = "app in (gateway,worker)"
COLORS = {"gateway": "\033[36m", "worker": "\033[35m"}
TTY = sys.stdout.isatty()
lock = threading.Lock()
stopping = threading.Event()
followers: list[subprocess.Popen] = []


def say(pod: str, text: str) -> None:
    """Print one line: the time, the pod by its role and suffix, then the text."""
    role = pod.split("-", 1)[0]
    label = f"{role}-{pod.rsplit('-', 1)[-1]}"
    if TTY:
        label = f"{COLORS.get(role, '')}{label}\033[0m"
    with lock:
        print(f"{datetime.now():%H:%M:%S} {label} {text}", flush=True)


def follow(pod: str, tail: int) -> None:
    command = ["kubectl", "-n", NAMESPACE, "logs", "-f", f"--tail={tail}", f"pod/{pod}"]
    process = subprocess.Popen(
        command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True
    )
    followers.append(process)
    for line in process.stdout:
        say(pod, line.rstrip())
    if not stopping.is_set():
        say(pod, "── process ended")


def running() -> list[tuple[str, str]]:
    """Each pod whose container runs, with its restart count: a restarted
    container is a new log to follow."""
    template = (
        "{range .items[*]}{.metadata.name} {.status.containerStatuses[0].restartCount}"
        " {.status.containerStatuses[0].state.running.startedAt}{'\\n'}{end}"
    )
    result = subprocess.run(
        ["kubectl", "-n", NAMESPACE, "get", "pods", "-l", SELECTOR]
        + ["-o", f"jsonpath={template}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return []
    rows = (line.split() for line in result.stdout.splitlines())
    return [(row[0], row[1]) for row in rows if len(row) == 3]


def main() -> int:
    print("Gateway and worker logs, live. Ctrl-C to stop.", file=sys.stderr)
    seen: set[tuple[str, str]] = set()
    pods: set[str] = set()
    first = True
    try:
        while True:
            for pod, restarts in running():
                if (pod, restarts) in seen:
                    continue
                seen.add((pod, restarts))
                # Pods already running show what comes next; a new or
                # restarted container shows its start.
                if first:
                    say(pod, "── following")
                elif pod in pods:
                    say(pod, f"── container restarted ({restarts})")
                else:
                    say(pod, "── pod started")
                pods.add(pod)
                threading.Thread(
                    target=follow, args=(pod, 0 if first else -1), daemon=True
                ).start()
            first = False
            time.sleep(1)
    except KeyboardInterrupt:
        stopping.set()
        for process in followers:
            process.terminate()
        return 0


if __name__ == "__main__":
    sys.exit(main())
