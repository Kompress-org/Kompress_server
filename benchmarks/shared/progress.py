"""Atomic status snapshots for the foreground runner and a second terminal."""

import json
from pathlib import Path
import time
import shutil
import sys


def write_status(directory, **changes):
    path = Path(directory) / "status.json"
    status = json.loads(path.read_text()) if path.exists() else {}
    if "phase" in changes:
        status["phase_duration_s"] = None
    status.update(changes)
    status["updated_at"] = time.time()
    temporary = path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(status, indent=2) + "\n")
    temporary.replace(path)
    return status


def status_text(status):
    resources = status.get("resources", {})
    memory = resources.get("memory_gib")
    usage = (f" | RAM {memory:.1f} GiB | host available {resources['available_gib']:.1f} GiB"
             f" | CPU {resources['cpu_cores']:.1f} cores | disk {resources['disk_gib']:.2f} GiB"
             if memory is not None else "")
    phase_elapsed = max(0, time.time() - status.get("phase_started_at", time.time()))
    state = status.get("state", "unknown").upper()
    if state in ("RUNNING", "STARTING") and time.time() - status.get("updated_at", 0) > 15:
        state = "STALE — runner may have stopped"
    duration = status.get("phase_duration_s")
    progress = ""
    if state in ("RUNNING", "STARTING"):
        if duration:
            fraction = min(1, phase_elapsed / duration)
            filled = int(fraction * 20)
            bar = "#" * filled + "-" * (20 - filled)
            remaining = max(0, int(duration - phase_elapsed + 0.999))
            estimate = (f"phase remaining ~{remaining // 60}:{remaining % 60:02d}"
                        if remaining else "waiting for outstanding requests")
            progress = f" | [{bar}] {fraction * 100:.0f}% | {estimate}"
        else:
            progress = " | [....................] phase ETA unknown"
    return (f"{state} | trial {status.get('trial', 0)}/{status.get('trials', '?')}"
            f" | elapsed {(time.time() - status.get('started_at', time.time())) / 60:.1f} min"
            f" | {status.get('suite', '')} | {status.get('phase', '')} ({phase_elapsed:.0f}s){progress}{usage}"
            + (f"\n{status['error']}" if status.get("error") else "")
            + f"\nResults: {status.get('output', '')}")


def show_status(root, follow=False):
    latest = Path(root) / "latest.json"
    if not latest.exists():
        raise RuntimeError("No monitored run yet. Start a run first.")
    directory = Path(json.loads(latest.read_text())["output"])
    while True:
        status = json.loads((directory / "status.json").read_text())
        if follow:
            print("\033[2J\033[H", end="")
        print(status_text(status), flush=True)
        if not follow or status.get("state") in ("passed", "failed", "cancelled"):
            return
        time.sleep(2)


def compact_status(status, width=100):
    elapsed = max(0, time.time() - status.get("phase_started_at", time.time()))
    duration = status.get("phase_duration_s")
    stale = time.time() - status.get("updated_at", 0) > 15
    fraction = min(1, elapsed / duration) if duration and not stale else None
    bar = ("#" * int(fraction * 20)).ljust(20, "-") if fraction is not None else "." * 20
    remaining = max(0, int(duration - elapsed + 0.999)) if fraction is not None else None
    eta = (f"{remaining // 60}:{remaining % 60:02d} left" if remaining else "draining") if remaining is not None else "ETA unknown"
    label = "STALE" if stale else status.get("state", "running").upper()
    prefix = f"[{bar}] {status.get('trial', 0)}/{status.get('trials', '?')} {label} {eta} | "
    phase = status.get("phase", "Starting")
    return (prefix + phase)[:max(1, width - 1)]


def display_progress(status):
    if sys.stderr.isatty():
        width = shutil.get_terminal_size((100, 24)).columns
        sys.stderr.write("\r\033[2K" + compact_status(status, width))
        sys.stderr.flush()


def finish_progress():
    if sys.stderr.isatty():
        sys.stderr.write("\r\033[2K")
        sys.stderr.flush()
