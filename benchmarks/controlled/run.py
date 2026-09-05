#!/usr/bin/env python3
"""Run the controlled benchmark. Defaults to a plan; add --execute to run."""

from pathlib import Path
import runpy
import sys

shared = Path(__file__).resolve().parents[1] / "shared"
sys.path.insert(0, str(shared))
sys.argv = [str(shared / "run.py"), *['--suite', 'mixed', '--rates', '200', '--concurrency', '64', '--warmup', '20', '--duration', '240', '--repetitions', '1'], *sys.argv[1:]]
runpy.run_path(str(shared / "run.py"), run_name="__main__")
