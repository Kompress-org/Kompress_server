"""Disposable PostgreSQL/server lifecycle and resource guard."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import time

from progress import status_text, write_status


GIB = 1024 ** 3


def available_memory():
    fields = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    return int(fields["MemAvailable"].split()[0]) * 1024


def cpu_allocation():
    groups = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        key = (topology.joinpath("physical_package_id").read_text().strip(),
               topology.joinpath("core_id").read_text().strip())
        groups.setdefault(key, []).append(cpu)
    if len(groups) < 2:
        raise RuntimeError("At least two physical CPU cores are required to reserve one")
    reserved = next(iter(groups.values()))
    return sorted(cpu for cpus in groups.values() for cpu in cpus if cpu not in reserved), reserved


def digest(path):
    value = hashlib.sha256()
    with open(path, "rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def json_write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def directory_bytes(path):
    total = 0
    for entry in path.rglob("*"):
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except FileNotFoundError:
            pass
    return total


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def cgroup_path():
    for line in Path("/proc/self/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            return Path("/sys/fs/cgroup") / line[3:].lstrip("/")
    raise RuntimeError("Unified cgroup v2 is required")


class Runtime:
    def __init__(self, args, work, output):
        self.args, self.work, self.output = args, work, output
        self.children = []
        self.handles = []
        self.next_sample = 0
        self.next_disk_sample = 0
        self.next_display = 0
        self.previous_cpu = None
        self.started = time.monotonic()
        self.target = f"127.0.0.1:{free_port()}"
        self.pgport = free_port()
        while str(self.pgport) == self.target.rsplit(":", 1)[1]:
            self.pgport = free_port()
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("RUST_DB_", "PG")) and key not in ("DATABASE_URL", "JWT_SECRET")}
        self.env.update({"PGHOST": str(work), "PGPORT": str(self.pgport), "PGUSER": "bench",
                         "PGDATABASE": "bench", "PGPASSWORD": os.urandom(24).hex()})
        self.secrets = {self.env["PGPASSWORD"]}
        self.cg = cgroup_path()
        self.memory_events = self.cg.joinpath("memory.events").read_text()
        self.disk_bytes = 0
        self.output.mkdir(parents=True)

    def save(self, name, value):
        json_write(self.output / name, value)

    def stage(self, message, duration=None):
        write_status(self.args.output, state="running", phase=message, phase_started_at=time.time(),
                     phase_duration_s=duration)
        print(f"  {message}", flush=True)

    def save_logs(self):
        for path in self.work.glob("*.log"):
            value = path.read_text(errors="replace")
            for secret in self.secrets:
                value = value.replace(secret, "<redacted>")
            (self.output / path.name).write_text(value)

    def guard(self):
        now = time.monotonic()
        if now < self.next_sample:
            return
        self.next_sample = now + 1
        available = available_memory()
        if available < 5 * GIB:
            raise RuntimeError("Stopped: host available memory fell below the 5 GiB reserve")
        if now >= self.next_disk_sample:
            self.next_disk_sample = now + 10
            self.disk_bytes = directory_bytes(self.work) + directory_bytes(self.args.output)
            if self.disk_bytes > self.args.disk_gib * GIB:
                raise RuntimeError("Stopped: disposable database/index/raw-output disk budget exceeded")
            if shutil.disk_usage(self.work).free < 2 * GIB:
                raise RuntimeError("Stopped: less than 2 GiB disk space remains")
        events = self.cg.joinpath("memory.events").read_text()
        if events != self.memory_events:
            raise RuntimeError("Stopped: benchmark cgroup recorded a memory pressure/limit event")
        record = {"elapsed_s": now - self.started, "host_available_bytes": available,
                  "cgroup_memory_bytes": int(self.cg.joinpath("memory.current").read_text()),
                  "cgroup_cpu": self.cg.joinpath("cpu.stat").read_text(), "work_bytes": self.disk_bytes}
        processes = []
        for pid in self.cg.joinpath("cgroup.procs").read_text().split():
            try:
                proc = Path("/proc") / pid
                stat = proc.joinpath("stat").read_text().rsplit(")", 1)[1].split()
                processes.append({"pid": int(pid), "command": proc.joinpath("comm").read_text().strip(),
                                  "cpu_ticks": int(stat[11]) + int(stat[12]),
                                  "rss_bytes": int(stat[21]) * os.sysconf("SC_PAGE_SIZE")})
            except (FileNotFoundError, ProcessLookupError):
                pass
        record["processes"] = processes
        record["clock_ticks_per_second"] = os.sysconf("SC_CLK_TCK")
        cpu = int(dict(line.split() for line in record["cgroup_cpu"].splitlines())["usage_usec"])
        cores = ((cpu - self.previous_cpu[1]) / 1e6 / (now - self.previous_cpu[0])
                 if self.previous_cpu else 0)
        self.previous_cpu = (now, cpu)
        status = write_status(self.args.output, resources={
            "memory_gib": record["cgroup_memory_bytes"] / GIB, "available_gib": available / GIB,
            "cpu_cores": cores, "disk_gib": self.disk_bytes / GIB})
        if now >= self.next_display:
            self.next_display = now + 5
        with (self.output / "resources.jsonl").open("a") as stream:
            stream.write(json.dumps(record) + "\n")

    def spawn(self, command, name, env=None):
        self.handles[:] = [stream for stream in self.handles if not stream.closed]
        self.children[:] = [process for process in self.children if process.poll() is None]
        stream = (self.work / f"{name}.log").open("w+")
        self.handles.append(stream)
        try:
            process = subprocess.Popen(command, cwd=self.work, env=env or self.env,
                                       stdout=stream, stderr=subprocess.STDOUT, start_new_session=True)
        except BaseException:
            stream.close()
            self.handles.remove(stream)
            raise
        self.children.append(process)
        return process, stream

    def command(self, command, name, timeout=120):
        process, stream = self.spawn(command, name)
        try:
            try:
                self.wait([process], timeout)
            except RuntimeError as error:
                self.save_logs()
                raise RuntimeError(f"{name}: {error}; diagnostics: {self.output / (name + '.log')}") from error
            stream.seek(0)
            value = stream.read()
            if process.returncode:
                for secret in self.secrets:
                    value = value.replace(secret, "<redacted>")
                self.save("command-failure.json", {"stage": name, "output": value[-8000:]})
                raise RuntimeError(f"{name} failed (exit {process.returncode}); see private run logs")
            return value.strip()
        finally:
            stream.close()

    def wait(self, processes, timeout):
        deadline = time.monotonic() + timeout
        while any(process.poll() is None for process in processes):
            self.guard()
            if time.monotonic() >= deadline:
                self.save_logs()
                raise RuntimeError(f"Subprocess timed out after {timeout}s; logs: {self.output}")
            time.sleep(0.2)
        self.guard()

    def until(self, predicate, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.guard()
            if predicate():
                return
            time.sleep(0.5)
        raise RuntimeError("Timed out waiting for benchmark readiness")

    def rpc(self, method, data, token=None):
        # grpcurl setup calls are outside measured ghz intervals.
        for key, value in data.items():
            if "password" in key.lower() and isinstance(value, str) and value:
                self.secrets.add(value)
        command = ["grpcurl", "-plaintext", "-max-time", "120"]
        if token:
            self.secrets.add(token)
            command.extend(["-H", "authorization: Bearer " + token])
        if method.endswith("/PostTableData"):
            import uuid
            from datetime import datetime, timezone
            command.extend(["-H", "idempotency-key: " + str(uuid.uuid4()),
                            "-H", "operation-created-at: " + datetime.now(timezone.utc).isoformat()])
        command.extend(["-d", json.dumps(data), self.target, method])
        value = self.command(command, "rpc")
        decoder = json.JSONDecoder()
        messages = []
        while value.strip():
            item, end = decoder.raw_decode(value.lstrip())
            messages.append(item)
            value = value.lstrip()[end:]
        for message in messages:
            if isinstance(message, dict) and message.get("accessToken"):
                self.secrets.add(message["accessToken"])
        return messages if method.endswith("/ExecuteAnalyticsQuery") else messages[0]

    def start(self):
        self.stage("Starting isolated PostgreSQL and server")
        password = self.work / "pg-password"
        password.write_text(self.env["PGPASSWORD"] + "\n")
        password.chmod(0o600)
        self.command(["initdb", "-D", str(self.work / "pgdata"), "-U", "bench",
                      "--auth-local=trust", "--auth-host=scram-sha-256", "--pwfile", str(password),
                      "--no-locale", "--encoding=UTF8"], "initdb")
        self.postgres, _ = self.spawn([
            "postgres", "-D", str(self.work / "pgdata"), "-k", str(self.work),
            "-h", "127.0.0.1", "-p", str(self.pgport),
            "-c", "shared_buffers=1GB", "-c", "work_mem=8MB", "-c", "max_connections=100",
        ], "postgres")
        self.until(lambda: (self.work / f".s.PGSQL.{self.pgport}").exists(), 30)
        self.command(["createdb", "bench"], "createdb")
        server_env = {**self.env, "RUST_DB_MODE": "external", "RUST_DB_USER": "bench",
                      "RUST_DB_PASSWORD": self.env["PGPASSWORD"], "RUST_DB_HOST": "127.0.0.1",
                      "RUST_DB_PORT": str(self.pgport), "RUST_DB_NAME": "bench",
                      "RUST_DB_MAX_CONNECTIONS": str(self.args.pool),
                      "JWT_SECRET": os.urandom(32).hex(), "GRPC_LISTEN_ADDRESS": self.target,
                      "LISTEN_ADDRESS": "127.0.0.1:0", "ANALYTICS_GRPC_ENDPOINT": "http://" + self.target,
                      "DISABLE_ECB_IMPORTER": "1", "RUST_LOG": "warn"}
        server_env["TANTIVY_INDEX_DIR"] = str(self.work / "tantivy_indexes")
        self.secrets.add(server_env["JWT_SECRET"])
        self.server, _ = self.spawn([str(self.args.binary), "server"], "server", server_env)

        def ready():
            if self.server.poll() is not None or self.postgres.poll() is not None:
                raise RuntimeError("Benchmark server/PostgreSQL exited during startup")
            try:
                self.rpc("kompress.auth.AuthService/GetServerIdentity", {})
                return True
            except RuntimeError:
                return False
        self.until(ready, 120)

    def close(self):
        self.stage("Stopping owned processes and cleaning temporary data")
        for process in reversed(self.children):
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
        for process in reversed(self.children):
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        for stream in self.handles:
            stream.close()
        self.save_logs()
