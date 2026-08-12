from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import hashlib
import json
import os
import re
import selectors
import shlex
import signal
import subprocess
import sys
import time
from pathlib import Path, PurePosixPath
from typing import Any, Mapping, Sequence


SCHEMA_VERSION = 1
DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / "configs" / "cluster.local.json"
ACTIVATION_MODES = {"planning", "readonly-probe", "active-existing-allocation"}
SSH_TARGET = re.compile(r"^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+$")
SSH_OPTION_LIMITS: dict[str, tuple[str, int | None]] = {
    "BatchMode": ("literal", None),
    "ClearAllForwardings": ("literal", None),
    "ConnectTimeout": ("integer", 60),
    "ConnectionAttempts": ("integer", 3),
    "ControlMaster": ("literal", None),
    "ForwardAgent": ("literal", None),
    "ForwardX11": ("literal", None),
    "IdentitiesOnly": ("literal", None),
    "IdentityFile": ("path", None),
    "PermitLocalCommand": ("literal", None),
    "Port": ("integer", 65535),
    "RequestTTY": ("literal", None),
    "ServerAliveInterval": ("integer", 60),
    "ServerAliveCountMax": ("integer", 3),
    "StrictHostKeyChecking": ("literal", None),
    "UserKnownHostsFile": ("path", None),
}
SSH_REQUIRED_VALUES = {
    "BatchMode": "yes",
    "ClearAllForwardings": "yes",
    "ControlMaster": "no",
    "ForwardAgent": "no",
    "ForwardX11": "no",
    "PermitLocalCommand": "no",
    "RequestTTY": "no",
    "StrictHostKeyChecking": "yes",
}
SSH_OPTION_EXACT_VALUES = {
    "IdentitiesOnly": "yes",
}
MAX_COLLECT_BYTES = 2 * 1024**3
COLLECT_PREFIXES = {
    "cxl": ("runs", "state", "artifacts"),
    "ocean": ("artifacts", "output", "outputs", "results", "logs"),
}
COLLECT_SUFFIXES = {
    ".csv",
    ".json",
    ".jsonl",
    ".log",
    ".nsys-rep",
    ".out",
    ".parquet",
    ".txt",
    ".yaml",
    ".yml",
}
COMPUTE_PROBE_SCRIPT = """\
set -euo pipefail
test -n "${SLURM_JOB_ID:-}"
test "${SLURM_JOB_PARTITION:-}" = "${HARNESS_EXPECTED_PARTITION}"
test "$(hostname -s)" = "${HARNESS_EXPECTED_NODE}"
date --iso-8601=seconds
hostname
id
uname -a
getconf _NPROCESSORS_ONLN
if command -v lscpu >/dev/null 2>&1; then
  lscpu -e=CPU,NODE,SOCKET,CORE,ONLINE
fi
env | LC_ALL=C sort | sed -n '/^SLURM_/p'
"""


class HarnessError(RuntimeError):
    """A fail-closed cluster harness error."""


@dataclasses.dataclass(frozen=True)
class Allocation:
    job_id: str
    state: str
    nodes: str
    name: str
    elapsed: str
    remaining: str


@dataclasses.dataclass(frozen=True)
class NodeInfo:
    name: str
    architecture: str
    state: str
    cpus: int
    real_memory_mib: int
    free_memory_mib: int
    partitions: tuple[str, ...]
    gres: str


@dataclasses.dataclass(frozen=True)
class ActionSpec:
    name: str
    description: str
    repository_keys: tuple[str, ...]
    working_repository: str | None
    argv: tuple[str, ...]
    max_seconds: int


ACTION_SPECS: dict[str, ActionSpec] = {
    "compute-probe": ActionSpec(
        name="compute-probe",
        description="Short architecture-neutral allocation identity and Slurm probe",
        repository_keys=(),
        working_repository=None,
        argv=("bash", "--noprofile", "--norc", "-c", COMPUTE_PROBE_SCRIPT),
        max_seconds=120,
    ),
    "cxl-tests": ActionSpec(
        name="cxl-tests",
        description="Run the dependency-free cxl-llm unit tests",
        repository_keys=("cxl",),
        working_repository="cxl",
        argv=(".venv/bin/python", "-m", "unittest", "discover", "-s", "tests", "-v"),
        max_seconds=1200,
    ),
    "ocean-tests": ActionSpec(
        name="ocean-tests",
        description="Build and test the standalone tensor-transfer replay",
        repository_keys=("ocean",),
        working_repository="ocean",
        argv=("python3", "-m", "unittest", "discover", "-s", "tests", "-v"),
        max_seconds=1200,
    ),
    "ocean-synthetic": ActionSpec(
        name="ocean-synthetic",
        description="Run the local synthetic H100-trace to OCEAN replay workflow",
        repository_keys=("cxl", "ocean"),
        working_repository="cxl",
        argv=("bash", "scripts/run_ocean_synthetic.sh"),
        max_seconds=1200,
    ),
    "pin-probe": ActionSpec(
        name="pin-probe",
        description="Verify pinned-tensor placement on both NUMA nodes",
        repository_keys=("cxl",),
        working_repository="cxl",
        argv=("bash", "scripts/probe_pinned_tensor_residency.sh"),
        max_seconds=1200,
    ),
    "smoke": ActionSpec(
        name="smoke",
        description="Run the existing Qwen2.5-1.5B smoke workflow inside the allocation",
        repository_keys=("cxl",),
        working_repository="cxl",
        argv=("bash", "scripts/slurm/10_smoke.sbatch"),
        max_seconds=3600,
    ),
    "microbench": ActionSpec(
        name="microbench",
        description="Run the local/remote NUMA and CUDA DMA microbenchmarks",
        repository_keys=("cxl",),
        working_repository="cxl",
        argv=("bash", "scripts/slurm/20_microbench.sbatch"),
        max_seconds=7200,
    ),
    "pilot": ActionSpec(
        name="pilot",
        description="Run the existing G0/C0/X0 pilot workflow",
        repository_keys=("cxl",),
        working_repository="cxl",
        argv=("bash", "scripts/slurm/15_pilot.sbatch"),
        max_seconds=10800,
    ),
}


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def parse_squeue(output: str) -> list[Allocation]:
    allocations: list[Allocation] = []
    for line_number, raw_line in enumerate(output.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        fields = line.split("|")
        if len(fields) != 6:
            raise HarnessError(
                f"unexpected squeue output on line {line_number}: {raw_line!r}"
            )
        allocations.append(Allocation(*fields))
    return allocations


_SCONTROL_FIELD = re.compile(r"(?:^|\s)([A-Za-z][A-Za-z0-9_/]*)=(\S+)")


def parse_scontrol(output: str) -> dict[str, str]:
    fields = {match.group(1): match.group(2) for match in _SCONTROL_FIELD.finditer(output)}
    if "JobId" not in fields:
        raise HarnessError("scontrol output did not contain JobId")
    return fields


def parse_scontrol_nodes(output: str) -> list[NodeInfo]:
    nodes: list[NodeInfo] = []
    for line_number, raw_line in enumerate(output.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        fields = {
            match.group(1): match.group(2)
            for match in _SCONTROL_FIELD.finditer(line)
        }
        name = fields.get("NodeName")
        architecture = fields.get("Arch")
        state = fields.get("State", "UNKNOWN").split("+", 1)[0]
        if not name or not architecture:
            raise HarnessError(
                f"unexpected scontrol node output on line {line_number}: {raw_line!r}"
            )

        def integer_field(key: str) -> int:
            value = fields.get(key, "0")
            try:
                return int(value)
            except ValueError as exc:
                raise HarnessError(
                    f"invalid {key} for node {name}: {value!r}"
                ) from exc

        partition_text = fields.get("Partitions", "")
        partitions = tuple(
            sorted(
                partition.rstrip("*")
                for partition in partition_text.split(",")
                if partition and partition != "(null)"
            )
        )
        nodes.append(
            NodeInfo(
                name=name,
                architecture=architecture,
                state=state,
                cpus=integer_field("CPUTot"),
                real_memory_mib=integer_field("RealMemory"),
                free_memory_mib=integer_field("FreeMem"),
                partitions=partitions,
                gres=fields.get("Gres", "(null)"),
            )
        )
    if not nodes:
        raise HarnessError("scontrol returned no node records")
    return nodes


def rank_x86_nodes(nodes: Sequence[NodeInfo]) -> list[NodeInfo]:
    state_rank = {"IDLE": 0, "MIXED": 1, "ALLOCATED": 2}
    candidates = [
        node
        for node in nodes
        if node.architecture.lower() in {"x86_64", "amd64"}
        and not node.name.lower().startswith("login")
        and node.state in state_rank
    ]

    def rank(node: NodeInfo) -> tuple[int, int, int, int, str]:
        has_accelerator = node.gres not in {"", "(null)", "N/A"}
        genoa_preference = 0 if "genoa" in node.partitions else 1
        return (
            state_rank[node.state],
            int(has_accelerator),
            genoa_preference,
            -node.cpus,
            node.name,
        )

    return sorted(candidates, key=rank)


def select_allocation(
    allocations: Sequence[Allocation],
    *,
    required_node: str,
    requested_job_id: str | None = None,
) -> Allocation:
    running = [allocation for allocation in allocations if allocation.state == "RUNNING"]
    matching = [allocation for allocation in running if allocation.nodes == required_node]
    if requested_job_id is not None:
        requested = [allocation for allocation in matching if allocation.job_id == requested_job_id]
        if len(requested) != 1:
            raise HarnessError(
                f"job {requested_job_id} is not a unique RUNNING allocation on {required_node}"
            )
        return requested[0]
    if not matching:
        raise HarnessError(
            f"no RUNNING allocation was found on required node {required_node}; "
            "start salloc first"
        )
    if len(matching) != 1:
        job_ids = ", ".join(allocation.job_id for allocation in matching)
        raise HarnessError(
            f"multiple RUNNING allocations were found on {required_node}: {job_ids}; "
            "pass --job-id explicitly"
        )
    return matching[0]


def parse_slurm_duration(value: str) -> int:
    """Parse Slurm's D-HH:MM:SS or HH:MM:SS remaining-time format."""

    if value in {"UNLIMITED", "NOT_SET"}:
        raise HarnessError(f"refusing an allocation with non-finite remaining time: {value}")
    day_part = 0
    clock = value
    if "-" in value:
        day_text, clock = value.split("-", 1)
        if not day_text.isdigit():
            raise HarnessError(f"invalid Slurm duration: {value!r}")
        day_part = int(day_text)
    parts = clock.split(":")
    if len(parts) not in {2, 3} or not all(part.isdigit() for part in parts):
        raise HarnessError(f"invalid Slurm duration: {value!r}")
    if len(parts) == 2:
        hours = 0
        minutes, seconds = map(int, parts)
    else:
        hours, minutes, seconds = map(int, parts)
    if minutes >= 60 or seconds >= 60:
        raise HarnessError(f"invalid Slurm duration: {value!r}")
    return day_part * 86400 + hours * 3600 + minutes * 60 + seconds


def validate_job_details(
    fields: Mapping[str, str],
    *,
    expected_job_id: str,
    expected_user: str,
    expected_partition: str,
    expected_node: str,
) -> None:
    checks = {
        "JobId": expected_job_id,
        "JobState": "RUNNING",
        "Partition": expected_partition,
        "NodeList": expected_node,
    }
    for key, expected in checks.items():
        actual = fields.get(key)
        if actual != expected:
            raise HarnessError(f"job validation failed: {key}={actual!r}, expected {expected!r}")
    user_id = fields.get("UserId", "")
    if user_id.split("(", 1)[0] != expected_user:
        raise HarnessError(
            f"job validation failed: UserId={user_id!r}, expected user {expected_user!r}"
        )


def validate_safe_remote_root(value: str) -> PurePosixPath:
    if not value or "\n" in value or "\r" in value:
        raise HarnessError("remote.safe_root must be a non-empty single line")
    path = PurePosixPath(value)
    if not path.is_absolute() or ".." in path.parts or path == PurePosixPath("/"):
        raise HarnessError(f"unsafe remote root: {value!r}")
    if len(path.parts) < 3:
        raise HarnessError("remote.safe_root is too broad")
    return path


def validate_remote_path(value: str, safe_remote_root: PurePosixPath) -> str:
    if not value or "\n" in value or "\r" in value:
        raise HarnessError("remote path must be a non-empty single line")
    path = PurePosixPath(value)
    if not path.is_absolute() or ".." in path.parts:
        raise HarnessError(f"unsafe remote path: {value!r}")
    if path != safe_remote_root and safe_remote_root not in path.parents:
        raise HarnessError(
            f"remote path must stay below {safe_remote_root}: {value!r}"
        )
    return str(path)


def validate_collect_path(repository_key: str, value: str) -> PurePosixPath:
    if repository_key not in COLLECT_PREFIXES:
        raise HarnessError(f"unsupported repository for collection: {repository_key!r}")
    if not value or not re.fullmatch(r"[A-Za-z0-9._/-]+", value):
        raise HarnessError("collection path contains unsupported characters")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or len(path.parts) == 0:
        raise HarnessError(f"unsafe collection path: {value!r}")
    root_log = len(path.parts) == 1 and path.suffix in {".log", ".out"}
    permitted_prefix = path.parts[0] in COLLECT_PREFIXES[repository_key]
    if not root_log and not permitted_prefix:
        allowed = ", ".join(COLLECT_PREFIXES[repository_key])
        raise HarnessError(
            f"collection path for {repository_key} must be a root .log/.out file "
            f"or remain below one of: {allowed}"
        )
    if path.suffix not in COLLECT_SUFFIXES:
        raise HarnessError(f"collection suffix is not allowlisted: {path.suffix!r}")
    return path


def _require_string(mapping: Mapping[str, Any], key: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value:
        raise HarnessError(f"configuration key {key!r} must be a non-empty string")
    return value


def load_config(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HarnessError(f"cannot read harness configuration {path}: {exc}") from exc
    if data.get("schema_version") != SCHEMA_VERSION:
        raise HarnessError(f"unsupported harness schema: {data.get('schema_version')!r}")
    activation = data.get("activation")
    remote_config = data.get("remote")
    ssh_config = data.get("ssh")
    slurm_config = data.get("slurm")
    repositories = data.get("repositories")
    if not isinstance(activation, dict):
        raise HarnessError("configuration requires an activation object")
    mode = _require_string(activation, "mode")
    if mode not in ACTIVATION_MODES:
        raise HarnessError(f"unsupported activation mode: {mode!r}")
    if not isinstance(remote_config, dict):
        raise HarnessError("configuration requires a remote object")
    safe_remote_root = validate_safe_remote_root(
        _require_string(remote_config, "safe_root")
    )
    if not isinstance(ssh_config, dict) or not isinstance(slurm_config, dict):
        raise HarnessError("configuration requires ssh and slurm objects")
    if not isinstance(repositories, dict) or set(repositories) != {"cxl", "ocean"}:
        raise HarnessError("configuration requires exactly the cxl and ocean repositories")
    ssh_target = _require_string(ssh_config, "target")
    if not SSH_TARGET.fullmatch(ssh_target):
        raise HarnessError("ssh.target must be a fixed user@hostname target")
    if ssh_target.split("@", 1)[0] != slurm_config.get("user"):
        raise HarnessError("ssh.target user must match slurm.user")
    options = ssh_config.get("options", [])
    if not isinstance(options, list) or not all(
        isinstance(option, str) and option and "\n" not in option for option in options
    ):
        raise HarnessError("ssh.options must contain single-line strings")
    parsed_options: dict[str, str] = {}
    for option in options:
        if "=" not in option:
            raise HarnessError(f"SSH option must use key=value syntax: {option!r}")
        key, value = option.split("=", 1)
        if key not in SSH_OPTION_LIMITS:
            raise HarnessError(f"SSH option is not allowlisted: {key!r}")
        if key in parsed_options:
            raise HarnessError(f"duplicate SSH option: {key!r}")
        kind, maximum = SSH_OPTION_LIMITS[key]
        if kind == "integer":
            if not value.isdigit() or not 1 <= int(value) <= int(maximum or 0):
                raise HarnessError(f"unsafe SSH option value: {option!r}")
        elif kind == "path":
            option_path = PurePosixPath(value)
            if (
                not option_path.is_absolute()
                or ".." in option_path.parts
                or not re.fullmatch(r"/[A-Za-z0-9._@+/-]+", value)
            ):
                raise HarnessError(f"unsafe SSH option path: {option!r}")
        parsed_options[key] = value
    for key, expected in SSH_REQUIRED_VALUES.items():
        if parsed_options.get(key) != expected:
            raise HarnessError(f"SSH {key}={expected} is required")
    for key, expected in SSH_OPTION_EXACT_VALUES.items():
        if key in parsed_options and parsed_options[key] != expected:
            raise HarnessError(f"SSH {key}, when configured, must equal {expected}")
    for key in ("user", "partition", "required_node"):
        value = _require_string(slurm_config, key)
        if "\n" in value or "\r" in value:
            raise HarnessError(f"slurm.{key} must be a single line")
    cpus = slurm_config.get("cpus_per_task")
    if not isinstance(cpus, int) or not 1 <= cpus <= 16:
        raise HarnessError("slurm.cpus_per_task must be an integer from 1 through 16")
    root = path.resolve().parents[1]
    for key, repository in repositories.items():
        if not isinstance(repository, dict):
            raise HarnessError(f"repository {key!r} must be an object")
        local_value = _require_string(repository, "local_path")
        local_path = (root / local_value).resolve() if not Path(local_value).is_absolute() else Path(local_value).resolve()
        repository["resolved_local_path"] = str(local_path)
        repository["remote_path"] = validate_remote_path(
            _require_string(repository, "remote_path"), safe_remote_root
        )
        for field in ("branch", "push_remote", "fetch_url"):
            value = _require_string(repository, field)
            if "\n" in value or "\r" in value:
                raise HarnessError(f"repository {key}.{field} must be a single line")
    return data


def ssh_command(config: Mapping[str, Any], remote_argv: Sequence[str]) -> list[str]:
    ssh_config = config["ssh"]
    command = ["ssh"]
    for option in ssh_config.get("options", []):
        command.extend(("-o", option))
    command.extend((ssh_config["target"], shlex.join(list(remote_argv))))
    return command


def scp_command(
    config: Mapping[str, Any],
    *,
    remote_path: str,
    local_path: Path,
) -> list[str]:
    ssh_config = config["ssh"]
    command = ["scp", "-p"]
    for option in ssh_config.get("options", []):
        command.extend(("-o", option))
    command.extend((f"{ssh_config['target']}:{remote_path}", str(local_path)))
    return command


def remote_bash_command(config: Mapping[str, Any], script: str) -> list[str]:
    return ssh_command(config, ("bash", "-lc", script))


def build_srun_command(
    config: Mapping[str, Any],
    *,
    job_id: str,
    action: ActionSpec,
) -> list[str]:
    slurm = config["slurm"]
    repositories = config["repositories"]
    cxl_path = repositories["cxl"]["remote_path"]
    ocean_path = repositories["ocean"]["remote_path"]
    body_lines = [
        "set -euo pipefail",
        f"export HARNESS_EXPECTED_PARTITION={shlex.quote(slurm['partition'])}",
        f"export HARNESS_EXPECTED_NODE={shlex.quote(slurm['required_node'])}",
        f"export CXL_LLM_REPO={shlex.quote(cxl_path)}",
        f"export OCEAN_REPO={shlex.quote(ocean_path)}",
        f"export CXL_LLM_PYTHON={shlex.quote(cxl_path + '/.venv/bin/python')}",
    ]
    if action.working_repository is not None:
        working_path = repositories[action.working_repository]["remote_path"]
        body_lines.append(f"cd {shlex.quote(working_path)}")
    body_lines.append(f"exec {shlex.join(action.argv)}")
    body = "\n".join(body_lines)
    remote = (
        "srun",
        f"--jobid={job_id}",
        "--overlap",
        "--nodes=1",
        "--ntasks=1",
        f"--cpus-per-task={slurm['cpus_per_task']}",
        f"--nodelist={slurm['required_node']}",
        "--unbuffered",
        "bash",
        "--noprofile",
        "--norc",
        "-c",
        body,
    )
    return ssh_command(config, remote)


def _safe_timestamp() -> str:
    return utc_now().strftime("%Y%m%dT%H%M%S.%fZ")


class ClusterHarness:
    def __init__(self, config_path: Path, *, dry_run: bool = False):
        self.config_path = config_path.resolve()
        self.config = load_config(self.config_path)
        self.dry_run = dry_run
        self.repo_root = self.config_path.parents[1]
        self.audit_root = self.repo_root / "artifacts" / "cluster-harness"

    @property
    def activation_mode(self) -> str:
        return self.config["activation"]["mode"]

    def _require_activation(self, *allowed_modes: str) -> None:
        if self.activation_mode not in allowed_modes:
            allowed = ", ".join(allowed_modes)
            raise HarnessError(
                f"operation is disabled in activation mode {self.activation_mode!r}; "
                f"allowed modes: {allowed}"
            )

    def _run(
        self,
        command: Sequence[str],
        *,
        timeout: int = 60,
        cwd: Path | None = None,
        check: bool = True,
        env: Mapping[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        completed = subprocess.run(
            list(command),
            cwd=cwd,
            env=None if env is None else dict(env),
            text=True,
            capture_output=True,
            timeout=timeout,
            check=False,
        )
        if check and completed.returncode != 0:
            detail = completed.stderr.strip() or completed.stdout.strip()
            raise HarnessError(
                f"command failed with exit code {completed.returncode}: "
                f"{shlex.join(list(command))}\n{detail}"
            )
        return completed

    def _ssh(self, remote_argv: Sequence[str], *, timeout: int = 60) -> str:
        completed = self._run(ssh_command(self.config, remote_argv), timeout=timeout)
        return completed.stdout

    def check_ssh(self) -> dict[str, Any]:
        self._require_activation("readonly-probe", "active-existing-allocation")
        hostname = self._ssh(("hostname",)).strip()
        remote_user = self._ssh(("id", "-un")).strip()
        expected_user = self.config["slurm"]["user"]
        if remote_user != expected_user:
            raise HarnessError(
                f"SSH identity mismatch: remote user={remote_user!r}, expected={expected_user!r}"
            )
        result = {
            "activation_mode": self.activation_mode,
            "ssh_target": self.config["ssh"]["target"],
            "hostname": hostname,
            "remote_user": remote_user,
        }
        self._audit("check-ssh", result)
        return result

    def discover_x86(self) -> dict[str, Any]:
        self._require_activation("readonly-probe", "active-existing-allocation")
        output = self._ssh(("scontrol", "show", "node", "-o"), timeout=60)
        ranked = rank_x86_nodes(parse_scontrol_nodes(output))
        available = [node for node in ranked if node.state in {"IDLE", "MIXED"}]
        result = {
            "activation_mode": self.activation_mode,
            "query": "scontrol show node -o",
            "read_only": True,
            "recommended": dataclasses.asdict(available[0]) if available else None,
            "available": [dataclasses.asdict(node) for node in available],
            "all_x86_candidates": [dataclasses.asdict(node) for node in ranked],
            "selection_note": (
                "Prefer IDLE, non-accelerator, Genoa nodes; this command does not allocate "
                "or enter any compute node."
            ),
        }
        self._audit("discover-x86", result)
        return result

    def discover(self, requested_job_id: str | None = None) -> tuple[Allocation, dict[str, str]]:
        self._require_activation("active-existing-allocation")
        slurm = self.config["slurm"]
        output = self._ssh(
            (
                "squeue",
                "-h",
                "-u",
                slurm["user"],
                "-p",
                slurm["partition"],
                "-t",
                "R",
                "-o",
                "%i|%T|%N|%j|%M|%L",
            )
        )
        allocation = select_allocation(
            parse_squeue(output),
            required_node=slurm["required_node"],
            requested_job_id=requested_job_id,
        )
        detail_output = self._ssh(("scontrol", "show", "job", "-o", allocation.job_id))
        details = parse_scontrol(detail_output)
        validate_job_details(
            details,
            expected_job_id=allocation.job_id,
            expected_user=slurm["user"],
            expected_partition=slurm["partition"],
            expected_node=slurm["required_node"],
        )
        try:
            allocated_cpus = int(details.get("NumCPUs", "0"))
        except ValueError as exc:
            raise HarnessError(f"invalid NumCPUs in scontrol output: {details.get('NumCPUs')!r}") from exc
        if allocated_cpus < slurm["cpus_per_task"]:
            raise HarnessError(
                f"job {allocation.job_id} has {allocated_cpus} CPUs, but the harness "
                f"requires {slurm['cpus_per_task']}"
            )
        return allocation, details

    def status(self, requested_job_id: str | None = None) -> dict[str, Any]:
        allocation, details = self.discover(requested_job_id)
        result = {
            "allocation": dataclasses.asdict(allocation),
            "verified_job": details,
            "ssh_target": self.config["ssh"]["target"],
            "required_node": self.config["slurm"]["required_node"],
        }
        self._audit("status", result)
        return result

    def _local_repository(self, key: str) -> tuple[Path, Mapping[str, Any]]:
        repository = self.config["repositories"][key]
        local_path = Path(repository["resolved_local_path"])
        if not (local_path / ".git").exists():
            raise HarnessError(f"local repository is missing .git: {local_path}")
        return local_path, repository

    def _local_head(self, key: str, *, require_clean: bool = True) -> str:
        local_path, repository = self._local_repository(key)
        branch = self._run(
            ("git", "branch", "--show-current"), cwd=local_path
        ).stdout.strip()
        if branch != repository["branch"]:
            raise HarnessError(
                f"local {key} branch is {branch!r}, expected {repository['branch']!r}"
            )
        if require_clean:
            status = self._run(
                ("git", "status", "--porcelain", "--untracked-files=normal"),
                cwd=local_path,
            ).stdout
            if status.strip():
                raise HarnessError(
                    f"local {key} repository is dirty; commit the intended changes first:\n{status.rstrip()}"
                )
        return self._run(("git", "rev-parse", "HEAD"), cwd=local_path).stdout.strip()

    def _remote_repo_state(self, key: str) -> dict[str, str]:
        repository = self.config["repositories"][key]
        path = repository["remote_path"]
        script = "\n".join(
            (
                "set -euo pipefail",
                f"git -C {shlex.quote(path)} rev-parse --is-inside-work-tree",
                f"git -C {shlex.quote(path)} branch --show-current",
                f"git -C {shlex.quote(path)} rev-parse HEAD",
                f"git -C {shlex.quote(path)} status --porcelain --untracked-files=normal",
            )
        )
        lines = self._ssh(("bash", "-lc", script)).splitlines()
        if len(lines) < 3 or lines[0] != "true":
            raise HarnessError(f"remote {key} path is not a Git worktree: {path}")
        return {
            "branch": lines[1],
            "head": lines[2],
            "status": "\n".join(lines[3:]),
        }

    def repository_status(self) -> dict[str, Any]:
        self._require_activation("active-existing-allocation")
        result: dict[str, Any] = {}
        for key in ("cxl", "ocean"):
            local_head = self._local_head(key, require_clean=False)
            remote = self._remote_repo_state(key)
            result[key] = {"local_head": local_head, "remote": remote}
        self._audit("repo-status", result)
        return result

    def sync_repository(self, key: str) -> dict[str, Any]:
        self._require_activation("active-existing-allocation")
        local_path, repository = self._local_repository(key)
        local_head = self._local_head(key, require_clean=True)
        push_command = (
            "git",
            "push",
            repository["push_remote"],
            f"{repository['branch']}:{repository['branch']}",
        )
        if self.dry_run:
            result = {
                "repository": key,
                "local_head": local_head,
                "push": shlex.join(push_command),
                "remote_update": "dry-run",
            }
            self._audit("sync-dry-run", result)
            return result
        remote_before = self._remote_repo_state(key)
        if remote_before["status"].strip():
            raise HarnessError(
                f"remote {key} repository is dirty; refusing to merge:\n{remote_before['status']}"
            )
        if remote_before["branch"] != repository["branch"]:
            raise HarnessError(
                f"remote {key} branch is {remote_before['branch']!r}, "
                f"expected {repository['branch']!r}"
            )
        push_env = os.environ.copy()
        push_env["GIT_TERMINAL_PROMPT"] = "0"
        self._run(push_command, cwd=local_path, timeout=300, env=push_env)
        path = repository["remote_path"]
        script = "\n".join(
            (
                "set -euo pipefail",
                "export GIT_TERMINAL_PROMPT=0",
                f"git -C {shlex.quote(path)} fetch --no-tags "
                f"{shlex.quote(repository['fetch_url'])} {shlex.quote(repository['branch'])}",
                f"git -C {shlex.quote(path)} merge --ff-only FETCH_HEAD",
                f"git -C {shlex.quote(path)} rev-parse HEAD",
            )
        )
        remote_head = self._ssh(("bash", "-lc", script), timeout=300).strip().splitlines()[-1]
        if remote_head != local_head:
            raise HarnessError(
                f"remote {key} HEAD {remote_head} does not match local HEAD {local_head}"
            )
        result = {
            "repository": key,
            "local_head": local_head,
            "remote_head_before": remote_before["head"],
            "remote_head_after": remote_head,
        }
        self._audit("sync", result)
        return result

    def collect_artifact(self, key: str, relative_value: str) -> dict[str, Any]:
        self._require_activation("active-existing-allocation")
        relative_path = validate_collect_path(key, relative_value)
        repository_root = self.config["repositories"][key]["remote_path"]
        candidate = str(PurePosixPath(repository_root) / relative_path)
        check_script = "\n".join(
            (
                "set -euo pipefail",
                f"root={shlex.quote(repository_root)}",
                f"candidate={shlex.quote(candidate)}",
                'test -f "$candidate"',
                'test ! -L "$candidate"',
                'resolved_root="$(realpath -e -- "$root")"',
                'resolved="$(realpath -e -- "$candidate")"',
                'case "$resolved" in "$resolved_root"/*) ;; *) exit 41 ;; esac',
                'size="$(stat -c %s -- "$resolved")"',
                'printf "%s|%s\\n" "$resolved" "$size"',
            )
        )
        check_output = self._ssh(("bash", "--noprofile", "--norc", "-c", check_script))
        fields = check_output.strip().split("|", 1)
        if len(fields) != 2 or not fields[1].isdigit():
            raise HarnessError(f"unexpected remote artifact metadata: {check_output!r}")
        resolved_remote_path, size_text = fields
        size_bytes = int(size_text)
        if size_bytes > MAX_COLLECT_BYTES:
            raise HarnessError(
                f"artifact is {size_bytes} bytes; collection limit is {MAX_COLLECT_BYTES}"
            )
        collection_root = (
            self.audit_root / "collected" / _safe_timestamp() / key
        )
        local_path = collection_root.joinpath(*relative_path.parts)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if local_path.exists():
            raise HarnessError(f"refusing to overwrite local artifact: {local_path}")
        command = scp_command(
            self.config,
            remote_path=candidate,
            local_path=local_path,
        )
        if self.dry_run:
            result = {
                "repository": key,
                "relative_path": str(relative_path),
                "remote_path": candidate,
                "resolved_remote_path": resolved_remote_path,
                "size_bytes": size_bytes,
                "local_path": str(local_path),
                "command": command,
                "status": "DRY_RUN",
            }
            self._audit("collect-dry-run", result)
            return result
        self._run(command, timeout=900)
        actual_size = local_path.stat().st_size
        if actual_size != size_bytes:
            raise HarnessError(
                f"collected artifact size mismatch: local={actual_size}, remote={size_bytes}"
            )
        digest = hashlib.sha256()
        with local_path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        result = {
            "repository": key,
            "relative_path": str(relative_path),
            "remote_path": candidate,
            "resolved_remote_path": resolved_remote_path,
            "size_bytes": size_bytes,
            "local_path": str(local_path),
            "sha256": digest.hexdigest(),
            "status": "COMPLETE",
        }
        self._audit("collect", result)
        return result

    def _verify_action_revisions(self, action: ActionSpec) -> dict[str, str]:
        revisions: dict[str, str] = {}
        for key in action.repository_keys:
            local_head = self._local_head(key, require_clean=True)
            remote = self._remote_repo_state(key)
            if remote["status"].strip():
                raise HarnessError(f"remote {key} repository is dirty; sync or clean it manually")
            expected_branch = self.config["repositories"][key]["branch"]
            if remote["branch"] != expected_branch:
                raise HarnessError(
                    f"remote {key} branch is {remote['branch']!r}, expected {expected_branch!r}"
                )
            if remote["head"] != local_head:
                raise HarnessError(
                    f"{key} revision mismatch: local={local_head}, remote={remote['head']}; "
                    f"run sync --repo {key} first"
                )
            revisions[key] = local_head
        return revisions

    def run_action(
        self,
        action_name: str,
        *,
        requested_job_id: str | None = None,
    ) -> dict[str, Any]:
        try:
            action = ACTION_SPECS[action_name]
        except KeyError as exc:
            raise HarnessError(f"unknown action: {action_name}") from exc
        allocation, details = self.discover(requested_job_id)
        minimum_remaining = action.max_seconds + 300
        actual_remaining = parse_slurm_duration(allocation.remaining)
        if actual_remaining < minimum_remaining:
            raise HarnessError(
                f"action {action.name} needs at least {minimum_remaining} seconds remaining, "
                f"but job {allocation.job_id} has {actual_remaining} seconds"
            )
        revisions = self._verify_action_revisions(action)
        command = build_srun_command(
            self.config,
            job_id=allocation.job_id,
            action=action,
        )
        record: dict[str, Any] = {
            "action": action.name,
            "description": action.description,
            "allocation": dataclasses.asdict(allocation),
            "verified_job": details,
            "revisions": revisions,
            "command": command,
            "max_seconds": action.max_seconds,
            "dry_run": self.dry_run,
        }
        if self.dry_run:
            record["status"] = "DRY_RUN"
            self._audit("run-dry-run", record)
            return record
        started = utc_now()
        log_path = self.audit_root / f"{_safe_timestamp()}-{action.name}-j{allocation.job_id}.log"
        try:
            return_code = self._run_streaming(command, log_path, action.max_seconds)
        except BaseException as exc:
            record.update(
                {
                    "started_at": started.isoformat(),
                    "finished_at": utc_now().isoformat(),
                    "log_path": str(log_path),
                    "status": "INTERRUPTED" if isinstance(exc, KeyboardInterrupt) else "FAILED",
                    "error": str(exc),
                }
            )
            self._audit("run", record)
            raise
        record.update(
            {
                "started_at": started.isoformat(),
                "finished_at": utc_now().isoformat(),
                "return_code": return_code,
                "log_path": str(log_path),
                "status": "COMPLETE" if return_code == 0 else "FAILED",
            }
        )
        self._audit("run", record)
        if return_code != 0:
            raise HarnessError(
                f"remote action {action.name} failed with exit code {return_code}; log: {log_path}"
            )
        return record

    def _run_streaming(self, command: Sequence[str], log_path: Path, timeout: int) -> int:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        process = subprocess.Popen(
            list(command),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            bufsize=1,
        )
        assert process.stdout is not None
        selector = selectors.DefaultSelector()
        selector.register(process.stdout, selectors.EVENT_READ)
        deadline = time.monotonic() + timeout
        try:
            with log_path.open("w", encoding="utf-8") as log_handle:
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        process.send_signal(signal.SIGINT)
                        try:
                            process.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            process.terminate()
                            try:
                                process.wait(timeout=5)
                            except subprocess.TimeoutExpired:
                                process.kill()
                                process.wait(timeout=5)
                        raise HarnessError(
                            f"remote action exceeded {timeout} seconds; log: {log_path}"
                        )
                    events = selector.select(timeout=min(1.0, remaining))
                    for key, _ in events:
                        line = key.fileobj.readline()
                        if line:
                            sys.stdout.write(line)
                            sys.stdout.flush()
                            log_handle.write(line)
                            log_handle.flush()
                    return_code = process.poll()
                    if return_code is not None:
                        tail = process.stdout.read()
                        if tail:
                            sys.stdout.write(tail)
                            log_handle.write(tail)
                        return return_code
        except KeyboardInterrupt:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            raise
        finally:
            selector.close()

    def _audit(self, operation: str, payload: Mapping[str, Any]) -> Path:
        self.audit_root.mkdir(parents=True, exist_ok=True)
        path = self.audit_root / f"{_safe_timestamp()}-{operation}.json"
        record = {
            "schema_version": SCHEMA_VERSION,
            "timestamp": utc_now().isoformat(),
            "operation": operation,
            **dict(payload),
        }
        path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return path


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Fail-closed local control plane for an existing Slurm allocation"
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--dry-run", action="store_true")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("check-ssh", help="Check non-interactive login-node SSH")
    subparsers.add_parser(
        "discover-x86",
        help="Read-only discovery and ranking of x86_64 compute nodes",
    )
    status = subparsers.add_parser("status", help="Discover and verify the active allocation")
    status.add_argument("--job-id")
    subparsers.add_parser("repo-status", help="Compare local and remote repository revisions")
    sync = subparsers.add_parser("sync", help="Push locally and fast-forward remote clones")
    sync.add_argument("--repo", choices=("cxl", "ocean", "all"), required=True)
    collect = subparsers.add_parser(
        "collect",
        help="Copy one allowlisted log or result file from a remote repository",
    )
    collect.add_argument("--repo", choices=("cxl", "ocean"), required=True)
    collect.add_argument("--path", required=True)
    run = subparsers.add_parser("run", help="Run one audited action inside the allocation")
    run.add_argument("action", choices=tuple(sorted(ACTION_SPECS)))
    run.add_argument("--job-id")
    subparsers.add_parser("list-actions", help="List the fixed remote action allowlist")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    harness: ClusterHarness | None = None
    try:
        harness = ClusterHarness(arguments.config, dry_run=arguments.dry_run)
        if arguments.command == "check-ssh":
            result: Any = harness.check_ssh()
        elif arguments.command == "discover-x86":
            result = harness.discover_x86()
        elif arguments.command == "status":
            result = harness.status(arguments.job_id)
        elif arguments.command == "repo-status":
            result = harness.repository_status()
        elif arguments.command == "sync":
            keys = ("cxl", "ocean") if arguments.repo == "all" else (arguments.repo,)
            result = [harness.sync_repository(key) for key in keys]
        elif arguments.command == "collect":
            result = harness.collect_artifact(arguments.repo, arguments.path)
        elif arguments.command == "run":
            result = harness.run_action(arguments.action, requested_job_id=arguments.job_id)
        elif arguments.command == "list-actions":
            result = {
                "activation_mode": harness.activation_mode,
                "compute_actions_enabled": (
                    harness.activation_mode == "active-existing-allocation"
                ),
                "actions": [
                    dataclasses.asdict(ACTION_SPECS[name])
                    for name in sorted(ACTION_SPECS)
                ],
            }
        else:  # pragma: no cover - argparse enforces the command set
            parser.error(f"unsupported command: {arguments.command}")
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except (HarnessError, subprocess.TimeoutExpired) as exc:
        if harness is not None:
            harness._audit(
                "failure",
                {
                    "requested_command": arguments.command,
                    "activation_mode": harness.activation_mode,
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                },
            )
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
