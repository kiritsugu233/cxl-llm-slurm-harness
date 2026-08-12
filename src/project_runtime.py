#!/usr/bin/env python3
from __future__ import annotations

import argparse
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
ACTIVATION_MODES = {"planning", "readonly-probe", "active-existing-allocation"}
SSH_TARGET = re.compile(r"^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+$")
SAFE_NAME = re.compile(r"^[A-Za-z0-9._/-]+$")
ACTION_NAME = re.compile(r"^[a-z][a-z0-9-]{0,47}$")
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
SSH_EXACT_OPTIONAL_VALUES = {"IdentitiesOnly": "yes"}


class HarnessError(RuntimeError):
    """A generated harness safety gate failed."""


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def safe_timestamp() -> str:
    return utc_now().strftime("%Y%m%dT%H%M%S.%fZ")


def read_json(path: Path, label: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise HarnessError(f"cannot read {label} {path}: {exc}") from exc
    if not isinstance(value, dict) or value.get("schema_version") != SCHEMA_VERSION:
        raise HarnessError(f"unsupported or malformed {label}: {path}")
    return value


def required_string(mapping: Mapping[str, Any], key: str, label: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not value or "\n" in value or "\r" in value:
        raise HarnessError(f"{label}.{key} must be a non-empty single-line string")
    return value


def validate_absolute_path(value: str, label: str) -> PurePosixPath:
    path = PurePosixPath(value)
    if (
        not path.is_absolute()
        or ".." in path.parts
        or path == PurePosixPath("/")
        or not re.fullmatch(r"/[A-Za-z0-9._@+/-]+", value)
    ):
        raise HarnessError(f"unsafe {label}: {value!r}")
    return path


def validate_ssh_options(options: Any) -> list[str]:
    if not isinstance(options, list) or not all(isinstance(item, str) for item in options):
        raise HarnessError("ssh.options must be a list of strings")
    parsed: dict[str, str] = {}
    for option in options:
        if "=" not in option or "\n" in option or "\r" in option:
            raise HarnessError(f"SSH option must use single-line key=value syntax: {option!r}")
        key, value = option.split("=", 1)
        if key not in SSH_OPTION_LIMITS:
            raise HarnessError(f"SSH option is not allowlisted: {key!r}")
        if key in parsed:
            raise HarnessError(f"duplicate SSH option: {key!r}")
        kind, maximum = SSH_OPTION_LIMITS[key]
        if kind == "integer" and (
            not value.isdigit() or not 1 <= int(value) <= int(maximum or 0)
        ):
            raise HarnessError(f"unsafe SSH integer option: {option!r}")
        if kind == "path":
            validate_absolute_path(value, f"SSH {key}")
        parsed[key] = value
    for key, expected in SSH_REQUIRED_VALUES.items():
        if parsed.get(key) != expected:
            raise HarnessError(f"SSH {key}={expected} is required")
    for key, expected in SSH_EXACT_OPTIONAL_VALUES.items():
        if key in parsed and parsed[key] != expected:
            raise HarnessError(f"SSH {key}, when configured, must equal {expected}")
    return options


def validate_project_spec(spec: dict[str, Any], spec_path: Path) -> dict[str, Any]:
    project = spec.get("project")
    repository = spec.get("repository")
    commands = spec.get("commands")
    artifacts = spec.get("artifacts")
    if not all(isinstance(value, dict) for value in (project, repository, commands, artifacts)):
        raise HarnessError("project.json requires project, repository, commands, and artifacts")
    required_string(project, "name", "project")
    required_string(repository, "branch", "repository")
    local_value = required_string(repository, "local_path", "repository")
    local_path = (spec_path.parent / local_value).resolve()
    if not (local_path / ".git").exists():
        raise HarnessError(f"generated project root is not a Git worktree: {local_path}")
    repository["resolved_local_path"] = str(local_path)

    actions = commands.get("slurm_actions")
    if not isinstance(actions, dict) or not actions:
        raise HarnessError("project.json requires at least one Slurm action")
    for name, action in actions.items():
        if not isinstance(name, str) or not ACTION_NAME.fullmatch(name):
            raise HarnessError(f"unsafe action name: {name!r}")
        if not isinstance(action, dict):
            raise HarnessError(f"action {name!r} must be an object")
        argv = action.get("argv")
        if (
            not isinstance(argv, list)
            or not 1 <= len(argv) <= 64
            or not all(
                isinstance(item, str)
                and item
                and "\x00" not in item
                and "\n" not in item
                and "\r" not in item
                and len(item) <= 4096
                for item in argv
            )
        ):
            raise HarnessError(f"action {name!r} requires a safe argv list")
        timeout = action.get("timeout_seconds")
        if not isinstance(timeout, int) or not 30 <= timeout <= 86_400:
            raise HarnessError(f"action {name!r} has an invalid timeout")

    prefixes = artifacts.get("allowed_prefixes")
    suffixes = artifacts.get("allowed_suffixes")
    maximum = artifacts.get("maximum_file_bytes")
    if not isinstance(prefixes, list) or not prefixes:
        raise HarnessError("artifacts.allowed_prefixes must be a non-empty list")
    for value in prefixes:
        validate_relative_path(value, allow_file=False)
    if (
        not isinstance(suffixes, list)
        or not suffixes
        or not all(isinstance(value, str) and re.fullmatch(r"\.[A-Za-z0-9-]+", value) for value in suffixes)
    ):
        raise HarnessError("artifacts.allowed_suffixes is invalid")
    if not isinstance(maximum, int) or not 1 <= maximum <= 2 * 1024**3:
        raise HarnessError("artifacts.maximum_file_bytes is invalid")
    return spec


def validate_generated_manifest(spec_path: Path) -> None:
    harness_root = spec_path.parent
    manifest = read_json(harness_root / "generated-manifest.json", "generated manifest")
    files = manifest.get("files")
    if not isinstance(files, dict):
        raise HarnessError("generated manifest requires a files object")
    for relative_name in (".harness/project.json", ".harness/bin/slurm_harness.py"):
        expected = files.get(relative_name)
        if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
            raise HarnessError(f"generated manifest is missing {relative_name}")
        project_root = harness_root.parent
        path = project_root / relative_name
        try:
            actual = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as exc:
            raise HarnessError(f"cannot verify generated file {relative_name}: {exc}") from exc
        if actual != expected:
            raise HarnessError(
                f"generated contract file was modified outside the generator: {relative_name}"
            )


def validate_cluster_config(config: dict[str, Any], spec: dict[str, Any]) -> dict[str, Any]:
    activation = config.get("activation")
    ssh = config.get("ssh")
    slurm = config.get("slurm")
    remote = config.get("remote")
    repository = config.get("repository")
    if not all(isinstance(value, dict) for value in (activation, ssh, slurm, remote, repository)):
        raise HarnessError(
            "cluster config requires activation, ssh, slurm, remote, and repository objects"
        )
    mode = required_string(activation, "mode", "activation")
    if mode not in ACTIVATION_MODES:
        raise HarnessError(f"unsupported activation mode: {mode!r}")
    target = required_string(ssh, "target", "ssh")
    if not SSH_TARGET.fullmatch(target):
        raise HarnessError("ssh.target must be a fixed user@hostname")
    validate_ssh_options(ssh.get("options"))
    user = required_string(slurm, "user", "slurm")
    if target.split("@", 1)[0] != user:
        raise HarnessError("ssh.target user must equal slurm.user")
    for key in ("partition", "required_node"):
        value = required_string(slurm, key, "slurm")
        if not re.fullmatch(r"[A-Za-z0-9._-]+", value):
            raise HarnessError(f"slurm.{key} contains unsupported characters")
    cpus = slurm.get("cpus_per_task")
    minimum = slurm.get("minimum_remaining_seconds")
    if not isinstance(cpus, int) or not 1 <= cpus <= 1024:
        raise HarnessError("slurm.cpus_per_task must be between 1 and 1024")
    if not isinstance(minimum, int) or not 30 <= minimum <= 7 * 86_400:
        raise HarnessError("slurm.minimum_remaining_seconds is invalid")
    safe_root = validate_absolute_path(required_string(remote, "safe_root", "remote"), "remote.safe_root")
    remote_path = validate_absolute_path(
        required_string(repository, "remote_path", "repository"),
        "repository.remote_path",
    )
    if remote_path != safe_root and safe_root not in remote_path.parents:
        raise HarnessError("repository.remote_path must stay below remote.safe_root")
    branch = required_string(repository, "branch", "repository")
    if (
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,127}", branch)
        or ".." in branch
        or "//" in branch
        or branch.endswith("/")
    ):
        raise HarnessError("repository.branch contains unsupported characters")
    if branch != spec["repository"]["branch"]:
        raise HarnessError("cluster repository branch must equal project.json branch")
    push_remote = required_string(repository, "push_remote", "repository")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", push_remote):
        raise HarnessError("repository.push_remote contains unsupported characters")
    fetch_url = required_string(repository, "fetch_url", "repository")
    if not re.fullmatch(r"https://[A-Za-z0-9.-]+/[A-Za-z0-9._/-]+(?:\.git)?", fetch_url):
        raise HarnessError("repository.fetch_url must be a credential-free HTTPS Git URL")
    return config


def validate_relative_path(value: str, *, allow_file: bool = True) -> PurePosixPath:
    if not isinstance(value, str) or not value or not SAFE_NAME.fullmatch(value):
        raise HarnessError(f"unsafe relative path: {value!r}")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise HarnessError(f"unsafe relative path: {value!r}")
    if not allow_file and str(path).endswith("/"):
        raise HarnessError(f"invalid path prefix: {value!r}")
    return path


def parse_scontrol(output: str) -> dict[str, str]:
    fields = {
        match.group(1): match.group(2)
        for match in re.finditer(r"(?:^|\s)([A-Za-z][A-Za-z0-9_/]*)=(\S+)", output)
    }
    if "JobId" not in fields:
        raise HarnessError("scontrol output did not contain JobId")
    return fields


def parse_duration(value: str) -> int:
    if value in {"UNLIMITED", "NOT_SET", "N/A"}:
        raise HarnessError(f"refusing non-finite Slurm remaining time: {value}")
    days = 0
    clock = value
    if "-" in value:
        day_text, clock = value.split("-", 1)
        if not day_text.isdigit():
            raise HarnessError(f"invalid Slurm duration: {value!r}")
        days = int(day_text)
    parts = clock.split(":")
    if len(parts) == 2:
        hours = 0
        minute_text, second_text = parts
    elif len(parts) == 3:
        hour_text, minute_text, second_text = parts
        if not hour_text.isdigit():
            raise HarnessError(f"invalid Slurm duration: {value!r}")
        hours = int(hour_text)
    else:
        raise HarnessError(f"invalid Slurm duration: {value!r}")
    if not minute_text.isdigit() or not second_text.isdigit():
        raise HarnessError(f"invalid Slurm duration: {value!r}")
    minutes = int(minute_text)
    seconds = int(second_text)
    if minutes >= 60 or seconds >= 60:
        raise HarnessError(f"invalid Slurm duration: {value!r}")
    return days * 86_400 + hours * 3600 + minutes * 60 + seconds


def ssh_command(config: Mapping[str, Any], remote_argv: Sequence[str]) -> list[str]:
    command = ["ssh"]
    for option in config["ssh"]["options"]:
        command.extend(("-o", option))
    command.extend((config["ssh"]["target"], shlex.join(list(remote_argv))))
    return command


def scp_command(config: Mapping[str, Any], remote_path: str, local_path: Path) -> list[str]:
    command = ["scp", "-p"]
    for option in config["ssh"]["options"]:
        command.extend(("-o", option))
    command.extend((f"{config['ssh']['target']}:{remote_path}", str(local_path)))
    return command


class ProjectHarness:
    def __init__(
        self,
        project_root: Path,
        config_path: Path,
        spec_path: Path,
        *,
        dry_run: bool = False,
    ):
        self.project_root = project_root.resolve()
        self.spec_path = spec_path.resolve()
        self.config_path = config_path.resolve()
        validate_generated_manifest(self.spec_path)
        self.spec = validate_project_spec(read_json(self.spec_path, "project spec"), self.spec_path)
        self.config = validate_cluster_config(
            read_json(self.config_path, "cluster config"), self.spec
        )
        expected_root = Path(self.spec["repository"]["resolved_local_path"])
        if expected_root != self.project_root:
            raise HarnessError(
                f"project root mismatch: CLI={self.project_root}, spec={expected_root}"
            )
        self.dry_run = dry_run
        self.audit_root = self.project_root / ".harness" / "artifacts"

    @property
    def activation_mode(self) -> str:
        return self.config["activation"]["mode"]

    def require_activation(self, *allowed: str) -> None:
        if self.activation_mode not in allowed:
            raise HarnessError(
                f"operation disabled in {self.activation_mode!r}; allowed: {', '.join(allowed)}"
            )

    def run_process(
        self,
        command: Sequence[str],
        *,
        cwd: Path | None = None,
        timeout: int = 60,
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
        if completed.returncode != 0:
            detail = completed.stderr.strip() or completed.stdout.strip()
            raise HarnessError(
                f"command failed with exit code {completed.returncode}: "
                f"{shlex.join(list(command))}\n{detail}"
            )
        return completed

    def ssh(self, remote_argv: Sequence[str], *, timeout: int = 60) -> str:
        return self.run_process(ssh_command(self.config, remote_argv), timeout=timeout).stdout

    def check_ssh(self) -> dict[str, Any]:
        self.require_activation("readonly-probe", "active-existing-allocation")
        hostname = self.ssh(("hostname",)).strip()
        user = self.ssh(("id", "-un")).strip()
        expected = self.config["slurm"]["user"]
        if user != expected:
            raise HarnessError(f"SSH identity mismatch: remote={user!r}, expected={expected!r}")
        result = {
            "activation_mode": self.activation_mode,
            "hostname": hostname,
            "remote_user": user,
            "ssh_target": self.config["ssh"]["target"],
        }
        self.audit("check-ssh", result)
        return result

    def status(self, job_id: str) -> dict[str, Any]:
        self.require_activation("active-existing-allocation")
        if not job_id.isdigit():
            raise HarnessError("job ID must contain only decimal digits")
        slurm = self.config["slurm"]
        details = parse_scontrol(self.ssh(("scontrol", "show", "job", "-o", job_id)))
        expected = {
            "JobId": job_id,
            "JobState": "RUNNING",
            "Partition": slurm["partition"],
            "NodeList": slurm["required_node"],
        }
        for key, value in expected.items():
            if details.get(key) != value:
                raise HarnessError(
                    f"job validation failed: {key}={details.get(key)!r}, expected {value!r}"
                )
        if details.get("UserId", "").split("(", 1)[0] != slurm["user"]:
            raise HarnessError("job owner does not match configured Slurm user")
        try:
            allocated_cpus = int(details.get("NumCPUs", "0"))
        except ValueError as exc:
            raise HarnessError("scontrol returned an invalid NumCPUs") from exc
        if allocated_cpus < slurm["cpus_per_task"]:
            raise HarnessError("allocation does not provide enough CPUs")
        queue = self.ssh(("squeue", "-h", "-j", job_id, "-o", "%i|%T|%N|%L")).strip()
        fields = queue.split("|")
        if len(fields) != 4 or fields[:3] != [job_id, "RUNNING", slurm["required_node"]]:
            raise HarnessError(f"unexpected squeue identity/status output: {queue!r}")
        remaining_seconds = parse_duration(fields[3])
        if remaining_seconds < slurm["minimum_remaining_seconds"]:
            raise HarnessError(
                f"job has only {remaining_seconds}s remaining; requires "
                f"{slurm['minimum_remaining_seconds']}s"
            )
        result = {
            "job_id": job_id,
            "job": details,
            "remaining": fields[3],
            "remaining_seconds": remaining_seconds,
        }
        self.audit("status", result)
        return result

    def local_state(self, *, require_clean: bool) -> dict[str, str]:
        repository = self.config["repository"]
        branch = self.run_process(
            ("git", "branch", "--show-current"), cwd=self.project_root
        ).stdout.strip()
        if branch != repository["branch"]:
            raise HarnessError(f"local branch is {branch!r}, expected {repository['branch']!r}")
        status = self.run_process(
            ("git", "status", "--porcelain", "--untracked-files=normal"),
            cwd=self.project_root,
        ).stdout
        if require_clean and status.strip():
            raise HarnessError("local repository is dirty; commit intended changes first")
        head = self.run_process(("git", "rev-parse", "HEAD"), cwd=self.project_root).stdout.strip()
        return {"branch": branch, "head": head, "status": status}

    def remote_state(self) -> dict[str, str]:
        path = self.config["repository"]["remote_path"]
        script = "\n".join(
            (
                "set -euo pipefail",
                f"git -C {shlex.quote(path)} rev-parse --is-inside-work-tree",
                f"git -C {shlex.quote(path)} branch --show-current",
                f"git -C {shlex.quote(path)} rev-parse HEAD",
                f"git -C {shlex.quote(path)} status --porcelain --untracked-files=normal",
            )
        )
        lines = self.ssh(("bash", "--noprofile", "--norc", "-c", script)).splitlines()
        if len(lines) < 3 or lines[0] != "true":
            raise HarnessError("remote path is not a Git worktree")
        return {"branch": lines[1], "head": lines[2], "status": "\n".join(lines[3:])}

    def verify_revisions(self) -> dict[str, str]:
        local = self.local_state(require_clean=True)
        remote = self.remote_state()
        if remote["status"].strip():
            raise HarnessError("remote repository is dirty")
        if remote["branch"] != local["branch"]:
            raise HarnessError("local and remote branches differ")
        if remote["head"] != local["head"]:
            raise HarnessError("local and remote revisions differ; run sync first")
        return {"branch": local["branch"], "head": local["head"]}

    def sync(self) -> dict[str, Any]:
        self.require_activation("active-existing-allocation")
        local = self.local_state(require_clean=True)
        repository = self.config["repository"]
        push = (
            "git",
            "push",
            repository["push_remote"],
            f"{repository['branch']}:{repository['branch']}",
        )
        if self.dry_run:
            result = {"status": "DRY_RUN", "local_head": local["head"], "push": list(push)}
            self.audit("sync-dry-run", result)
            return result
        remote_before = self.remote_state()
        if remote_before["status"].strip() or remote_before["branch"] != local["branch"]:
            raise HarnessError("remote repository must be clean and on the configured branch")
        env = os.environ.copy()
        env["GIT_TERMINAL_PROMPT"] = "0"
        self.run_process(push, cwd=self.project_root, timeout=300, env=env)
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
        remote_head = self.ssh(
            ("bash", "--noprofile", "--norc", "-c", script), timeout=300
        ).strip().splitlines()[-1]
        if remote_head != local["head"]:
            raise HarnessError("remote HEAD does not equal local HEAD after synchronization")
        result = {
            "status": "COMPLETE",
            "local_head": local["head"],
            "remote_head_before": remote_before["head"],
            "remote_head_after": remote_head,
        }
        self.audit("sync", result)
        return result

    def run_action(self, name: str, job_id: str) -> dict[str, Any]:
        self.require_activation("active-existing-allocation")
        actions = self.spec["commands"]["slurm_actions"]
        if name not in actions:
            raise HarnessError(f"action is not generated/allowlisted: {name!r}")
        job = self.status(job_id)
        revision = self.verify_revisions()
        action = actions[name]
        repository = self.config["repository"]
        slurm = self.config["slurm"]
        body = "\n".join(
            (
                "set -euo pipefail",
                f"cd {shlex.quote(repository['remote_path'])}",
                f"exec {shlex.join(action['argv'])}",
            )
        )
        remote_argv = (
            "srun",
            f"--jobid={job_id}",
            "--nodes=1",
            "--ntasks=1",
            f"--cpus-per-task={slurm['cpus_per_task']}",
            f"--nodelist={slurm['required_node']}",
            "--overlap",
            "--unbuffered",
            "bash",
            "--noprofile",
            "--norc",
            "-c",
            body,
        )
        command = ssh_command(self.config, remote_argv)
        log_path = self.audit_root / f"{safe_timestamp()}-{name}-j{job_id}.log"
        if self.dry_run:
            result = {
                "status": "DRY_RUN",
                "action": name,
                "job": job,
                "revision": revision,
                "command": command,
                "log_path": str(log_path),
            }
            self.audit("run-dry-run", result)
            return result
        started = utc_now()
        return_code = self.run_streaming(command, log_path, action["timeout_seconds"])
        result = {
            "status": "COMPLETE" if return_code == 0 else "FAILED",
            "action": name,
            "job": job,
            "revision": revision,
            "started_at": started.isoformat(),
            "finished_at": utc_now().isoformat(),
            "return_code": return_code,
            "log_path": str(log_path),
        }
        self.audit("run", result)
        if return_code != 0:
            raise HarnessError(f"action failed with exit code {return_code}; log: {log_path}")
        return result

    def collect(self, relative_value: str) -> dict[str, Any]:
        self.require_activation("active-existing-allocation")
        relative = validate_relative_path(relative_value)
        artifacts = self.spec["artifacts"]
        prefixes = [PurePosixPath(value) for value in artifacts["allowed_prefixes"]]
        if not any(relative == prefix or prefix in relative.parents for prefix in prefixes):
            raise HarnessError("artifact path is outside generated allowed prefixes")
        if relative.suffix not in artifacts["allowed_suffixes"]:
            raise HarnessError("artifact suffix is not allowlisted")
        root = self.config["repository"]["remote_path"]
        candidate = str(PurePosixPath(root) / relative)
        script = "\n".join(
            (
                "set -euo pipefail",
                f"root={shlex.quote(root)}",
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
        fields = self.ssh(
            ("bash", "--noprofile", "--norc", "-c", script)
        ).strip().split("|", 1)
        if len(fields) != 2 or not fields[1].isdigit():
            raise HarnessError("unexpected remote artifact metadata")
        size = int(fields[1])
        if size > artifacts["maximum_file_bytes"]:
            raise HarnessError("artifact exceeds generated maximum size")
        destination = self.audit_root / "collected" / safe_timestamp()
        destination = destination.joinpath(*relative.parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        if destination.exists():
            raise HarnessError("refusing to overwrite a local artifact")
        command = scp_command(self.config, candidate, destination)
        if self.dry_run:
            result = {
                "status": "DRY_RUN",
                "remote_path": candidate,
                "local_path": str(destination),
                "size_bytes": size,
                "command": command,
            }
            self.audit("collect-dry-run", result)
            return result
        self.run_process(command, timeout=900)
        if destination.stat().st_size != size:
            raise HarnessError("collected artifact size does not match remote metadata")
        digest = hashlib.sha256(destination.read_bytes()).hexdigest()
        result = {
            "status": "COMPLETE",
            "remote_path": candidate,
            "local_path": str(destination),
            "size_bytes": size,
            "sha256": digest,
        }
        self.audit("collect", result)
        return result

    def run_streaming(self, command: Sequence[str], log_path: Path, timeout: int) -> int:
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
            with log_path.open("w", encoding="utf-8") as handle:
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        process.send_signal(signal.SIGINT)
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)
                        raise HarnessError(f"action exceeded {timeout}s; log: {log_path}")
                    for key, _ in selector.select(timeout=min(1.0, remaining)):
                        line = key.fileobj.readline()
                        if line:
                            sys.stdout.write(line)
                            sys.stdout.flush()
                            handle.write(line)
                            handle.flush()
                    return_code = process.poll()
                    if return_code is not None:
                        tail = process.stdout.read()
                        if tail:
                            sys.stdout.write(tail)
                            handle.write(tail)
                        return return_code
        finally:
            selector.close()

    def audit(self, operation: str, payload: Mapping[str, Any]) -> Path:
        self.audit_root.mkdir(parents=True, exist_ok=True)
        path = self.audit_root / f"{safe_timestamp()}-{operation}.json"
        record = {
            "schema_version": SCHEMA_VERSION,
            "timestamp": utc_now().isoformat(),
            "operation": operation,
            **dict(payload),
        }
        path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return path


def default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def build_parser() -> argparse.ArgumentParser:
    root = default_project_root()
    parser = argparse.ArgumentParser(
        description="Local-only project harness for tests in an existing Slurm allocation"
    )
    parser.add_argument("--project-root", type=Path, default=root)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--spec", type=Path)
    parser.add_argument("--dry-run", action="store_true")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("check-ssh")
    status = subparsers.add_parser("status")
    status.add_argument("--job-id", required=True)
    subparsers.add_parser("sync")
    run = subparsers.add_parser("run")
    run.add_argument("action")
    run.add_argument("--job-id", required=True)
    collect = subparsers.add_parser("collect")
    collect.add_argument("--path", required=True)
    subparsers.add_parser("list-actions")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    project_root = arguments.project_root.resolve()
    config_path = arguments.config or project_root / ".harness" / "cluster.local.json"
    spec_path = arguments.spec or project_root / ".harness" / "project.json"
    harness: ProjectHarness | None = None
    try:
        harness = ProjectHarness(
            project_root,
            config_path,
            spec_path,
            dry_run=arguments.dry_run,
        )
        if arguments.command == "check-ssh":
            result: Any = harness.check_ssh()
        elif arguments.command == "status":
            result = harness.status(arguments.job_id)
        elif arguments.command == "sync":
            result = harness.sync()
        elif arguments.command == "run":
            result = harness.run_action(arguments.action, arguments.job_id)
        elif arguments.command == "collect":
            result = harness.collect(arguments.path)
        elif arguments.command == "list-actions":
            result = {
                "activation_mode": harness.activation_mode,
                "actions": harness.spec["commands"]["slurm_actions"],
            }
        else:  # pragma: no cover
            parser.error(f"unsupported command: {arguments.command}")
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except (HarnessError, subprocess.TimeoutExpired) as exc:
        if harness is not None:
            harness.audit(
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
