from __future__ import annotations

import getpass
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from harness_generator import main as generate


RUN_INTEGRATION = os.environ.get("SLURM_HARNESS_RUN_SSH_INTEGRATION") == "1"


@unittest.skipUnless(
    RUN_INTEGRATION,
    "set SLURM_HARNESS_RUN_SSH_INTEGRATION=1 to start a loopback sshd",
)
class GeneratedWorkspaceIntegrationTests(unittest.TestCase):
    def test_generated_adapter_runs_fixed_action_over_real_ssh(self) -> None:
        required = ("git", "ssh", "ssh-keygen", "ssh-keyscan", "sshd")
        missing = [name for name in required if shutil.which(name) is None]
        if missing:
            self.skipTest("missing executables: " + ", ".join(missing))
        sshd = shutil.which("sshd")
        assert sshd is not None
        current_user = getpass.getuser()

        with tempfile.TemporaryDirectory(prefix="slurm-harness-generator-") as temporary:
            root = Path(temporary)
            project = root / "project"
            remote_project = root / "remote" / "project"
            fake_bin = root / "fake-bin"
            project.mkdir()
            remote_project.mkdir(parents=True)
            fake_bin.mkdir()

            self.assertEqual(
                generate(
                    (
                        "init",
                        "--project-root",
                        str(project),
                        "--name",
                        "Loopback Demo",
                        "--brief",
                        "Validate a generated local-agent Slurm harness.",
                        "--local-test",
                        "python3 -c \"print('LOCAL_TEST_OK')\"",
                        "--slurm-action",
                        "remote-test=python3 -c \"print('REMOTE_ACTION_OK')\"",
                        "--action-timeout",
                        "60",
                    )
                ),
                0,
            )
            self._run(("git", "init", "-b", "main"), cwd=project)
            self._run(("git", "config", "user.name", "Harness Test"), cwd=project)
            self._run(("git", "config", "user.email", "harness@example.invalid"), cwd=project)
            self._run(("git", "add", "."), cwd=project)
            self._run(("git", "commit", "-m", "generated harness"), cwd=project)
            head = self._run(("git", "rev-parse", "HEAD"), cwd=project).stdout.strip()

            self._write_fake_slurm(fake_bin, current_user, head)
            host_key = root / "host_key"
            client_key = root / "client_key"
            authorized_keys = root / "authorized_keys"
            known_hosts = root / "known_hosts"
            server_log = root / "sshd.log"
            sshd_config = root / "sshd_config"
            self._run(("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(host_key)))
            self._run(("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(client_key)))
            authorized_keys.write_text(client_key.with_suffix(".pub").read_text())
            authorized_keys.chmod(0o600)
            port = self._unused_loopback_port()
            sshd_config.write_text(
                "\n".join(
                    (
                        f"Port {port}",
                        "ListenAddress 127.0.0.1",
                        f"HostKey {host_key}",
                        f"PidFile {root / 'sshd.pid'}",
                        f"AuthorizedKeysFile {authorized_keys}",
                        "AuthenticationMethods publickey",
                        "PasswordAuthentication no",
                        "KbdInteractiveAuthentication no",
                        "UsePAM no",
                        "PermitRootLogin yes",
                        "StrictModes no",
                        f"AllowUsers {current_user}",
                        f"SetEnv PATH={fake_bin}:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
                        "LogLevel VERBOSE",
                    )
                )
                + "\n"
            )
            self._run((sshd, "-t", "-f", str(sshd_config)))

            config = json.loads((project / ".harness" / "cluster.example.json").read_text())
            config["activation"]["mode"] = "active-existing-allocation"
            config["remote"]["safe_root"] = str(root / "remote")
            config["ssh"]["target"] = f"{current_user}@127.0.0.1"
            config["ssh"]["options"].extend(
                (
                    f"Port={port}",
                    "IdentitiesOnly=yes",
                    f"IdentityFile={client_key}",
                    f"UserKnownHostsFile={known_hosts}",
                )
            )
            config["slurm"].update(
                {
                    "user": current_user,
                    "partition": "cpu-test",
                    "required_node": "cpu001",
                    "cpus_per_task": 1,
                    "minimum_remaining_seconds": 30,
                }
            )
            config["repository"].update(
                {
                    "remote_path": str(remote_project),
                    "branch": "main",
                    "fetch_url": "https://github.com/example/loopback-demo.git",
                }
            )
            local_config = project / ".harness" / "cluster.local.json"
            local_config.write_text(json.dumps(config, indent=2) + "\n")

            with server_log.open("w+") as log_handle:
                server = subprocess.Popen(
                    (sshd, "-D", "-e", "-f", str(sshd_config)),
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                try:
                    self._wait_for_host_key(port, known_hosts, server)
                    adapter = project / ".harness" / "bin" / "slurm_harness.py"
                    identity = self._run(
                        (sys.executable, str(adapter), "check-ssh"), cwd=project
                    )
                    self.assertIn(f'"remote_user": "{current_user}"', identity.stdout)

                    completed = self._run(
                        (
                            sys.executable,
                            str(adapter),
                            "run",
                            "remote-test",
                            "--job-id",
                            "42",
                        ),
                        cwd=project,
                    )
                    self.assertIn("REMOTE_ACTION_OK", completed.stdout)
                    self.assertIn('"status": "COMPLETE"', completed.stdout)
                    logs = list((project / ".harness" / "artifacts").glob("*remote-test-j42.log"))
                    self.assertEqual(len(logs), 1)
                    self.assertIn("REMOTE_ACTION_OK", logs[0].read_text())
                except Exception:
                    log_handle.flush()
                    log_handle.seek(0)
                    print("\n--- loopback sshd log ---", file=sys.stderr)
                    print(log_handle.read(), file=sys.stderr)
                    raise
                finally:
                    server.terminate()
                    try:
                        server.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        server.kill()
                        server.wait(timeout=5)

    @staticmethod
    def _write_fake_slurm(fake_bin: Path, current_user: str, head: str) -> None:
        scripts = {
            "scontrol": (
                "#!/bin/sh\n"
                "test \"$1 $2 $3\" = \"show job -o\" || exit 64\n"
                "test \"$4\" = \"42\" || exit 65\n"
                f"printf '%s\\n' 'JobId=42 UserId={current_user}(1000) JobState=RUNNING "
                "Partition=cpu-test NodeList=cpu001 NumCPUs=1'\n"
            ),
            "squeue": (
                "#!/bin/sh\n"
                "printf '%s\\n' '42|RUNNING|cpu001|00:30:00'\n"
            ),
            "git": (
                "#!/bin/sh\n"
                "test \"$1\" = \"-C\" || exit 70\n"
                "case \"$3 $4\" in\n"
                "  'rev-parse --is-inside-work-tree') printf '%s\\n' true ;;\n"
                "  'branch --show-current') printf '%s\\n' main ;;\n"
                f"  'rev-parse HEAD') printf '%s\\n' '{head}' ;;\n"
                "  'status --porcelain') exit 0 ;;\n"
                "  *) exit 71 ;;\n"
                "esac\n"
            ),
            "srun": (
                "#!/bin/sh\n"
                "while [ \"$#\" -gt 0 ]; do\n"
                "  case \"$1\" in --*) shift ;; *) break ;; esac\n"
                "done\n"
                "export SLURM_JOB_ID=42 SLURM_JOB_PARTITION=cpu-test\n"
                "exec \"$@\"\n"
            ),
        }
        for name, content in scripts.items():
            path = fake_bin / name
            path.write_text(content)
            path.chmod(0o700)

    @staticmethod
    def _run(
        command: tuple[str, ...],
        *,
        cwd: Path | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            command,
            cwd=cwd,
            text=True,
            capture_output=True,
            check=True,
        )

    @staticmethod
    def _unused_loopback_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            return int(listener.getsockname()[1])

    def _wait_for_host_key(
        self,
        port: int,
        known_hosts: Path,
        server: subprocess.Popen[str],
    ) -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if server.poll() is not None:
                self.fail(f"loopback sshd exited early with code {server.returncode}")
            scan = subprocess.run(
                ("ssh-keyscan", "-p", str(port), "127.0.0.1"),
                text=True,
                capture_output=True,
                check=False,
            )
            if scan.returncode == 0 and scan.stdout.strip():
                known_hosts.write_text(scan.stdout)
                return
            time.sleep(0.1)
        self.fail("loopback sshd did not become ready within 10 seconds")


if __name__ == "__main__":
    unittest.main()
